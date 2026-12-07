"""Alerting UI helpers — build visual alerting payloads from persisted state.

These functions are consumed by Flask route handlers in app.py.  They accept
file-system paths and alert_monitor explicitly so they can be unit-tested or
called from outside a Flask request context.
"""

import copy
import json
from datetime import datetime
from pathlib import Path

import requests

from alerting import monitor as alert_monitor
from alerting.sources import (
    SourceAdapter,
    SourceConnectionError,
    validate_source_entries,
)
from alerting.sync_links import evaluate_sync_links


def load_visual_alerting_config(config_path: Path) -> dict:
    """Load alerting configuration without creating files as a side effect.

    Raises ``ValueError`` when the configured ``sources`` list is invalid, so
    callers can translate it into an HTTP error response instead of silently
    presenting an empty source list.
    """
    config = copy.deepcopy(alert_monitor.DEFAULT_CONFIG)
    if not config_path.exists():
        # Even for the first-run case we want a usable `sources` list so the
        # WebUI's adapter wiring finds the implicit remote_backups source.
        config["sources"] = validate_source_entries(
            None, legacy_api_base=config.get("api_base"),
        )
        return config

    # Auto-migrate missing keys from config.json.example if the user only runs the Web UI
    example_path = Path(alert_monitor.__file__).parent / "config.json.example"
    alert_monitor.auto_migrate_config(config_path, example_path)

    with open(config_path) as f:
        raw_config = json.load(f)

    merged = {**config, **raw_config}
    merged["thresholds"] = {**config["thresholds"], **raw_config.get("thresholds", {})}
    merged["quiet_hours"] = {**config["quiet_hours"], **raw_config.get("quiet_hours", {})}
    merged["schedule_learning"] = {
        **config["schedule_learning"],
        **raw_config.get("schedule_learning", {}),
    }
    merged["ignored_groups"] = alert_monitor.normalize_ignored_groups(raw_config.get("ignored_groups"))
    merged["sources"] = validate_source_entries(
        raw_config.get("sources"), legacy_api_base=merged.get("api_base"),
    )
    merged["sync_links"] = alert_monitor.normalize_sync_links(raw_config.get("sync_links"))
    return merged


def load_visual_alerting_state(state_path: Path) -> tuple:
    """Load alerting state for preview purposes.

    Returns ``(state_dict, source_label)`` where *source_label* is either
    ``"persisted"`` or ``"ephemeral"``.
    """
    if not state_path.exists():
        return alert_monitor.default_state(), "ephemeral"
    with open(state_path) as f:
        return alert_monitor.migrate_state(json.load(f)), "persisted"


def load_visual_group_rules() -> tuple:
    """Load persisted per-group schedule rules for preview and editing.

    Returns ``(group_rules_dict, source_label)``.
    """
    if not alert_monitor.GROUP_RULES_PATH.exists():
        return alert_monitor.default_group_rules(), "ephemeral"
    return alert_monitor.load_group_rules(), "persisted"


def priority_to_health(priority: int) -> str:
    """Map an alert priority integer to a dashboard health label."""
    if priority >= 4:
        return "critical"
    if priority >= 3:
        return "warning"
    return "healthy"


def _serialize_alert(alert, ack_map: dict) -> dict:
    """Serialize an :class:`alerting.schedule.Alert` for frontend consumption.

    Acknowledged critical alerts are visually downgraded to warning (yellow) so
    operators can see the problem is tracked without the dashboard screaming
    red. The raw ``priority`` is preserved for sorting and audit.
    """
    ack = ack_map.get(alert.key)
    effective_priority = 3 if (ack and alert.priority >= 4) else alert.priority
    return {
        "key": alert.key,
        "title": alert.title,
        "message": alert.message,
        "priority": alert.priority,
        "effective_priority": effective_priority,
        "tags": alert.tags,
        "scope": getattr(alert, "scope", "datastore"),
        "group_rule_key": getattr(alert, "group_rule_key", None),
        "acknowledgement": ack,
    }


def serialize_schedule_model(schedule_model) -> dict:
    """Serialize a schedule model dict for frontend consumption."""
    if not isinstance(schedule_model, dict):
        schedule_model = {}

    return {
        "kind": schedule_model.get("kind", "none"),
        "status": schedule_model.get("status", "unconfigured"),
        "timezone": schedule_model.get("timezone"),
        "interval_minutes": schedule_model.get("interval_minutes"),
        "interval_anchor_minute": schedule_model.get("interval_anchor_minute"),
        "interval_human": schedule_model.get("interval_human"),
        "slot_count": schedule_model.get("slot_count", 0),
        "active_slot_count": schedule_model.get("active_slot_count", 0),
        "slots": [
            {
                "weekday": slot.get("weekday"),
                "weekday_name": slot.get("weekday_name"),
                "minute_of_day": slot.get("minute_of_day"),
                "time": slot.get("time"),
                "sample_count": slot.get("sample_count", 0),
                "status": slot.get("status"),
            }
            for slot in schedule_model.get("slots") or []
        ],
        "last_observed_at": schedule_model.get("last_observed_at"),
    }


def collect_schedule_groups(ds_state: dict, tzinfo=None) -> list:
    """Collect schedule information for all backup groups in one datastore."""
    if tzinfo is None:
        tzinfo = datetime.now().astimezone().tzinfo

    group_alert_counts: dict = {}
    for alert in ds_state.get("active_group_alerts") or []:
        rule_key = alert.get("group_rule_key")
        if not rule_key:
            continue
        group_alert_counts[rule_key] = group_alert_counts.get(rule_key, 0) + 1

    groups = []
    for group_state in (ds_state.get("backup_groups") or {}).values():
        group_rule = alert_monitor.normalize_group_rule(group_state.get("group_rule"))
        configured_schedule = alert_monitor.build_schedule_model_from_rule(
            group_rule,
            (group_state.get("schedule_model") or {}).get("timezone") or "local",
        )
        effective_model = group_state.get("schedule_model") or {}
        next_expected_at = alert_monitor.compute_next_expected_backup(
            group_state, effective_model, tzinfo
        )
        groups.append({
            "rule_key": group_state.get("group_rule_key"),
            "label": group_state.get("display_name") or f"{group_state.get('backup_type')}/{group_state.get('backup_id')}",
            "datastore_id": group_rule.get("datastore_id"),
            "namespace": group_state.get("namespace") or "root",
            "backup_type": group_state.get("backup_type"),
            "backup_id": group_state.get("backup_id"),
            "last_backup_at": group_state.get("last_backup_at"),
            "next_expected_at": next_expected_at,
            "locked": bool(group_rule.get("locked")),
            "group_alert_count": group_alert_counts.get(group_state.get("group_rule_key"), 0),
            "group_rule": group_rule,
            "effective_schedule": serialize_schedule_model(effective_model),
            "learned_schedule": serialize_schedule_model(group_state.get("learned_schedule_model") or {}),
            "configured_schedule": serialize_schedule_model(configured_schedule),
        })

    groups.sort(key=lambda item: (-item["group_alert_count"], -int(item["locked"]), item["namespace"], item["label"]))
    return groups


def build_visual_alerting(
    detail: dict,
    alerting_config: dict,
    alerting_state: dict,
    group_rules: dict,
    rules_source: str,
    state_path: Path,
    *,
    adapter: SourceAdapter | None = None,
    fetch_inventory: bool = True,
    evaluate_schedules: bool = True,
    managed_target_groups: set | None = None,
) -> dict:
    """Evaluate alerting status for one datastore without sending notifications.

    Set *fetch_inventory* to False to skip live backup-inventory API calls and
    rely on persisted alerting state only (used for lightweight auto-refresh).

    When *adapter* is provided and *fetch_inventory* is True, the inventory is
    fetched via the given SourceAdapter — this is how the multi-source WebUI
    routes bind each datastore to the right source.  When *adapter* is None,
    the inventory fetch is skipped (callers that still want the legacy
    single-source path can call ``alert_monitor.fetch_backup_inventory``
    themselves).

    *evaluate_schedules* and *managed_target_groups* mirror the Phase 3 monitor
    kwargs; Pass 1 of the 2-pass WebUI routes passes ``evaluate_schedules=False``
    to collect inventories before ``managed_target_groups`` is known, then
    :func:`evaluate_visual_sync_links` finishes the deferred evaluation.
    """
    backup_inventory = None
    inventory_error = None
    if fetch_inventory and adapter is not None and detail.get("metrics"):
        snapshot_cap = max(1, alert_monitor.coerce_int(
            (alerting_config.get("schedule_learning") or {}).get("snapshot_retention_count")
        ) or alert_monitor.MAX_CURRENT_SNAPSHOT_DETAILS)
        try:
            backup_inventory = adapter.fetch_backup_inventory(
                detail.get("id", ""), snapshot_cap=snapshot_cap,
            )
        except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
            inventory_error = str(e)

    alerts, backup_status = alert_monitor.check_datastore(
        detail,
        alerting_config,
        alerting_state,
        backup_inventory=backup_inventory,
        group_rules=group_rules,
        persist_group_rules=False,
        evaluate_schedules=evaluate_schedules,
        managed_target_groups=managed_target_groups,
    )
    ds_state = alerting_state["datastores"].get(detail.get("id", ""), {})
    schedule_summary = ds_state.get("schedule_summary") or {}

    ack_map = alerting_state.get("acknowledged_alerts") or {}
    serialized_alerts = [_serialize_alert(a, ack_map) for a in alerts]
    max_priority = max((alert["effective_priority"] for alert in serialized_alerts), default=0)
    ds_state["active_group_alerts"] = [
        alert
        for alert in serialized_alerts
        if alert.get("scope") == "group" and alert.get("group_rule_key")
    ]

    tzinfo = alert_monitor.get_schedule_timezone(alerting_config)
    ds_id = detail.get("id", "")

    _bg_display_names: dict = {}
    for group_state in (ds_state.get("backup_groups") or {}).values():
        rk = alert_monitor.make_rule_key(
            ds_id,
            group_state.get("namespace"),
            group_state.get("backup_type"),
            group_state.get("backup_id"),
        )
        if group_state.get("display_name"):
            _bg_display_names[rk] = group_state["display_name"]

    ds_ignored_groups = []
    for ig in (alerting_config.get("ignored_groups") or []):
        if ig.get("datastore_id") != ds_id:
            continue
        enriched_ig = dict(ig)
        if not enriched_ig.get("display_name"):
            lookup_key = alert_monitor.make_rule_key(
                ds_id,
                ig.get("namespace"),
                ig.get("backup_type"),
                ig.get("backup_id"),
            )
            enriched_ig["display_name"] = _bg_display_names.get(lookup_key)
        ds_ignored_groups.append(enriched_ig)

    return {
        "health": priority_to_health(max_priority),
        "alerts": serialized_alerts,
        "alert_count": len(serialized_alerts),
        "max_priority": max_priority,
        "backup_status": backup_status,
        "inventory_error": inventory_error,
        "state_source": "persisted" if state_path.exists() else "ephemeral",
        "rules_source": rules_source,
        "ignored_groups": ds_ignored_groups,
        "schedule_learning": {
            "learned_group_count": schedule_summary.get("learned_group_count", 0),
            "active_slot_count": schedule_summary.get("active_slot_count", 0),
            "groups": collect_schedule_groups(ds_state, tzinfo=tzinfo),
        },
    }


# ── Phase 4 2-pass helpers ────────────────────────────────────────────────────

def finalize_deferred_schedule_eval(
    detail: dict,
    alerting_payload: dict,
    alerting_config: dict,
    alerting_state: dict,
    managed_target_groups: set | None,
) -> list:
    """Replay the Phase 3 deferred missed-backup evaluation for one datastore.

    Call after Pass 1 (``build_visual_alerting(..., evaluate_schedules=False)``)
    has populated ``alerting_state``. Pops ``_pending_schedule_eval`` from the
    ds_state, re-runs ``evaluate_missed_backup_alerts`` for every group that is
    not managed by an active push-sync link, serializes the new alerts, and
    folds them into *alerting_payload* in place (``alerts``, ``alert_count``,
    ``max_priority``, ``health``). Returns the raw :class:`Alert` objects.
    """
    ds_id = detail.get("id", "")
    ds_state = (alerting_state.get("datastores") or {}).get(ds_id, {})
    pending = ds_state.pop("_pending_schedule_eval", None)
    if not pending:
        return []
    tzinfo = alert_monitor.get_schedule_timezone(alerting_config)
    managed = managed_target_groups or set()
    new_alerts = []
    for group_key in pending.get("group_keys") or []:
        if (ds_id, group_key) in managed:
            continue
        group_state = (ds_state.get("backup_groups") or {}).get(group_key)
        if not isinstance(group_state, dict):
            continue
        effective_model = group_state.get("schedule_model")
        if not isinstance(effective_model, dict):
            continue
        new_alerts.extend(alert_monitor.evaluate_missed_backup_alerts(
            detail, group_state, effective_model, alerting_config, tzinfo,
        ))
    if not new_alerts:
        return []
    ack_map = alerting_state.get("acknowledged_alerts") or {}
    serialized_extra = [_serialize_alert(a, ack_map) for a in new_alerts]
    existing = list(alerting_payload.get("alerts") or [])
    existing.extend(serialized_extra)
    alerting_payload["alerts"] = existing
    alerting_payload["alert_count"] = len(existing)
    max_priority = max(
        (alert["effective_priority"] for alert in existing), default=0,
    )
    alerting_payload["max_priority"] = max_priority
    alerting_payload["health"] = priority_to_health(max_priority)
    ds_state["active_group_alerts"] = [
        alert for alert in existing
        if alert.get("scope") == "group" and alert.get("group_rule_key")
    ]
    return new_alerts


# ── Push-sync-link batch evaluation (Phase 4) ─────────────────────────────────

def _link_summary(link: dict, link_state: dict | None) -> dict:
    """Return the compact ``as_source_links`` / ``as_target_links`` entry."""
    status = (link_state or {}).get("status") or (
        "disabled" if not link.get("enabled", True) else "ok"
    )
    return {
        "link_id": link.get("id"),
        "name": link.get("name") or link.get("id"),
        "enabled": bool(link.get("enabled", True)),
        "source_datastore_id": link.get("source_datastore_id"),
        "target_datastore_id": link.get("target_datastore_id"),
        "source_namespace": link.get("source_namespace", ""),
        "target_namespace": link.get("target_namespace", ""),
        "sync_mode": link.get("sync_mode", "all"),
        "status": status,
        "status_reason": (link_state or {}).get("status_reason"),
        "next_push_at": (link_state or {}).get("next_push_at"),
        "cap_warnings": (link_state or {}).get("cap_warnings") or [],
    }


def _group_sync_entry(
    link: dict,
    link_state: dict,
    group_record: dict,
) -> dict:
    """Return per-group ``sync_info`` entry for a managed target group."""
    group_rule_key = alert_monitor.make_rule_key(
        link.get("target_datastore_id"),
        group_record.get("target_namespace"),
        group_record.get("backup_type"),
        group_record.get("backup_id"),
    )
    return {
        "managed_by_link_id": link.get("id"),
        "link_name": link.get("name") or link.get("id"),
        "source_datastore_id": link.get("source_datastore_id"),
        "target_datastore_id": link.get("target_datastore_id"),
        "source_namespace": group_record.get("source_namespace"),
        "target_namespace": group_record.get("target_namespace"),
        "backup_type": group_record.get("backup_type"),
        "backup_id": group_record.get("backup_id"),
        "display_name": group_record.get("display_name"),
        "status": group_record.get("status"),
        "source_last_backup_at": group_record.get("source_last_backup_at"),
        "target_last_backup_at": group_record.get("target_last_backup_at"),
        "next_push_at": group_record.get("next_push_at"),
        "due_at": group_record.get("due_at"),
        "pending_backup_times": group_record.get("pending_backup_times") or [],
        "missing_backup_times": group_record.get("missing_backup_times") or [],
        "link_status": link_state.get("status"),
        "group_rule_key": group_rule_key,
    }


def evaluate_visual_sync_links(
    datastores: list,
    alerting_config: dict,
    alerting_state: dict,
    fetched_datastore_ids,
) -> dict:
    """Run the push-sync-link engine on an already-enriched datastore list.

    *datastores* is the list the dashboard routes are about to return (each
    entry has at least ``id`` and an ``alerting`` sub-dict).  For every active
    link this function:

    1. Invokes :func:`evaluate_sync_links` to produce ``Push Sync Missed`` /
       ``Push Group Missing`` alerts and the per-link ``sync_link_states``
       (which is written back into ``alerting_state["sync_links"]``).
    2. Merges the generated alerts into the *target* datastore's ``alerting``
       payload (``alerts``, ``alert_count``, ``max_priority``, ``health``),
       preserving dashboard acknowledgement handling.
    3. Builds a ``sync_info`` block (``as_source_links``, ``as_target_links``,
       ``groups_by_key``) on every datastore so the frontend can render
       Push → / Push ← badges and the per-group Sync Status column.

    Returns ``sync_link_states`` for optional persistence/preview.  The input
    *datastores* list is mutated in place.
    """
    sync_links_cfg = (alerting_config or {}).get("sync_links") or []
    sync_alerts, sync_link_states = evaluate_sync_links(
        sync_links_cfg,
        alerting_state,
        alerting_config,
        fetched_datastore_ids=fetched_datastore_ids,
    )
    ack_map = (alerting_state or {}).get("acknowledged_alerts") or {}

    # Index datastores by id for fast target-side lookup.
    ds_by_id: dict = {}
    for ds in datastores:
        ds_id = ds.get("id")
        if ds_id:
            ds_by_id[ds_id] = ds
            ds.setdefault("alerting", {})
            # Make sure sync_info is present even on datastores not touched by
            # any link so the frontend can rely on the key existing.
            ds["sync_info"] = {
                "as_source_links": [],
                "as_target_links": [],
                "groups_by_key": {},
            }

    # Group push alerts by their target datastore_id.
    alerts_by_target: dict = {}
    for alert in sync_alerts:
        ds_id = getattr(alert, "datastore_id", None)
        if not ds_id:
            continue
        alerts_by_target.setdefault(ds_id, []).append(alert)

    # Mix push alerts into target datastore payloads and recompute health.
    for ds_id, extra_alerts in alerts_by_target.items():
        ds = ds_by_id.get(ds_id)
        if ds is None:
            continue
        alerting_payload = ds.setdefault("alerting", {})
        serialized_extra = [_serialize_alert(a, ack_map) for a in extra_alerts]
        existing = list(alerting_payload.get("alerts") or [])
        existing.extend(serialized_extra)
        alerting_payload["alerts"] = existing
        alerting_payload["alert_count"] = len(existing)
        max_priority = max(
            (alert["effective_priority"] for alert in existing), default=0,
        )
        alerting_payload["max_priority"] = max_priority
        alerting_payload["health"] = priority_to_health(max_priority)
        # Rebuild active_group_alerts so dashboard renderers that key on
        # group_rule_key can show the push-sync rows alongside backup ones.
        ds_state = (alerting_state.get("datastores") or {}).get(ds_id)
        if isinstance(ds_state, dict):
            ds_state["active_group_alerts"] = [
                alert for alert in existing
                if alert.get("scope") == "group" and alert.get("group_rule_key")
            ]
        if max_priority >= 4 and ds.get("health") != "critical":
            ds["health"] = "critical"
        elif max_priority >= 3 and ds.get("health") not in ("critical",):
            ds["health"] = "warning"
        issues = ds.setdefault("issues", [])
        if serialized_extra:
            # Keep the issues list short — a single aggregate line beats one
            # entry per group when a whole target got out of sync.
            issues.append(f"{len(serialized_extra)} push-sync alert(s)")

    # Emit per-link summaries + managed-group info.
    for link in sync_links_cfg:
        link_id = link.get("id")
        if not link_id:
            continue
        link_state = sync_link_states.get(link_id) or {}
        src = ds_by_id.get(link.get("source_datastore_id"))
        tgt = ds_by_id.get(link.get("target_datastore_id"))
        summary = _link_summary(link, link_state)
        if src is not None:
            src["sync_info"]["as_source_links"].append(summary)
        if tgt is not None:
            tgt["sync_info"]["as_target_links"].append(summary)
            for group_record in (link_state.get("groups") or {}).values():
                key = group_record.get("target_group_key")
                if not key:
                    continue
                tgt["sync_info"]["groups_by_key"][key] = _group_sync_entry(
                    link, link_state, group_record,
                )

    return sync_link_states
