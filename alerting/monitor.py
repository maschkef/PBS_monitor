"""
PBS Monitor — Alerting script for remote-backups.com datastores.
Checks datastore health and sends alerts via ntfy on problems.

Tracks PBS backup inventory per namespace and backup group so future alerting
can learn schedules from real snapshot history instead of aggregate counts.
State is persisted to a JSON file between runs.

Usage:
    python -m alerting.monitor                  # single check
    python -m alerting.monitor --daemon 1800    # check every 1800 seconds (30 minutes)
    python -m alerting.monitor --daemon         # use daemon_interval_seconds from config

Cron example (every 5 minutes):
    */5 * * * * cd /path/to/PBS_monitor && .venv/bin/python -m alerting.monitor
"""

import argparse
import contextlib
import json
import os
import shutil
import signal
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path

import requests
from dotenv import load_dotenv

from alerting.normalization import (
    _MAX_RESCALE_HISTORY_ENTRIES,
    _is_expired,
    _parse_expires_at,  # noqa: F401 — re-export for webui.app
    append_storage_sample,
    coerce_int,
    default_datastore_state,
    default_group_rules,
    default_state,
    default_storage_history,
    is_group_ignored,
    make_rule_key,
    merge_rescale_entries,
    merge_snapshot_histories,
    migrate_backup_group_state,
    migrate_group_rules,
    migrate_inventory_summary,
    migrate_state,
    normalize_acknowledged_alerts,  # noqa: F401 — re-export for webui.app
    normalize_daily_slots,
    normalize_group_rule,
    normalize_ignored_group,  # noqa: F401 — re-export for callers using alert_monitor.*
    normalize_ignored_groups,
    normalize_rescale_entries,
    normalize_snapshot_entries,
    normalize_storage_history,
    normalize_sync_link,  # noqa: F401 — re-export for webui.app
    normalize_sync_links,
    normalize_weekly_slots,
    promote_storage_history,
    prune_storage_history,
    purge_expired_ignored_groups,
    unix_to_iso,
)
from alerting.notification import (
    NtfyDeliveryError,
    _ntfy_header_safe,  # noqa: F401 — re-export
    append_notification_log,
    format_bytes,
    is_acknowledged,
    is_quiet_hours,
    send_ntfy,
    should_alert,
)
from alerting.schedule import (
    Alert,
    build_missed_interval_alert,  # noqa: F401 — re-export
    build_missed_slot_alert,  # noqa: F401 — re-export
    build_schedule_model_from_rule,
    cluster_day_occurrences,  # noqa: F401 — re-export
    compute_anchor_aligned_due,  # noqa: F401 — re-export
    compute_next_expected_backup,  # noqa: F401 — re-export
    detect_daily_schedule,  # noqa: F401 — re-export
    detect_interval_schedule,  # noqa: F401 — re-export
    evaluate_missed_backup_alerts,
    evaluate_schedule_model,
    find_recent_due,  # noqa: F401 — re-export
    format_interval_minutes,  # noqa: F401 — re-export
    format_schedule_time,  # noqa: F401 — re-export
    get_schedule_timezone,
    hours_since,
    refresh_schedule_summary,
    schedule_model_has_definition,
    snapshot_to_local_occurrence,  # noqa: F401 — re-export
    weekday_name,  # noqa: F401 — re-export
)
from alerting.sources import (
    SourceConnectionError,
    build_source,
    validate_source_entries,
)
from alerting.status_feed import enrich_alert as _enrich_alert_with_status_feed
from alerting.sync_links import (
    collect_managed_target_groups,
    evaluate_sync_links,
)

# ─── Configuration ───────────────────────────────────────────────────────────

SCRIPT_DIR = Path(__file__).parent
ENV_PATH = SCRIPT_DIR.parent / ".env"

load_dotenv(ENV_PATH)

# Support a configurable data directory (e.g. for Docker deployments where
# config/state must be stored in a mounted volume separate from the code).
# Defaults to the script directory for non-Docker use.
_data_dir_env = os.environ.get("ALERTING_DATA_DIR", "").strip()
DATA_DIR = Path(_data_dir_env) if _data_dir_env else SCRIPT_DIR

CONFIG_PATH = DATA_DIR / "config.json"
STATE_PATH = DATA_DIR / "state.json"
NOTIFICATION_LOG_PATH = DATA_DIR / "notification_log.json"

STATE_VERSION = 2

# Maps alert title strings to stable config keys used in notification_priorities.per_alert.
ALERT_TITLE_TO_TYPE_KEY: dict[str, str] = {
    "GC Failed":                         "gc_failed",
    "GC Never Ran":                      "gc_never_ran",
    "GC Overdue":                        "gc_overdue",
    "Verification Failed":               "verification_failed",
    "Verification Never Ran":            "verification_never_ran",
    "Verification Overdue":              "verification_overdue",
    "Storage Warning":                   "storage_warning",
    "Storage Critical":                  "storage_critical",
    "All Backups Gone":                  "all_backups_gone",
    "Snapshots Unexpectedly Removed":    "snapshots_unexpectedly_removed",
    "Missed Backup Window":              "missed_backup_window",
    "Missed Backup Interval":            "missed_backup_interval",
    "Host Offline":                      "host_offline",
    "API Unreachable":                   "api_unreachable",
    "API Unhealthy":                     "api_unhealthy",
    "Monitoring API Error":              "monitoring_api_error",
    "Datastore Missing":                 "datastore_missing",
    "Ntfy Delivery Failed":              "ntfy_delivery_failed",
    "Heartbeat Failed":                  "heartbeat_failed",
    "Immutable Backup Disable Pending":  "immutable_disable_pending",
    "Replication Never Synced":          "replication_never_synced",
    "Replication Stale":                 "replication_stale",
    "Push Sync Missed":                  "push_sync_missed",
    "Push Group Missing":                "push_group_missing",
    "Push Sync Failed":                  "push_sync_failed",
}
MAX_CURRENT_SNAPSHOT_DETAILS = 24
MAX_OBSERVED_SNAPSHOT_HISTORY = 1000
MAX_NOTIFICATION_LOG_ENTRIES = 500
GROUP_RULES_VERSION = 1
GROUP_RULES_PATH = DATA_DIR / "group_rules.json"
INTERVAL_MODEL_MAX_MINUTES = 360

DEFAULT_CONFIG = {
    "api_base": "https://api.remote-backups.com",
    # "ntfy_url": "https://ntfy.sh",  # Example: configure this to enable push notifications
    "ntfy_topic": "",  # REQUIRED: set this to enable push notifications (e.g., "your-pbs-alerts")
    "ntfy_token": "",
    "ignored_groups": [],
    "thresholds": {
        "storage_warn_percent": 80,
        "storage_crit_percent": 90,
        "gc_max_age_hours": 36,
        "verification_max_age_days": 14,
        "replication_stale_multiplier": 2.0,
        "replication_stale_grace_minutes": 30,
    },
    "quiet_hours": {
        "enabled": False,
        "start": "22:00",
        "end": "07:00",
        "min_priority": 4,
    },
    "notification_priorities": {
        "warning": 4,   # high — storage warnings, overdue GC/verification, missed backups
        "critical": 5,  # urgent — critical storage, verification failure, datastore offline
        "per_alert": {},  # optional per-alert-type overrides; keys from ALERT_TITLE_TO_TYPE_KEY
    },
    "schedule_learning": {
        "enabled": True,
        "timezone": "local",
        "history_window_days": 60,
        "min_occurrences": 2,
        "time_tolerance_minutes": 30,
        "due_grace_minutes": 30,
        "stale_after_days": 8,
        "snapshot_retention_count": 50,
        "observed_snapshot_history_max": 1000,
        "downgrade_when_offschedule": True,
    },
    "alert_cooldown_minutes": 60,
    "daemon_interval_seconds": 1800,  # 30 minutes default for daemon mode
    "storage_history": {
        "raw_retention_days": 7,
        "hourly_retention_days": 30,
        "sixhour_retention_days": 90,
        "daily_retention_days": None,  # null → never prune daily tier.
        "min_sample_interval_seconds": 300,
        "rescale_history_max_entries": 1000,
    },
    "status_feed": {
        "enabled": True,
        "url": "https://status.remote-backups.com/index.json",
        "cache_minutes": 10,
        "lookback_minutes": 120,
        "default_host": "",
    },
    # Per-datastore (and optionally per-namespace) overrides for the host
    # used when matching alerts against the status feed. Each entry:
    #   {"datastore_id": "...", "namespace": "" | "...", "host": "..."}
    # Empty namespace = applies to all namespaces of that datastore.
    "host_overrides": [],
    # Optional list of datastore sources. An empty list falls back to a
    # single implicit remote_backups entry synthesised from `api_base`.
    # Phase 4 of the multi-source plan adds support for type="pbs".
    "sources": [],
    # Declarative push-sync links between a source datastore (typically a
    # local PBS) and a target datastore (typically the cloud).  Empty list
    # keeps the pre-sync-links behaviour; later phases consume this list
    # for 2-pass evaluation and cascade suppression.
    "sync_links": [],
}


# ─── Config value resolvers ─────────────────────────────────────────────────

def resolve_rescale_history_max(config):
    """Resolve the per-datastore rescale-history cap from config with a safe fallback."""
    sh_cfg = (config or {}).get("storage_history") if isinstance(config, dict) else None
    val = coerce_int((sh_cfg or {}).get("rescale_history_max_entries"))
    return val if val is not None and val > 0 else _MAX_RESCALE_HISTORY_ENTRIES


def resolve_observed_snapshot_history_max(config):
    """Resolve the per-group observed-snapshot history cap from config."""
    sl_cfg = (config or {}).get("schedule_learning") if isinstance(config, dict) else None
    val = coerce_int((sl_cfg or {}).get("observed_snapshot_history_max"))
    return val if val is not None and val > 0 else MAX_OBSERVED_SNAPSHOT_HISTORY


def resolve_replication_stale_params(config):
    """Resolve (multiplier, grace_minutes) for the replication-stale alert."""
    thr = (config or {}).get("thresholds") if isinstance(config, dict) else None
    thr = thr or {}
    raw_mult = thr.get("replication_stale_multiplier")
    multiplier = 2.0
    if raw_mult is not None:
        try:
            multiplier = float(raw_mult)
        except (TypeError, ValueError):
            multiplier = 2.0
    if multiplier <= 1.0:
        multiplier = 2.0
    grace = coerce_int(thr.get("replication_stale_grace_minutes"))
    if grace is None or grace < 0:
        grace = 30
    return multiplier, grace


# ─── Config / state I/O ─────────────────────────────────────────────────────

def auto_migrate_config(config_path, example_path):
    """Update existing config.json with missing keys from config.json.example."""
    if not config_path.exists() or not example_path.exists():
        return

    try:
        with open(config_path) as f:
            current_config = json.load(f)
        with open(example_path) as f:
            example_config = json.load(f)
            
        modified = False
        
        def merge_dicts(curr, ex):
            nonlocal modified
            merged = {}
            for key, ex_val in ex.items():
                if key not in curr:
                    merged[key] = ex_val
                    modified = True
                else:
                    curr_val = curr[key]
                    if isinstance(ex_val, dict) and isinstance(curr_val, dict):
                        merged[key] = merge_dicts(curr_val, ex_val)
                    else:
                        merged[key] = curr_val
            for key, curr_val in curr.items():
                if key not in merged:
                    merged[key] = curr_val
            return merged
            
        new_config = merge_dicts(current_config, example_config)
        
        if modified:
            # Per-pid tmp name so concurrent callers (parallel requests, Flask
            # dev reloader) don't race on the same scratch file. os.replace is
            # atomic — the slowest writer simply overwrites with the same
            # merged content; FileNotFoundError here means another process
            # already renamed our tmp away, which is benign.
            tmp = config_path.with_name(f"{config_path.name}.{os.getpid()}.tmp")
            with open(tmp, "w") as f:
                json.dump(new_config, f, indent=2)
            try:
                os.replace(tmp, config_path)
            except FileNotFoundError:
                return
            print("Auto-migrated config.json with new keys from example.")

    except (OSError, json.JSONDecodeError, TypeError, ValueError) as e:
        print(f"Warning: Failed to auto-migrate config.json: {e}")


def load_config():
    """Load config, create from example if missing, and auto-migrate new keys."""
    example_path = Path(__file__).parent / "config.json.example"

    def _resolve_sources(raw_sources, legacy_api_base):
        try:
            return validate_source_entries(
                raw_sources, legacy_api_base=legacy_api_base,
            )
        except ValueError as e:
            raise ValueError(f"Invalid 'sources' in {CONFIG_PATH}: {e}") from e

    if CONFIG_PATH.exists():
        auto_migrate_config(CONFIG_PATH, example_path)
        with open(CONFIG_PATH) as f:
            cfg = json.load(f)
        # Merge with defaults for new keys (runtime fallback)
        merged = {**DEFAULT_CONFIG, **cfg}
        merged["thresholds"] = {**DEFAULT_CONFIG["thresholds"], **cfg.get("thresholds", {})}
        merged["quiet_hours"] = {**DEFAULT_CONFIG["quiet_hours"], **cfg.get("quiet_hours", {})}
        merged["notification_priorities"] = {
            **DEFAULT_CONFIG["notification_priorities"],
            **cfg.get("notification_priorities", {}),
        }
        merged["schedule_learning"] = {
            **DEFAULT_CONFIG["schedule_learning"],
            **cfg.get("schedule_learning", {}),
        }
        merged["storage_history"] = {
            **DEFAULT_CONFIG["storage_history"],
            **cfg.get("storage_history", {}),
        }
        merged["status_feed"] = {
            **DEFAULT_CONFIG["status_feed"],
            **(cfg.get("status_feed") or {}),
        }
        merged["host_overrides"] = cfg.get("host_overrides") or []
        merged["ignored_groups"] = normalize_ignored_groups(cfg.get("ignored_groups"))
        merged["sources"] = _resolve_sources(
            cfg.get("sources"), merged.get("api_base"),
        )
        merged["sync_links"] = normalize_sync_links(cfg.get("sync_links"))
        return merged

    if example_path.exists():
        shutil.copy(example_path, CONFIG_PATH)
        print(f"Copied config from {example_path} to {CONFIG_PATH}")
    else:
        with open(CONFIG_PATH, "w") as f:
            json.dump(DEFAULT_CONFIG, f, indent=2)
        print(f"Created default config at {CONFIG_PATH}")

    print("Edit ntfy_topic (and optionally ntfy_token) before running.")
    # Shallow copy so we never mutate DEFAULT_CONFIG when callers write
    # into the returned dict (e.g. config["ignored_groups"] = ...).
    return {
        **DEFAULT_CONFIG,
        "sources": _resolve_sources(None, DEFAULT_CONFIG.get("api_base")),
        "sync_links": [],
    }


def load_state():
    """Load persistent state and migrate it to the current schema, checking for version updates."""
    state = default_state()
    if STATE_PATH.exists():
        with open(STATE_PATH) as f:
            state = migrate_state(json.load(f))
            
    # Check for version updates
    version = "unknown"
    version_path = Path(__file__).parent.parent / "VERSION"
    if version_path.exists():
        version = version_path.read_text().strip()
        
    last_run_version = state.get("last_run_version", "unknown")
    if last_run_version != "unknown" and version != "unknown" and version != last_run_version:
        print("\n" + "="*57)
        print(f"🚀 PBS Monitor updated: {last_run_version} -> {version}")
        print("Release Notes: https://github.com/maschkef/PBS_monitor/releases/latest")
        print("="*57 + "\n")
        
    state["last_run_version"] = version
    return state


def save_state(state):
    """Persist state to disk atomically."""
    state["version"] = STATE_VERSION
    tmp = STATE_PATH.with_name(STATE_PATH.name + ".tmp")
    try:
        with open(tmp, "w") as f:
            json.dump(state, f, indent=2)
        os.replace(tmp, STATE_PATH)
    except Exception:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


# ─── API Client ──────────────────────────────────────────────────────────────
#
# HTTP calls to the Monitoring API are owned by the SourceAdapter interface
# (alerting/sources/). The module-level functions below are thin shims kept
# for the webui callers in webui/alerting_ui.py and webui/app.py — they
# construct an on-the-fly default adapter and delegate. Phase 8 of the
# multi-source plan refactors those callers to hold their own adapters.

def _default_adapter(config):
    """Build the implicit single remote-backups adapter from a legacy config.

    Prefers the first remote-backups entry in `config["sources"]`; falls back
    to synthesising one from the legacy top-level `api_base` so callers that
    hand us a pre-phase-3 dict still work. Phase 8 removes this shim once
    webui callers hold their own adapters.
    """
    entry = next(
        (s for s in (config.get("sources") or [])
         if s.get("type") == "remote_backups"),
        None,
    )
    if entry is not None:
        return build_source(entry)
    return build_source({
        "id": "default",
        "type": "remote_backups",
        "api_base": config["api_base"],
    })


def api_get(config, path, params=None):
    """Authenticated GET request to monitoring API (backwards-compat shim)."""
    return _default_adapter(config)._api_get(path, params=params)


def fetch_datastores(config):
    """Fetch all datastores with details (backwards-compat shim)."""
    return _default_adapter(config).fetch_datastores()


# ─── Inventory helpers ───────────────────────────────────────────────────────

def make_group_key(namespace, backup_type, backup_id):
    """Build a stable key for one backup group."""
    return json.dumps([
        namespace or "",
        backup_type or "",
        str(backup_id or ""),
    ], separators=(",", ":"))


def build_snapshot_record(snapshot):
    """Normalize one snapshot from the live API."""
    backup_time = coerce_int(snapshot.get("backup_time"))
    if backup_time is None:
        return None

    record = {
        "backup_time": backup_time,
        "size": coerce_int(snapshot.get("size")),
        "protected": bool(snapshot.get("protected", False)),
        "comment": snapshot.get("comment"),
    }
    # Pass through fields the WebUI backup browser needs; alerting ignores
    # them. `files` is the per-snapshot file list PBS returns inline;
    # `verification` is the PBS-only {state, upid} object (cloud API does
    # not expose it per snapshot).
    files = snapshot.get("files")
    if isinstance(files, list):
        record["files"] = files
    verification = snapshot.get("verification")
    if verification is not None:
        record["verification"] = verification
    return record


def build_backup_group_record(namespace, group, group_snapshots, snapshot_cap=MAX_CURRENT_SNAPSHOT_DETAILS):
    """Build one normalized backup-group record from API data."""
    backup_type = group.get("backup_type")
    backup_id = str(group.get("backup_id", ""))
    last_backup = coerce_int(group.get("last_backup"))
    if last_backup is None and group_snapshots:
        last_backup = group_snapshots[0]["backup_time"]

    backup_count = coerce_int(group.get("backup_count"))
    if backup_count is None:
        backup_count = len(group_snapshots)

    latest_comment = next(
        (entry.get("comment") for entry in group_snapshots if entry.get("comment")),
        None,
    )

    return {
        "group_key": make_group_key(namespace, backup_type, backup_id),
        "namespace": namespace or "",
        "backup_type": backup_type,
        "backup_id": backup_id,
        "display_name": latest_comment or group.get("comment") or f"{backup_type}/{backup_id}",
        "comment": group.get("comment"),
        "last_backup_at": unix_to_iso(last_backup),
        "backup_count": backup_count,
        "protected_snapshot_count": sum(1 for entry in group_snapshots if entry["protected"]),
        "current_snapshots": normalize_snapshot_entries(group_snapshots, snapshot_cap),
    }


def extract_namespace_backup_groups(namespace, namespace_data, snapshot_cap=MAX_CURRENT_SNAPSHOT_DETAILS):
    """Group snapshots by PBS backup group within one namespace."""
    snapshots_by_group = {}
    for snapshot in namespace_data.get("snapshots") or []:
        backup_type = snapshot.get("backup_type")
        backup_id = str(snapshot.get("backup_id", ""))
        if not backup_type:
            continue

        normalized_snapshot = build_snapshot_record(snapshot)
        if not normalized_snapshot:
            continue

        snapshots_by_group.setdefault((backup_type, backup_id), []).append(normalized_snapshot)

    groups = []
    for group in namespace_data.get("groups") or []:
        backup_type = group.get("backup_type")
        backup_id = str(group.get("backup_id", ""))
        if not backup_type:
            continue

        group_snapshots = snapshots_by_group.pop((backup_type, backup_id), [])
        groups.append(build_backup_group_record(namespace, group, group_snapshots, snapshot_cap))

    for (backup_type, backup_id), group_snapshots in snapshots_by_group.items():
        synthetic_group = {
            "backup_type": backup_type,
            "backup_id": backup_id,
            "last_backup": group_snapshots[0]["backup_time"] if group_snapshots else None,
            "backup_count": len(group_snapshots),
            "comment": None,
        }
        groups.append(build_backup_group_record(namespace, synthetic_group, group_snapshots, snapshot_cap))

    return groups


def fetch_rescale_log(config, datastore_id):
    """Fetch recent rescale-log entries (backwards-compat shim)."""
    return _default_adapter(config).fetch_rescale_log(datastore_id)


def fetch_backup_inventory(config, datastore_id):
    """Fetch full PBS backup inventory, grouped by namespace (backwards-compat shim)."""
    snapshot_cap = max(1, coerce_int(
        (config.get("schedule_learning") or {}).get("snapshot_retention_count")
    ) or MAX_CURRENT_SNAPSHOT_DETAILS)
    return _default_adapter(config).fetch_backup_inventory(
        datastore_id, snapshot_cap=snapshot_cap,
    )


# ─── Group rules ─────────────────────────────────────────────────────────────

def load_group_rules():
    """Load persisted group rules."""
    if GROUP_RULES_PATH.exists():
        with open(GROUP_RULES_PATH) as f:
            return migrate_group_rules(json.load(f))
    return default_group_rules()


def save_group_rules(group_rules):
    """Persist group rules to disk atomically."""
    group_rules["version"] = GROUP_RULES_VERSION
    tmp = GROUP_RULES_PATH.with_name(GROUP_RULES_PATH.name + ".tmp")
    try:
        with open(tmp, "w") as f:
            json.dump(group_rules, f, indent=2)
        os.replace(tmp, GROUP_RULES_PATH)
    except Exception:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


# ─── Schedule / rule sync helpers ────────────────────────────────────────────

def ensure_group_rule(group_rules, datastore_id, group_state):
    """Return the normalized persisted rule entry for one backup group."""
    rule_key = make_rule_key(
        datastore_id,
        group_state.get("namespace"),
        group_state.get("backup_type"),
        group_state.get("backup_id"),
    )
    groups = group_rules.setdefault("groups", {})
    rule = normalize_group_rule(groups.get(rule_key))
    rule["datastore_id"] = datastore_id
    rule["namespace"] = group_state.get("namespace") or ""
    rule["backup_type"] = group_state.get("backup_type") or ""
    rule["backup_id"] = str(group_state.get("backup_id", ""))
    rule["display_name"] = group_state.get("display_name") or rule.get("display_name")
    groups[rule_key] = rule
    return rule_key, rule


def sync_group_rule_from_schedule(rule, datastore_id, group_state, schedule_model):
    """Update an unlocked group rule from a learned schedule model."""
    rule["datastore_id"] = datastore_id
    rule["namespace"] = group_state.get("namespace") or ""
    rule["backup_type"] = group_state.get("backup_type") or ""
    rule["backup_id"] = str(group_state.get("backup_id", ""))
    rule["display_name"] = group_state.get("display_name")
    rule["timezone"] = schedule_model.get("timezone") or rule.get("timezone") or "local"
    rule["updated_at"] = datetime.now(UTC).isoformat()
    rule["updated_by"] = "learning"

    if schedule_model.get("kind") == "interval" and schedule_model.get("interval_minutes"):
        rule["schedule_kind"] = "interval"
        rule["interval_minutes"] = schedule_model["interval_minutes"]
        rule["daily_slots"] = []
        rule["weekly_slots"] = []
        return

    if schedule_model.get("kind") == "daily" and schedule_model.get("slots"):
        rule["schedule_kind"] = "daily"
        rule["interval_minutes"] = None
        rule["daily_slots"] = normalize_daily_slots(schedule_model.get("slots"))
        rule["weekly_slots"] = []
        return

    if schedule_model.get("kind") == "weekly" and schedule_model.get("slots"):
        rule["schedule_kind"] = "weekly"
        rule["interval_minutes"] = None
        rule["daily_slots"] = []
        rule["weekly_slots"] = normalize_weekly_slots(schedule_model.get("slots"))
        return

    rule["schedule_kind"] = "none"
    rule["interval_minutes"] = None
    rule["daily_slots"] = []
    rule["weekly_slots"] = []


def purge_expired_ignored_groups_from_disk():
    """Remove expired ignore entries from config.json and return the new list.

    Reads raw config.json, filters entries whose expires_at is in the past,
    and rewrites atomically if the list changed. Safe to call before/after
    a webui-triggered ignore write because it operates on the raw file.
    """
    if not CONFIG_PATH.exists():
        return []
    try:
        with open(CONFIG_PATH) as f:
            raw = json.load(f)
    except (OSError, json.JSONDecodeError):
        return []

    raw_groups = raw.get("ignored_groups") or []
    normalized = normalize_ignored_groups(raw_groups)
    filtered = purge_expired_ignored_groups(normalized)
    if len(filtered) == len(normalized):
        return normalized

    raw["ignored_groups"] = filtered
    tmp = CONFIG_PATH.with_name(CONFIG_PATH.name + ".tmp")
    try:
        with open(tmp, "w") as f:
            json.dump(raw, f, indent=2)
        os.replace(tmp, CONFIG_PATH)
        print(f"Removed {len(normalized) - len(filtered)} expired ignore entries from config.json")
    except OSError as exc:
        print(f"[WARN] Failed to persist expired-ignore purge: {exc}")
        with contextlib.suppress(OSError):
            tmp.unlink()
    return filtered


def purge_ignored_backup_groups(ds_state, config, datastore_id):
    """Remove ignored backup groups from persisted datastore state."""
    backup_groups = ds_state.get("backup_groups") or {}
    removed = False
    for group_key in list(backup_groups.keys()):
        group_state = backup_groups[group_key]
        if not is_group_ignored(
            config,
            datastore_id,
            group_state.get("namespace"),
            group_state.get("backup_type"),
            group_state.get("backup_id"),
        ):
            continue
        del backup_groups[group_key]
        removed = True

    if removed:
        refresh_schedule_summary(ds_state)


# ─── Datastore state management ──────────────────────────────────────────────

def ensure_datastore_state(state, ds_id, name, config=None, *, source_id=None, source_type=None):
    """Ensure the persistent state for one datastore exists and is normalized."""
    ds_state = state["datastores"].setdefault(ds_id, default_datastore_state(name))
    ds_state["name"] = name
    if source_id:
        ds_state["source_id"] = source_id
    if source_type:
        ds_state["source_type"] = source_type
    ds_state["inventory_summary"] = migrate_inventory_summary(ds_state.get("inventory_summary"))
    if not isinstance(ds_state.get("schedule_summary"), dict):
        ds_state["schedule_summary"] = {
            "learned_group_count": 0,
            "active_slot_count": 0,
        }

    backup_groups = ds_state.get("backup_groups")
    if not isinstance(backup_groups, dict):
        backup_groups = {}

    ds_state["backup_groups"] = {
        str(group_key): migrate_backup_group_state(group_state)
        for group_key, group_state in backup_groups.items()
    }
    rescale_cap = resolve_rescale_history_max(config)
    ds_state["rescale_history"] = normalize_rescale_entries(
        ds_state.get("rescale_history"),
        rescale_cap,
    )
    ds_state["storage_history"] = normalize_storage_history(ds_state.get("storage_history"))
    return ds_state


def apply_backup_inventory_state(
    ds, ds_state, backup_inventory, config,
    group_rules=None, persist_group_rules=False,
    *, evaluate_schedules=True, managed_target_groups=None,
):
    """Persist live backup inventory and evaluate conservative backup alerts.

    ``evaluate_schedules`` and ``managed_target_groups`` support the Phase 3
    2-pass monitor loop:

    - ``evaluate_schedules=False`` skips ``evaluate_missed_backup_alerts`` for
      every group and stashes the eligible groups under
      ``ds_state["_pending_schedule_eval"]`` so the caller can finish the
      evaluation after the full ``managed_target_groups`` set is known.
    - ``managed_target_groups`` is an optional set of
      ``(datastore_id, group_key)`` tuples whose groups must be skipped
      because they are the target of an active push-sync link.
    """
    raw_summary = migrate_inventory_summary(backup_inventory.get("summary"))
    metric_backup_count = coerce_int((ds.get("metrics") or {}).get("backup_count")) or 0
    tzinfo = get_schedule_timezone(config)
    datastore_id = ds.get("id", "")
    group_rules = group_rules if group_rules is not None else default_group_rules()
    rules_changed = False
    snapshot_cap = max(1, coerce_int(
        (config.get("schedule_learning") or {}).get("snapshot_retention_count")
    ) or MAX_CURRENT_SNAPSHOT_DETAILS)

    if raw_summary["snapshot_count"] == 0 and metric_backup_count > 0:
        return [], f"inventory skipped (metrics={metric_backup_count}, browser=0)", False

    previous_summary = migrate_inventory_summary(ds_state.get("inventory_summary"))
    observed_at = datetime.now(UTC).isoformat()
    current_group_keys = set()
    backup_groups = ds_state["backup_groups"]
    visible_namespaces = set()
    visible_group_count = 0
    visible_snapshot_count = 0
    # Track groups seen for the first time this run so we can skip missed-backup
    # evaluation: on first observation we load the full historical snapshot list
    # but have no prior baseline, which would produce false-positive alerts.
    new_group_keys: set = set()

    # Prune config for snapshot disappearance detection.
    # keep_last is the minimum number of snapshots PBS must retain per group after
    # any prune run, regardless of other bucket settings.  If the observed count
    # drops below min(prev_count, keep_last) the loss cannot be explained by
    # normal pruning and we raise an alert.
    prune_cfg = ds.get("prune") or {}
    keep_last = max(0, coerce_int(prune_cfg.get("keep_last")) or 0)
    snapshot_disappearances: list = []  # (group_key, curr_count, expected_min, vanished_times, group_record)

    for group_record in backup_inventory.get("groups") or []:
        if is_group_ignored(
            config,
            datastore_id,
            group_record.get("namespace"),
            group_record.get("backup_type"),
            group_record.get("backup_id"),
        ):
            continue

        group_key = group_record["group_key"]
        current_group_keys.add(group_key)
        existing_group = backup_groups.get(group_key, {})
        if not existing_group.get("first_observed_at"):
            new_group_keys.add(group_key)

        current_snapshots = normalize_snapshot_entries(
            group_record.get("current_snapshots"),
            snapshot_cap,
        )

        # ── Detect unexpected snapshot loss relative to keep_last ──
        if group_key not in new_group_keys and keep_last > 0:
            prev_count = coerce_int(existing_group.get("current_snapshot_count")) or 0
            
            curr_count_raw = coerce_int(group_record.get("backup_count"))
            curr_count = curr_count_raw if curr_count_raw is not None else len(current_snapshots)
            
            expected_min = min(prev_count, keep_last)
            if curr_count < expected_min:
                prev_times = {
                    s["backup_time"]
                    for s in (existing_group.get("current_snapshots") or [])
                    if s.get("backup_time")
                }
                curr_times = {s["backup_time"] for s in current_snapshots if s.get("backup_time")}
                vanished = sorted(prev_times - curr_times, reverse=True)
                snapshot_disappearances.append(
                    (group_key, curr_count, expected_min, vanished, group_record)
                )

        observed_snapshots = merge_snapshot_histories(
            existing_group.get("observed_snapshots"),
            current_snapshots,
            resolve_observed_snapshot_history_max(config),
        )

        display_name = group_record.get("display_name") or existing_group.get("display_name")
        if not display_name:
            display_name = f"{group_record['backup_type']}/{group_record['backup_id']}"

        comment = group_record.get("comment")
        if comment is None:
            comment = existing_group.get("comment")

        visible_namespaces.add(group_record.get("namespace") or "")
        visible_group_count += 1
        visible_snapshot_count += group_record.get("backup_count", 0) or 0

        backup_groups[group_key] = {
            "namespace": group_record.get("namespace") or "",
            "backup_type": group_record["backup_type"],
            "backup_id": group_record["backup_id"],
            "display_name": display_name,
            "comment": comment,
            "first_observed_at": existing_group.get("first_observed_at") or observed_at,
            "last_observed_at": observed_at,
            "missing_since": None,
            "last_backup_at": group_record.get("last_backup_at"),
            "current_snapshot_count": group_record.get("backup_count", 0),
            "protected_snapshot_count": group_record.get("protected_snapshot_count", 0),
            "current_snapshots": current_snapshots,
            "observed_snapshots": observed_snapshots,
            "schedule_model": existing_group.get("schedule_model", {
                "status": "learning",
                "timezone": str(tzinfo),
                "evaluated_at": None,
                "slot_count": 0,
                "active_slot_count": 0,
                "slots": [],
            }),
        }

    purge_ignored_backup_groups(ds_state, config, datastore_id)

    summary = {
        "namespace_count": len(visible_namespaces),
        "group_count": visible_group_count,
        "snapshot_count": visible_snapshot_count,
    }

    for group_key, group_state in backup_groups.items():
        if group_key not in current_group_keys and not group_state.get("missing_since"):
            group_state["missing_since"] = observed_at

    ds_state["last_inventory_at"] = observed_at
    ds_state["inventory_summary"] = summary

    alerts = []
    ds_name = ds.get("name", ds.get("id", "unknown"))

    # ── Snapshot disappearance alerts ──
    for group_key, curr_count, expected_min, vanished_times, group_record in snapshot_disappearances:
        group_state = backup_groups.get(group_key, {})
        group_display = (
            group_state.get("display_name")
            or f"{group_record['backup_type']}/{group_record['backup_id']}"
        )
        ns = group_record.get("namespace") or ""
        ns_str = f" in namespace '{ns}'" if ns else ""
        loss = expected_min - curr_count
        time_detail = ""
        if vanished_times:
            sample = ", ".join(
                datetime.fromtimestamp(t, tz=UTC).strftime("%Y-%m-%d %H:%M UTC")
                for t in vanished_times[:3]
            )
            extra = f" (+{len(vanished_times) - 3} more)" if len(vanished_times) > 3 else ""
            time_detail = f" Missing: {sample}{extra}."
        alerts.append(Alert(
            ds_name,
            "Snapshots Unexpectedly Removed",
            f"{loss} snapshot(s) for '{group_display}'{ns_str} on '{ds_name}' disappeared "
            f"outside the prune policy (keep_last={keep_last}, expected >={expected_min}, "
            f"got {curr_count}).{time_detail}",
            priority=4,
            tags=["warning", "package"],
            key=f"{ds.get('id', 'unknown')}:{group_key}:unexpected_snapshot_removal",
            datastore_id=ds.get("id") or None,
            namespace=ns or None,
        ))

    # ── All Backups Gone ──
    if previous_summary["snapshot_count"] > 0 and summary["snapshot_count"] == 0:
        alerts.append(Alert(
            ds_name,
            "All Backups Gone",
            f"Backup inventory on '{ds_name}' is now empty. Previously observed "
            f"{previous_summary['snapshot_count']} snapshots across "
            f"{previous_summary['group_count']} groups.",
            priority=5,
            tags=["rotating_light", "package"],
            key=f"{ds.get('id', 'unknown')}:all_backups_gone",
            datastore_id=ds.get("id") or None,
        ))

    learned_group_count = 0
    active_slot_count = 0
    learning_enabled = (config.get("schedule_learning") or {}).get("enabled", True)
    managed = managed_target_groups or set()
    eligible_eval_keys: list[str] = []
    for group_key in current_group_keys:
        group_state = backup_groups[group_key]
        rule_key, rule = ensure_group_rule(group_rules, datastore_id, group_state)
        learned_model = group_state.get("learned_schedule_model")

        if learning_enabled:
            learned_model = evaluate_schedule_model(group_state, config, tzinfo)
            if schedule_model_has_definition(learned_model) and persist_group_rules and not rule.get("locked"):
                previous_rule = json.dumps(rule, sort_keys=True)
                sync_group_rule_from_schedule(rule, datastore_id, group_state, learned_model)
                if json.dumps(rule, sort_keys=True) != previous_rule:
                    rules_changed = True

        configured_model = build_schedule_model_from_rule(rule, str(tzinfo))
        if rule.get("locked") and schedule_model_has_definition(configured_model):
            effective_model = configured_model
        elif schedule_model_has_definition(learned_model):
            effective_model = learned_model
        elif schedule_model_has_definition(configured_model):
            effective_model = configured_model
        else:
            effective_model = learned_model or configured_model

        group_state["group_rule_key"] = rule_key
        group_state["group_rule"] = normalize_group_rule(rule)
        group_state["learned_schedule_model"] = learned_model
        group_state["schedule_model"] = effective_model

        if schedule_model_has_definition(learned_model):
            learned_group_count += 1
        active_slot_count += effective_model.get("active_slot_count", 0)
        if group_key in new_group_keys:
            # First observation this run: we have snapshot history but no prior baseline.
            # Skip missed-backup evaluation to avoid false-positive alerts on startup.
            continue
        if not evaluate_schedules:
            # Defer evaluation until the caller knows the full set of managed
            # (push-sync-target) groups; run_check() replays these in Pass 2.
            eligible_eval_keys.append(group_key)
            continue
        if (datastore_id, group_key) in managed:
            # Managed by an active push-sync link — Pass 2 of run_check will
            # leave these silent to avoid cascading alerts from the source.
            continue
        alerts.extend(evaluate_missed_backup_alerts(ds, group_state, effective_model, config, tzinfo))

    if not evaluate_schedules:
        ds_state["_pending_schedule_eval"] = {"group_keys": eligible_eval_keys}
    else:
        ds_state.pop("_pending_schedule_eval", None)

    ds_state["schedule_summary"] = {
        "learned_group_count": learned_group_count,
        "active_slot_count": active_slot_count,
    }

    summary_line = (
        f"{summary['group_count']} groups / {summary['snapshot_count']} snapshots / "
        f"{active_slot_count} active slots"
    )
    return (alerts, summary_line, rules_changed)


def check_datastore(
    ds, config, state, backup_inventory=None, group_rules=None,
    persist_group_rules=False, *, evaluate_schedules=True,
    managed_target_groups=None,
):
    """Check a single datastore for problems. Returns alerts and backup status.

    ``evaluate_schedules`` and ``managed_target_groups`` flow through to
    :func:`apply_backup_inventory_state`; see its docstring for the Phase 3
    2-pass semantics. Default behaviour (both kwargs omitted) is identical to
    the pre-Phase-3 single-pass flow.
    """
    alerts = []
    ds_id = ds.get("id", "")
    name = ds.get("name", ds.get("id", "unknown"))
    ds_state = ensure_datastore_state(
        state, ds_id, name, config,
        source_id=ds.get("source_id"),
        source_type=ds.get("source_type"),
    )
    purge_ignored_backup_groups(ds_state, config, ds_id)
    thresholds = config["thresholds"]
    metrics = ds.get("metrics") or {}
    gc = ds.get("gc") or {}
    verification = ds.get("verification") or {}
    immutable = ds.get("immutable_backup") or {}
    replication = ds.get("replication") or {}

    # ── Metrics unavailable (host offline) ──
    if not metrics:
        alerts.append(Alert(
            name,
            "Host Offline",
            f"Datastore '{name}' — host server is unreachable. Metrics unavailable.",
            priority=4,
            tags=["warning", "cloud"],
            datastore_id=ds_id or None,
        ))
        return alerts, "host offline"

    # ── Storage usage ──
    used_pct = metrics.get("used_percent", 0)
    used_human = format_bytes(metrics.get("used_bytes", 0))
    avail_human = format_bytes(metrics.get("available_bytes", 0))

    if used_pct >= thresholds["storage_crit_percent"]:
        alerts.append(Alert(
            name,
            "Storage Critical",
            f"Datastore '{name}' at {used_pct}% — {used_human} used, {avail_human} free.",
            priority=5,
            tags=["rotating_light", "floppy_disk"],
        ))
    elif used_pct >= thresholds["storage_warn_percent"]:
        alerts.append(Alert(
            name,
            "Storage Warning",
            f"Datastore '{name}' at {used_pct}% — {used_human} used, {avail_human} free.",
            priority=3,
            tags=["warning", "floppy_disk"],
        ))

    # ── GC status ──
    # Skipped entirely when the source doesn't provide any GC data (e.g.
    # a PBS source before Phase 6). An empty dict means "unknown", not
    # "overdue" — otherwise hours_since(None) would always exceed the
    # threshold and raise a false "GC Overdue inf hours" alert.
    if gc:
        if gc.get("status") == "error":
            alerts.append(Alert(
                name,
                "GC Failed",
                f"Garbage collection failed on '{name}'. Last run: {gc.get('last_run', 'N/A')}",
                priority=4,
                tags=["x", "broom"],
            ))
        elif gc.get("status") == "never":
            alerts.append(Alert(
                name,
                "GC Never Ran",
                f"Garbage collection has never run on '{name}'.",
                priority=3,
                tags=["warning", "broom"],
            ))
        elif gc.get("last_run") and hours_since(gc.get("last_run")) > thresholds["gc_max_age_hours"]:
            h = hours_since(gc.get("last_run"))
            alerts.append(Alert(
                name,
                "GC Overdue",
                f"GC on '{name}' last ran {h:.0f}h ago (threshold: {thresholds['gc_max_age_hours']}h).",
                priority=3,
                tags=["warning", "broom"],
            ))

    # ── Verification status ── (same no-data semantics as GC above).
    if verification:
        if verification.get("status") == "error":
            alerts.append(Alert(
                name,
                "Verification Failed",
                f"Data verification failed on '{name}'! Backup integrity may be compromised. "
                f"Last run: {verification.get('last_run', 'N/A')}",
                priority=5,
                tags=["rotating_light", "shield"],
            ))
        elif verification.get("status") == "never":
            alerts.append(Alert(
                name,
                "Verification Never Ran",
                f"Data verification has never run on '{name}'.",
                priority=3,
                tags=["warning", "shield"],
            ))
        elif verification.get("last_run") and hours_since(verification.get("last_run")) > thresholds["verification_max_age_days"] * 24:
            d = hours_since(verification.get("last_run")) / 24
            alerts.append(Alert(
                name,
                "Verification Overdue",
                f"Verification on '{name}' last ran {d:.0f} days ago "
                f"(threshold: {thresholds['verification_max_age_days']}d).",
                priority=3,
                tags=["warning", "shield"],
            ))

    backup_status = "inventory unavailable"
    if backup_inventory is not None:
        backup_alerts, backup_status, rules_changed = apply_backup_inventory_state(
            ds,
            ds_state,
            backup_inventory,
            config,
            group_rules=group_rules,
            persist_group_rules=persist_group_rules,
            evaluate_schedules=evaluate_schedules,
            managed_target_groups=managed_target_groups,
        )
        alerts.extend(backup_alerts)
        if rules_changed and persist_group_rules and group_rules is not None:
            save_group_rules(group_rules)

    # ── Immutable backup disable warning ──
    if immutable.get("disable_requested"):
        alerts.append(Alert(
            name,
            "Immutable Backup Disable Pending",
            f"Immutable backups on '{name}' have a pending disable request!",
            priority=4,
            tags=["warning", "lock"],
        ))

    # ── Replication status ──
    if replication.get("enabled"):
        interval_minutes = coerce_int(replication.get("interval_minutes")) or 0
        last_sync = replication.get("last_sync")
        if not last_sync:
            alerts.append(Alert(
                name,
                "Replication Never Synced",
                f"Replication is enabled on '{name}' but no completed sync has been observed yet.",
                priority=4,
                tags=["warning", "arrow_repeat"],
            ))
        elif interval_minutes > 0:
            multiplier, grace_minutes = resolve_replication_stale_params(config)
            threshold_minutes = max(interval_minutes + grace_minutes, interval_minutes * multiplier)
            lag_minutes = hours_since(last_sync) * 60
            if lag_minutes > threshold_minutes:
                alerts.append(Alert(
                    name,
                    "Replication Stale",
                    f"Replication on '{name}' last synced {lag_minutes:.0f} minutes ago "
                    f"(interval: {interval_minutes}m, threshold: {threshold_minutes:.0f}m).",
                    priority=4,
                    tags=["warning", "arrow_repeat"],
                ))

    return alerts, backup_status


# ─── Priority resolution ─────────────────────────────────────────────────────

def _resolve_alert_priority(alert, prio_cfg: dict):
    """Return the effective ntfy priority for an alert, or None to suppress it.

    Checks per-alert overrides first, then falls back to the two-tier
    warning/critical mapping, and finally the alert's own base priority.
    Returns None when the per-alert override is set to "ignore".
    """
    per_alert = prio_cfg.get("per_alert") or {}
    type_key = ALERT_TITLE_TO_TYPE_KEY.get(alert.title)
    if type_key:
        override = per_alert.get(type_key)
        if override == "ignore":
            return None
        if override is not None:
            return max(1, min(5, int(override)))
    warn_prio = max(1, min(5, int(prio_cfg.get("warning") or 4)))
    crit_prio = max(1, min(5, int(prio_cfg.get("critical") or 5)))
    if alert.priority >= 5:
        return crit_prio
    if alert.priority >= 4:
        return warn_prio
    return alert.priority


# ─── Main check loop ─────────────────────────────────────────────────────────


def _platform_alert_key(source_id: str, title: str) -> str:
    """Build the per-source `last_alerts` key for a platform-level alert."""
    return f"platform:{source_id}:{title}"


def _collect_pbs_sync_runtime(sync_links, pbs_adapters_by_id):
    """Map ``pbs_sync_job_id`` → runtime dict for every sync-link with a PBS job.

    Walks each enabled ``sync_links`` entry that carries ``pbs_sync_job_id``,
    resolves the PBS adapter via the link's ``source_datastore_id`` (shape
    ``pbs:<source_id>:<store>``), and queries
    ``fetch_sync_job_tasks(store, job_id)``. Per-link failures are caught and
    logged so one unreachable PBS can't suppress the rest of the sync-link
    evaluation — those links just end up with ``runtime=None`` and the engine
    falls back to the declarative schedule.
    """
    runtime: dict = {}
    if not sync_links or not pbs_adapters_by_id:
        return runtime
    for link in sync_links:
        if not link.get("enabled", True):
            continue
        job_id = link.get("pbs_sync_job_id")
        if not job_id:
            continue
        source_ds_id = link.get("source_datastore_id") or ""
        if not source_ds_id.startswith("pbs:"):
            continue
        parts = source_ds_id.split(":", 2)
        if len(parts) < 3 or not parts[1] or not parts[2]:
            continue
        source_id, store = parts[1], parts[2]
        adapter = pbs_adapters_by_id.get(source_id)
        if adapter is None:
            continue
        try:
            runtime[job_id] = adapter.fetch_sync_job_tasks(store, job_id)
        except Exception as e:  # noqa: BLE001 — isolate per-link, never abort
            print(
                f"[sync-link {link.get('id')!r}] PBS task probe failed: {e}"
            )
            continue
    return runtime


def _maybe_run_pbs_backfill(adapter, ds, storage_history, config, now_ts):
    """Run PBS RRD backfill once per datastore (or on retry request).

    The guard marker ``storage_history["backfill_rrd_status"]`` is
    consulted:

    - ``None`` (never attempted) or ``status in {"error", "pending_retry"}``
      triggers a run.
    - ``status == "ok"`` or ``"unavailable"`` suppresses it so we don't
      spam PBS on every monitor cycle.

    The import is local so that non-PBS deployments don't pay the module
    load cost at monitor startup.
    """
    pbs_bf_cfg = (config.get("pbs_backfill") or {})
    if not pbs_bf_cfg.get("enabled", True):
        return
    bf_status = storage_history.get("backfill_rrd_status")
    status_val = bf_status.get("status") if isinstance(bf_status, dict) else None
    if status_val is not None and status_val not in ("error", "pending_retry"):
        return

    from alerting.sources.pbs_rrd import backfill_pbs_storage

    store_name = ds["id"].split(":", 2)[-1]
    attempted_at = datetime.now(UTC).isoformat()
    try:
        result = backfill_pbs_storage(
            adapter, store_name, storage_history, config, now_ts=now_ts,
        )
        storage_history["backfill_rrd_status"] = {
            "attempted_at": attempted_at,
            **result,
        }
        if result.get("status") == "ok":
            print(
                f"    • PBS backfill ok for {ds['id']}: "
                f"{result.get('points_added', 0)} points added"
            )
        else:
            reason = result.get("reason", "")
            print(f"    • PBS backfill unavailable for {ds['id']}: {reason}")
    except Exception as e:  # noqa: BLE001 — per-datastore isolation
        print(f"    • PBS backfill failed for {ds['id']}: {e}")
        storage_history["backfill_rrd_status"] = {
            "attempted_at": attempted_at,
            "status": "error",
            "reason": str(e),
        }


def run_check(config, state):
    """Run a single monitoring check cycle."""
    ntfy_delivery_failed = False

    # Drop any ignore entries whose expires_at has passed. Rewrites config.json
    # atomically if changes were made; refreshes the in-memory config too so
    # subsequent checks see the pruned list.
    config["ignored_groups"] = purge_expired_ignored_groups_from_disk()

    def safe_send_ntfy(cfg, alrt):
        nonlocal ntfy_delivery_failed
        try:
            return send_ntfy(cfg, alrt)
        except NtfyDeliveryError:
            ntfy_delivery_failed = True
            return False

    prio_cfg = config.get("notification_priorities") or {}

    def emit_platform_alert(alert):
        """Resolve priority, honour per-alert ``ignore``, apply cooldown, send.

        Centralises the four platform-level emission sites (API Unhealthy,
        API Unreachable, Monitoring API Error, and the outer catch-all) so
        the per-alert override (``_resolve_alert_priority`` returning None)
        actually suppresses platform alerts — mirroring the behaviour the
        main datastore-alert loop already has.
        """
        resolved = _resolve_alert_priority(alert, prio_cfg)
        if resolved is None:
            return
        alert.priority = resolved
        if not should_alert(config, state, alert.key):
            return
        _enrich_alert_with_status_feed(alert, config, event_time=datetime.now(UTC))
        sent = safe_send_ntfy(config, alert)
        now_iso = datetime.now(UTC).isoformat()
        state.setdefault("last_alerts", {})[alert.key] = now_iso
        if sent:
            append_notification_log(NOTIFICATION_LOG_PATH, {
                "timestamp": now_iso,
                "source": "alerting",
                "title": alert.title,
                "message": alert.message,
                "priority": alert.priority,
                "datastore_name": alert.datastore_name,
                "alert_key": alert.key,
            })

    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"\n{'='*60}")
    print(f"PBS Monitor Check — {now}")
    print(f"{'='*60}")

    quiet = is_quiet_hours(config)
    if quiet:
        print("Quiet hours active — suppressing low-priority alerts")

    group_rules = load_group_rules()
    all_alerts = []
    snapshot_cap = max(1, coerce_int(
        (config.get("schedule_learning") or {}).get("snapshot_retention_count")
    ) or MAX_CURRENT_SNAPSHOT_DETAILS)

    # Phase 3: the monitor cycle is split in two passes so push-sync links can
    # observe data from every source before deciding what to alert on.  Pass 1
    # collects the ds dicts + inventory + non-schedule alerts; Pass 2 runs the
    # deferred missed-backup evaluation against ``managed_target_groups`` and
    # the ``evaluate_sync_links`` engine.
    pass2_datastores: list[tuple[dict, str]] = []
    fetched_datastore_ids: set[str] = set()
    # Phase 6: PBS adapters by source_id so sync-link evaluation can probe
    # /nodes/{node}/tasks?typefilter=syncjob for running/last-finished state
    # when a link carries ``pbs_sync_job_id``.
    pbs_adapters_by_id: dict[str, object] = {}

    # Iterate over all configured sources. Platform-level alerts (health,
    # fetch failures) are keyed per source so each source's cooldown state
    # is tracked independently. Phase 7: alerts also carry `source_id` so
    # push-notification titles name the affected source; `alert.title` stays
    # source-neutral so ALERT_TITLE_TO_TYPE_KEY lookups keep matching. An
    # outer try/except isolates unexpected adapter failures: one broken
    # source can never abort processing of the others.
    for source_cfg in config.get("sources") or []:
        # Resolve a usable source_id up front so we can still key an alert
        # when build_source() itself raises.
        source_id = source_cfg.get("id") or "default"
        try:
            adapter = build_source(source_cfg)
            source_id = adapter.source_id
            if (source_cfg.get("type") or "remote_backups") == "pbs":
                pbs_adapters_by_id[source_id] = adapter

            # Check API health first
            health = adapter.check_health()
            if health.status == "ok":
                print(f"API Health [{source_id}]: {health.message or 'ok'}")
            elif health.status == "degraded":
                api_status = health.message or "unknown"
                print(f"API Health [{source_id}]: {api_status}")
                emit_platform_alert(Alert(
                    "platform",
                    "API Unhealthy",
                    f"Source '{source_id}' health check returned: {api_status}",
                    priority=4,
                    tags=["warning", "cloud"],
                    key=_platform_alert_key(source_id, "API Unhealthy"),
                    source_id=source_id,
                ))
            else:  # "down"
                if health.net_issue:
                    print(f"WARNING: {health.net_issue} — local network problem, not the API itself")
                print(f"API Health [{source_id}]: UNREACHABLE ({health.error})")
                emit_platform_alert(Alert(
                    "platform",
                    "API Unreachable",
                    f"Source '{source_id}' is not reachable: {health.error}",
                    priority=5,
                    tags=["rotating_light", "cloud"],
                    key=_platform_alert_key(source_id, "API Unreachable"),
                    source_id=source_id,
                ))
                continue

            # Fetch datastores
            try:
                datastores = adapter.fetch_datastores()
            except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
                print(f"[{source_id}] Failed to fetch datastores: {e}")
                emit_platform_alert(Alert(
                    "platform",
                    "Monitoring API Error",
                    f"Source '{source_id}': failed to fetch datastores: {e}",
                    priority=4,
                    tags=["x", "cloud"],
                    key=_platform_alert_key(source_id, "Monitoring API Error"),
                    source_id=source_id,
                ))
                continue

            print(f"[{source_id}] Datastores found: {len(datastores)}")

            # Detect datastores known to state but no longer reported by this
            # source. Fires one alert per vanished datastore and marks the
            # entry so subsequent cycles stay quiet until the datastore
            # reappears (handled below in the per-ds loop). The diff is
            # scoped by source_type + source_id so a datastore belonging to
            # a different source is never falsely flagged. Skipped during
            # fetch failures because those `continue` above — a down source
            # must not look like a mass-deletion.
            source_type_cfg = source_cfg.get("type") or "remote_backups"
            current_ids = {ds.get("id") for ds in datastores if ds.get("id")}
            for ds_id, ds_state in state.get("datastores", {}).items():
                if ds_state.get("source_id") != source_id:
                    continue
                if ds_state.get("source_type") != source_type_cfg:
                    continue
                if ds_id in current_ids:
                    continue
                if ds_state.get("vanished_at"):
                    continue
                observed_at = datetime.now(UTC).isoformat()
                ds_state["vanished_at"] = observed_at
                ds_name = ds_state.get("name") or ds_id
                last_seen = ds_state.get("last_inventory_at") or "never"
                emit_platform_alert(Alert(
                    ds_name,
                    "Datastore Missing",
                    f"Datastore '{ds_name}' ({ds_id}) is no longer reported by "
                    f"source '{source_id}'. Last inventory: {last_seen}. State "
                    f"retained; delete manually if the removal was intentional.",
                    priority=5,
                    tags=["rotating_light", "package"],
                    key=f"{ds_id}:datastore_missing",
                    datastore_id=ds_id,
                    source_id=source_id,
                ))

            for ds in datastores:
                name = ds.get("name", ds.get("id", "?"))
                metrics = ds.get("metrics") or {}
                backup_inventory = None
                backup_inventory_error = None
                if metrics:
                    try:
                        backup_inventory = adapter.fetch_backup_inventory(
                            ds.get("id", ""), snapshot_cap=snapshot_cap,
                        )
                    except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
                        backup_inventory_error = str(e)

                alerts, backup_status = check_datastore(
                    ds,
                    config,
                    state,
                    backup_inventory=backup_inventory,
                    group_rules=group_rules,
                    persist_group_rules=True,
                    evaluate_schedules=False,
                )

                ds_id = ds.get("id", "")
                if ds_id and backup_inventory is not None:
                    pass2_datastores.append((ds, ds_id))
                    fetched_datastore_ids.add(ds_id)
                if ds_id:
                    recovered_state = state["datastores"].get(ds_id)
                    if isinstance(recovered_state, dict) and recovered_state.get("vanished_at"):
                        recovered_state["vanished_at"] = None
                        print(f"[{source_id}] Datastore '{name}' reappeared")
                if ds_id and metrics:
                    try:
                        new_rescale = adapter.fetch_rescale_log(ds_id)
                    except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
                        print(f"    • Rescale log unavailable: {e}")
                    else:
                        ds_state_ref = state["datastores"].get(ds_id)
                        if isinstance(ds_state_ref, dict):
                            ds_state_ref["rescale_history"] = merge_rescale_entries(
                                ds_state_ref.get("rescale_history"),
                                new_rescale,
                                resolve_rescale_history_max(config),
                            )

                    ds_state_ref = state["datastores"].get(ds_id)
                    if isinstance(ds_state_ref, dict):
                        storage_history = ds_state_ref.setdefault(
                            "storage_history", default_storage_history(),
                        )
                        now_ts = int(datetime.now(UTC).timestamp())
                        append_storage_sample(storage_history, {
                            "ts": now_ts,
                            "used_bytes": metrics.get("used_bytes"),
                            "available_bytes": metrics.get("available_bytes"),
                            "used_percent": metrics.get("used_percent"),
                            "source": "polled",
                        }, config)
                        promote_storage_history(storage_history, config, now_ts=now_ts)
                        prune_storage_history(storage_history, config, now_ts=now_ts)

                        if ds.get("source_type") == "pbs":
                            _maybe_run_pbs_backfill(
                                adapter, ds, storage_history, config, now_ts,
                            )

                status_str = "OFFLINE" if not metrics else f"{metrics.get('used_percent', '?')}%"
                gc_status = (ds.get("gc") or {}).get("status", "?")
                verify_status = (ds.get("verification") or {}).get("status", "?")
                print(
                    f"\n  [{name}] Storage: {status_str} | GC: {gc_status} | "
                    f"Verify: {verify_status} | Backups: {backup_status}"
                )
                if backup_inventory_error:
                    print(f"    • Backup inventory unavailable: {backup_inventory_error}")

                if alerts:
                    for a in alerts:
                        print(f"    ⚠ {a.title}: {a.message}")
                    all_alerts.extend(alerts)
                else:
                    print("    ✓ All checks passed")
        except Exception as e:  # noqa: BLE001 — intentional per-source isolation
            # Catch-all so one source's unexpected failure cannot abort the
            # others. `Exception` deliberately excludes KeyboardInterrupt /
            # SystemExit so they still propagate.
            print(f"[ERROR] Unexpected error for source '{source_id}': {e}")
            print(traceback.format_exc())
            emit_platform_alert(Alert(
                "platform",
                "Monitoring API Error",
                f"Source '{source_id}' crashed with unexpected error: {e}",
                priority=4,
                tags=["x", "cloud"],
                key=_platform_alert_key(source_id, "Monitoring API Error"),
                source_id=source_id,
            ))

    # ── Phase 3 Pass 2: deferred schedule eval + sync-link evaluation ─────
    sync_links_cfg = config.get("sync_links") or []
    managed_target_groups = collect_managed_target_groups(
        sync_links_cfg, state, config,
    )
    tzinfo = get_schedule_timezone(config)
    pass2_alerts: list[Alert] = []
    for ds, ds_id in pass2_datastores:
        ds_state = state.get("datastores", {}).get(ds_id)
        if not isinstance(ds_state, dict):
            continue
        pending = ds_state.pop("_pending_schedule_eval", None)
        if not pending:
            continue
        for group_key in pending.get("group_keys") or []:
            if (ds_id, group_key) in managed_target_groups:
                continue
            group_state = (ds_state.get("backup_groups") or {}).get(group_key)
            if not isinstance(group_state, dict):
                continue
            effective_model = group_state.get("schedule_model")
            if not isinstance(effective_model, dict):
                continue
            pass2_alerts.extend(evaluate_missed_backup_alerts(
                ds, group_state, effective_model, config, tzinfo,
            ))

    if sync_links_cfg:
        pbs_sync_runtime = _collect_pbs_sync_runtime(
            sync_links_cfg, pbs_adapters_by_id,
        )
        sync_alerts, sync_link_states = evaluate_sync_links(
            sync_links_cfg, state, config,
            fetched_datastore_ids=fetched_datastore_ids,
            pbs_sync_runtime=pbs_sync_runtime,
        )
        state["sync_links"] = sync_link_states
        pass2_alerts.extend(sync_alerts)
    else:
        state["sync_links"] = {}

    if pass2_alerts:
        print("\nPush-sync / deferred-schedule evaluation:")
        for a in pass2_alerts:
            print(f"    ⚠ {a.title}: {a.message}")
    all_alerts.extend(pass2_alerts)

    # Auto-clear user acknowledgements that have resolved (alert_key no longer
    # appears in this cycle's alerts) or whose expires_at has passed.
    acks = state.setdefault("acknowledged_alerts", {})
    if acks:
        active_keys = {a.key for a in all_alerts}
        for key in list(acks.keys()):
            entry = acks.get(key) or {}
            expires_at_raw = entry.get("expires_at")
            if expires_at_raw and _is_expired(expires_at_raw):
                del acks[key]
                continue
            if entry.get("until_resolved") and key not in active_keys:
                del acks[key]

    # Send alerts
    sent = 0
    skipped = 0
    for alert in all_alerts:
        resolved = _resolve_alert_priority(alert, prio_cfg)
        if resolved is None:
            skipped += 1
            continue
        alert.priority = resolved
        if quiet and alert.priority < config["quiet_hours"].get("min_priority", 4):
            skipped += 1
            continue
        if not should_alert(config, state, alert.key):
            skipped += 1
            continue
        _enrich_alert_with_status_feed(alert, config, event_time=datetime.now(UTC))
        if safe_send_ntfy(config, alert):
            now_iso = datetime.now(UTC).isoformat()
            state.setdefault("last_alerts", {})[alert.key] = now_iso
            suppress_until = getattr(alert, "suppress_until", None)
            if suppress_until:
                state.setdefault("alert_suppress_until", {})[alert.key] = suppress_until
            append_notification_log(NOTIFICATION_LOG_PATH, {
                "timestamp": now_iso,
                "source": "alerting",
                "title": alert.title,
                "message": alert.message,
                "priority": alert.priority,
                "datastore_name": alert.datastore_name,
                "alert_key": alert.key,
            })
            sent += 1

    print(f"\nAlerts: {len(all_alerts)} detected, {sent} sent, {skipped} skipped (cooldown/quiet)")

    heartbeat_url = config.get("heartbeat_url", "").strip()
    heartbeat_fail_url = config.get("heartbeat_fail_url", "").strip()

    # Determine which URL to ping:
    # - Both URLs configured: fail URL on alerts, success URL otherwise.
    # - Only heartbeat_url: ping on success, no ping on alerts — the heartbeat timeout
    #   itself signals the problem to the monitoring tool (e.g. Uptime Kuma push monitor).
    # - Only heartbeat_fail_url: ping it on alerts, nothing on success.
    # Acknowledged alerts are excluded so an operator-silenced problem does not
    # keep the external monitor red. Cooldown is intentionally NOT filtered —
    # a cooled-down alert still represents a real, unresolved issue.
    has_alerts = any(not is_acknowledged(state, a.key) for a in all_alerts)
    if heartbeat_fail_url and heartbeat_url:
        ping_url = heartbeat_fail_url if has_alerts else heartbeat_url
    elif heartbeat_fail_url:
        ping_url = heartbeat_fail_url if has_alerts else ""
    elif heartbeat_url:
        ping_url = "" if has_alerts else heartbeat_url
    else:
        ping_url = ""

    if ntfy_delivery_failed:
        # ntfy is broken — ping heartbeat_fail_url (if set) to actively signal the failure.
        # heartbeat_url is intentionally skipped: pinging it would either clear an alarm already
        # set via the fail URL, or (when only heartbeat_url is configured) prevent the timeout
        # from triggering the alert in the monitoring tool.
        if heartbeat_fail_url:
            try:
                requests.get(heartbeat_fail_url, timeout=10)
                print("Pinged heartbeat fail URL to signal ntfy delivery failure.")
            except requests.RequestException as e:
                print(f"Failed to ping heartbeat fail URL after ntfy failure: {e}")
        elif heartbeat_url:
            print("Success heartbeat skipped — missed timeout will signal the ntfy delivery problem.")
        if heartbeat_fail_url or heartbeat_url:
            ntfy_alert = Alert(
                "platform",
                "Ntfy Delivery Failed",
                "Failed to deliver one or more alerts via ntfy. "
                "Check ntfy configuration. (This event is log-only; no ntfy push was sent.)",
                priority=5,
                tags=["rotating_light", "network"],
            )
            ntfy_alert.priority = _resolve_alert_priority(ntfy_alert, prio_cfg)
            if should_alert(config, state, ntfy_alert.key):
                now_iso = datetime.now(UTC).isoformat()
                state.setdefault("last_alerts", {})[ntfy_alert.key] = now_iso
                append_notification_log(NOTIFICATION_LOG_PATH, {
                    "timestamp": now_iso,
                    "source": "alerting",
                    "title": ntfy_alert.title,
                    "message": ntfy_alert.message,
                    "priority": ntfy_alert.priority,
                    "datastore_name": ntfy_alert.datastore_name,
                    "alert_key": ntfy_alert.key,
                })
    elif ping_url:
        try:
            requests.get(ping_url, timeout=10)
            print(f"Pinged heartbeat URL: {ping_url}")
        except requests.RequestException as e:
            print(f"Failed to ping heartbeat URL: {e}")
            hb_alert = Alert(
                "platform",
                "Heartbeat Failed",
                f"Failed to ping heartbeat URL: {e}",
                priority=5,
                tags=["rotating_light", "network"],
            )
            hb_alert.priority = _resolve_alert_priority(hb_alert, prio_cfg)
            if should_alert(config, state, hb_alert.key):
                now_iso = datetime.now(UTC).isoformat()
                state.setdefault("last_alerts", {})[hb_alert.key] = now_iso
                append_notification_log(NOTIFICATION_LOG_PATH, {
                    "timestamp": now_iso,
                    "source": "alerting",
                    "title": hb_alert.title,
                    "message": hb_alert.message,
                    "priority": hb_alert.priority,
                    "datastore_name": hb_alert.datastore_name,
                    "alert_key": hb_alert.key,
                })
                try:
                    send_ntfy(config, hb_alert)
                except NtfyDeliveryError:
                    pass

    save_state(state)


def main():
    parser = argparse.ArgumentParser(description="PBS Monitor — Alerting for remote-backups.com")
    parser.add_argument(
        "--daemon", nargs="?", const=0, type=int, metavar="SECONDS",
        help=(
            "Run continuously, checking every N seconds. "
            "Use --daemon without a value or --daemon 0 to read daemon_interval_seconds from config."
        ),
    )
    args = parser.parse_args()

    state = load_state()

    if args.daemon is not None:
        config = load_config()
        interval_override = args.daemon if args.daemon > 0 else None

        def resolve_daemon_interval(current_config):
            configured_interval = coerce_int(current_config.get("daemon_interval_seconds"))
            interval = interval_override or configured_interval
            if interval is None or interval < 60:
                return DEFAULT_CONFIG["daemon_interval_seconds"]
            return interval

        print(f"Running in daemon mode, interval: {resolve_daemon_interval(config)}s")
        running = True

        def handle_signal(sig, frame):
            nonlocal running
            print("\nShutting down...")
            running = False

        signal.signal(signal.SIGINT, handle_signal)
        signal.signal(signal.SIGTERM, handle_signal)

        while running:
            config = load_config()
            interval = resolve_daemon_interval(config)
            run_check(config, state)
            for _ in range(interval):
                if not running:
                    break
                time.sleep(1)
    else:
        config = load_config()
        run_check(config, state)


if __name__ == "__main__":
    main()
