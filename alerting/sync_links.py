"""Push-sync-link evaluation engine.

Pure computation — no file I/O, no HTTP calls. Takes a normalized ``sync_links``
list, persisted state, the global alerting config, and the set of datastore
IDs fetched in the current monitoring cycle; returns per-link alerts + state
dicts suitable for persistence into ``state["sync_links"]``.

Depends only on stdlib + ``alerting.normalization`` + ``alerting.schedule``.
"""

import json
import re
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from alerting.normalization import coerce_int, make_rule_key, unix_to_iso
from alerting.schedule import Alert, get_schedule_timezone, parse_iso

# ── Namespace helpers ──────────────────────────────────────────────────────

def normalize_namespace_path(ns):
    """Return a namespace string stripped of surrounding whitespace & slashes."""
    if ns is None:
        return ""
    if not isinstance(ns, str):
        return ""
    return ns.strip().strip("/")


def _ns_relative_to(ns, parent):
    """Return ``ns`` relative to ``parent`` (None when ns is outside parent)."""
    ns = normalize_namespace_path(ns)
    parent = normalize_namespace_path(parent)
    if not parent:
        return ns
    if ns == parent:
        return ""
    if ns.startswith(parent + "/"):
        return ns[len(parent) + 1 :]
    return None


def map_namespace(ns, link):
    """Map a source namespace onto its target namespace for ``link``.

    Returns the mapped target namespace or ``None`` when the source namespace
    is outside the link's scope (not under ``source_namespace``), is excluded
    via ``exclude_namespaces`` (exact or sub-namespace), or exceeds
    ``max_depth``.
    """
    ns = normalize_namespace_path(ns)
    source_ns = normalize_namespace_path(link.get("source_namespace"))
    target_ns = normalize_namespace_path(link.get("target_namespace"))

    relative = _ns_relative_to(ns, source_ns)
    if relative is None:
        return None

    for ex in link.get("exclude_namespaces") or []:
        ex_n = normalize_namespace_path(ex)
        if not ex_n:
            continue
        if ns == ex_n or ns.startswith(ex_n + "/"):
            return None

    max_depth = link.get("max_depth")
    if max_depth is not None:
        rel_depth = 0 if not relative else relative.count("/") + 1
        if rel_depth > max_depth:
            return None

    if not relative:
        return target_ns
    if not target_ns:
        return relative
    return f"{target_ns}/{relative}"


def _reverse_map_namespace(target_ns, link):
    """Return the source namespace that maps onto ``target_ns`` under ``link``.

    Returns None when no source namespace under the link could possibly map to
    ``target_ns`` (useful for the ``remove_vanished`` explanation helper).
    """
    target_ns = normalize_namespace_path(target_ns)
    link_src = normalize_namespace_path(link.get("source_namespace"))
    link_tgt = normalize_namespace_path(link.get("target_namespace"))
    relative = _ns_relative_to(target_ns, link_tgt)
    if relative is None:
        return None
    if not relative:
        return link_src
    if not link_src:
        return relative
    return f"{link_src}/{relative}"


# ── Group filter ───────────────────────────────────────────────────────────

def _match_filter_item(item, backup_type, backup_id):
    """Return True if a single group_filter item matches one group."""
    bt = backup_type or ""
    bid = str(backup_id or "")
    if item.startswith("type:"):
        return item[5:] == bt
    if item.startswith("group:"):
        payload = item[6:]
        if "/" not in payload:
            return False
        want_type, _, want_id = payload.partition("/")
        return want_type == bt and want_id == bid
    if item.startswith("regex:"):
        pattern = item[6:]
        try:
            return re.search(pattern, f"{bt}/{bid}") is not None
        except re.error:
            return False
    return False


def group_matches_filter(backup_type, backup_id, group_filter):
    """Return True when a group passes the sync-link group_filter.

    PBS semantics: empty ``include`` means every group is allowed. When
    ``include`` is non-empty, at least one entry must match. ``exclude``
    matches after include and removes groups from the allowed set.
    """
    group_filter = group_filter or {}
    include = group_filter.get("include") or []
    exclude = group_filter.get("exclude") or []

    if include and not any(_match_filter_item(item, backup_type, backup_id) for item in include):
        return False
    for item in exclude:
        if _match_filter_item(item, backup_type, backup_id):
            return False
    return True


# ── Topological sort ───────────────────────────────────────────────────────

def topological_sort_sync_links(sync_links):
    """Return sync_links reordered so that upstream links come first.

    For a chain A → B → C we want the A → B link evaluated before the B → C
    link so later phases that share state between passes observe a consistent
    ordering. Cycles should already have been rejected by the validator; if
    one is still present here we fall back to input order rather than raising.
    """
    links = list(sync_links or [])
    if len(links) < 2:
        return links

    by_target = {}
    for link in links:
        by_target.setdefault(link.get("target_datastore_id"), []).append(link)

    in_degree = {id(link): 0 for link in links}
    adj = {id(link): [] for link in links}
    for link in links:
        for pred in by_target.get(link.get("source_datastore_id"), []):
            if pred is link:
                continue
            adj[id(pred)].append(link)
            in_degree[id(link)] += 1

    queue = [link for link in links if in_degree[id(link)] == 0]
    out = []
    while queue:
        node = queue.pop(0)
        out.append(node)
        for nxt in adj[id(node)]:
            in_degree[id(nxt)] -= 1
            if in_degree[id(nxt)] == 0:
                queue.append(nxt)

    if len(out) != len(links):
        return links
    return out


# ── Next-push computation ──────────────────────────────────────────────────

def _tzinfo_for(timezone_name, config=None):
    """Resolve a timezone string to a ``tzinfo`` with schedule/local fallback."""
    if not timezone_name or timezone_name == "local":
        if isinstance(config, dict):
            return get_schedule_timezone(config)
        return datetime.now(UTC).astimezone().tzinfo
    try:
        return ZoneInfo(timezone_name)
    except ZoneInfoNotFoundError:
        if isinstance(config, dict):
            return get_schedule_timezone(config)
        return datetime.now(UTC).astimezone().tzinfo


def compute_next_push_after(dt, schedule, tzinfo=None):
    """Return the first scheduled push datetime >= ``dt``.

    ``dt`` may be tz-aware or naive (naive is assumed UTC). The returned
    datetime carries the schedule's tzinfo. Returns None when the schedule
    has no usable slot definition. The search window spans up to 15 local
    days so DST transitions and sparse weekly schedules resolve correctly.
    """
    if not isinstance(schedule, dict):
        return None
    kind = schedule.get("kind")
    if tzinfo is None:
        tzinfo = _tzinfo_for(schedule.get("timezone"))

    if dt.tzinfo is None:
        dt_local = dt.replace(tzinfo=UTC).astimezone(tzinfo)
    else:
        dt_local = dt.astimezone(tzinfo)

    if kind == "daily":
        slots = schedule.get("daily_slots") or []
        minutes = sorted({s["minute_of_day"] for s in slots if "minute_of_day" in s})
        if not minutes:
            return None
        for day_offset in range(8):
            day = (dt_local + timedelta(days=day_offset)).date()
            for minute in minutes:
                candidate = datetime(
                    day.year, day.month, day.day, minute // 60, minute % 60,
                    tzinfo=tzinfo,
                )
                if candidate >= dt_local:
                    return candidate
        return None

    if kind == "weekly":
        slots = schedule.get("weekly_slots") or []
        pairs = sorted({(s["weekday"], s["minute_of_day"]) for s in slots})
        if not pairs:
            return None
        for day_offset in range(15):
            day = (dt_local + timedelta(days=day_offset)).date()
            for weekday, minute in pairs:
                if day.weekday() != weekday:
                    continue
                candidate = datetime(
                    day.year, day.month, day.day, minute // 60, minute % 60,
                    tzinfo=tzinfo,
                )
                if candidate >= dt_local:
                    return candidate
        return None

    if kind == "interval":
        interval_minutes = coerce_int(schedule.get("interval_minutes"))
        if not interval_minutes or interval_minutes < 1:
            return None
        anchor = coerce_int(schedule.get("interval_anchor_minute")) or 0
        day_start = dt_local.replace(hour=0, minute=0, second=0, microsecond=0)
        anchor_dt = day_start + timedelta(minutes=anchor)
        if anchor_dt > dt_local:
            anchor_dt -= timedelta(days=1)
        delta_min = (dt_local - anchor_dt).total_seconds() / 60
        k = int(delta_min // interval_minutes)
        candidate = anchor_dt + timedelta(minutes=k * interval_minutes)
        while candidate < dt_local:
            candidate += timedelta(minutes=interval_minutes)
        return candidate

    return None


# ── Target group key / ignore helpers ──────────────────────────────────────

def _make_target_group_key(namespace, backup_type, backup_id):
    """Replicate ``alerting.monitor.make_group_key`` without creating a cycle."""
    return json.dumps(
        [namespace or "", backup_type or "", str(backup_id or "")],
        separators=(",", ":"),
    )


def _is_group_ignored(config, datastore_id, namespace, backup_type, backup_id, now_utc):
    """Return True when a group is matched by ``config["ignored_groups"]``."""
    datastore_id = str(datastore_id or "")
    namespace = str(namespace or "")
    backup_type = str(backup_type or "")
    backup_id = str(backup_id or "")

    for ignored in (config or {}).get("ignored_groups") or []:
        expires = ignored.get("expires_at")
        if expires:
            try:
                expires_dt = datetime.fromisoformat(expires)
            except ValueError:
                expires_dt = None
            if expires_dt is not None:
                if expires_dt.tzinfo is None:
                    expires_dt = expires_dt.replace(tzinfo=UTC)
                if expires_dt.astimezone(UTC) <= now_utc:
                    continue
        for field, value in (
            ("datastore_id", datastore_id),
            ("namespace", namespace),
            ("backup_type", backup_type),
            ("backup_id", backup_id),
        ):
            selector = ignored.get(field)
            if selector is not None and selector != value:
                break
        else:
            return True
    return False


def _snapshot_retention_cap(config):
    """Return the configured snapshot retention cap or None when unlimited."""
    learning = (config or {}).get("schedule_learning") or {}
    cap = coerce_int(learning.get("snapshot_retention_count"))
    if cap and cap > 0:
        return cap
    return None


# ── Managed-target enumeration ─────────────────────────────────────────────

def collect_managed_target_groups(sync_links, state, config):
    """Return the set of ``(target_ds_id, target_group_key)`` managed by links.

    Only enabled links contribute. Groups blocked by ``exclude_namespaces``,
    ``group_filter``, ``max_depth``, or ``ignored_groups`` on either endpoint
    are omitted. Used by the monitor loop (Phase 3) to suppress redundant
    schedule-based alerts on the target side.
    """
    managed = set()
    now_utc = datetime.now(UTC)
    datastores = (state or {}).get("datastores") or {}
    for link in sync_links or []:
        if not link.get("enabled", True):
            continue
        source_ds_id = link.get("source_datastore_id")
        target_ds_id = link.get("target_datastore_id")
        if not source_ds_id or not target_ds_id:
            continue
        source_state = datastores.get(source_ds_id) or {}
        for group in (source_state.get("backup_groups") or {}).values():
            ns = group.get("namespace") or ""
            bt = group.get("backup_type") or ""
            bid = str(group.get("backup_id") or "")
            mapped_ns = map_namespace(ns, link)
            if mapped_ns is None:
                continue
            if not group_matches_filter(bt, bid, link.get("group_filter")):
                continue
            if _is_group_ignored(config, source_ds_id, ns, bt, bid, now_utc):
                continue
            if _is_group_ignored(config, target_ds_id, mapped_ns, bt, bid, now_utc):
                continue
            managed.add((target_ds_id, _make_target_group_key(mapped_ns, bt, bid)))
    return managed


# ── Explanation hook for Snapshots Unexpectedly Removed ────────────────────

def is_snapshot_removal_explained_by_sync_link(
    target_ds_id, group_record, vanished_times, sync_links, state,
):
    """Return True when the vanished target snapshots are accounted for by a
    push-sync link with ``remove_vanished=true`` that intentionally dropped
    them during a sync run.

    The check requires that every vanished ``backup_time`` is also absent
    from the matching source group's ``current_snapshots``; if any vanished
    timestamp still exists on the source, the removal on the target is not
    explained by the sync and the caller should keep its alert.
    """
    if not vanished_times:
        return False
    vanished_set = {t for t in vanished_times if isinstance(t, int)}
    if not vanished_set:
        return False
    datastores = (state or {}).get("datastores") or {}
    target_ns = normalize_namespace_path(group_record.get("namespace"))
    target_bt = group_record.get("backup_type") or ""
    target_bid = str(group_record.get("backup_id") or "")

    for link in sync_links or []:
        if not link.get("enabled", True) or not link.get("remove_vanished"):
            continue
        if link.get("target_datastore_id") != target_ds_id:
            continue
        source_ns = _reverse_map_namespace(target_ns, link)
        if source_ns is None:
            continue
        source_state = datastores.get(link.get("source_datastore_id")) or {}
        source_group_key = _make_target_group_key(source_ns, target_bt, target_bid)
        source_group = (source_state.get("backup_groups") or {}).get(source_group_key)
        if source_group is None:
            return True
        current_times = {
            s["backup_time"]
            for s in (source_group.get("current_snapshots") or [])
            if isinstance(s.get("backup_time"), int)
        }
        if not (vanished_set & current_times):
            return True
    return False


# ── Main evaluator ─────────────────────────────────────────────────────────

def evaluate_sync_links(
    sync_links, state, config, *, fetched_datastore_ids, now_utc=None,
    pbs_sync_runtime=None,
):
    """Evaluate every sync link; return ``(alerts, sync_link_states)``.

    ``sync_link_states`` is keyed by link id and matches the shape documented
    in the datamodel spec. The caller is responsible for writing it back into
    ``state["sync_links"]``.

    Links whose source or target is unreachable (not polled this cycle,
    vanished, or unknown) return zero alerts but a descriptive status so the
    monitor loop and the WebUI can expose the paused state without raising
    false positives.
    """
    if now_utc is None:
        now_utc = datetime.now(UTC)
    now_utc = now_utc.astimezone(UTC)
    datastores = (state or {}).get("datastores") or {}
    prior_states = (state or {}).get("sync_links") or {}
    all_alerts = []
    all_states = {}

    for link in topological_sort_sync_links(sync_links or []):
        link_id = link.get("id")
        if not link_id:
            continue
        link_state, link_alerts = _evaluate_single_link(
            link,
            prior_states.get(link_id) or {},
            config,
            datastores=datastores,
            fetched_datastore_ids=fetched_datastore_ids,
            now_utc=now_utc,
            pbs_sync_runtime=pbs_sync_runtime,
        )
        all_states[link_id] = link_state
        all_alerts.extend(link_alerts)
    return all_alerts, all_states


def _default_baseline(link, now_utc):
    """Return the ``baseline_at`` ISO string for a link with no prior state.

    Prefer the link's ``created_at`` (set by the config writer) so pre-existing
    snapshots from before the link was declared never trigger alerts. Fall
    back to ``now_utc`` when the config lacks a creation timestamp.
    """
    raw_created = link.get("created_at")
    if isinstance(raw_created, str) and raw_created.strip():
        parsed = parse_iso(raw_created.strip())
        if parsed is not None:
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            return parsed.astimezone(UTC).isoformat()
    return now_utc.isoformat()


def _evaluate_single_link(
    link, prior, config, *, datastores, fetched_datastore_ids, now_utc,
    pbs_sync_runtime,
):
    """Return ``(link_state, [alerts])`` for one sync link."""
    source_ds_id = link["source_datastore_id"]
    target_ds_id = link["target_datastore_id"]

    baseline_at = prior.get("baseline_at") or _default_baseline(link, now_utc)
    link_state = {
        "status": "ok",
        "status_reason": None,
        "evaluated_at": now_utc.isoformat(),
        "baseline_at": baseline_at,
        "next_push_at": None,
        "cap_warnings": [],
        "pbs_task_status": None,
        "groups": {},
    }

    if not link.get("enabled", True):
        link_state["status"] = "disabled"
        link_state["status_reason"] = "Link disabled"
        return link_state, []

    source_state = datastores.get(source_ds_id)
    target_state = datastores.get(target_ds_id)

    if source_state is None or target_state is None:
        link_state["status"] = "broken_reference"
        missing = source_ds_id if source_state is None else target_ds_id
        link_state["status_reason"] = f"Unknown datastore {missing!r}"
        return link_state, []

    if source_state.get("vanished_at"):
        link_state["status"] = "paused_source_unavailable"
        link_state["status_reason"] = "Source datastore vanished"
        return link_state, []
    if target_state.get("vanished_at"):
        link_state["status"] = "paused_target_unavailable"
        link_state["status_reason"] = "Target datastore vanished"
        return link_state, []

    fetched = set(fetched_datastore_ids or ())
    if source_ds_id not in fetched:
        link_state["status"] = "paused_source_unavailable"
        link_state["status_reason"] = "Source not polled this cycle"
        return link_state, []
    if target_ds_id not in fetched:
        link_state["status"] = "paused_target_unavailable"
        link_state["status_reason"] = "Target not polled this cycle"
        return link_state, []

    schedule = link.get("schedule") or {}
    tzinfo = _tzinfo_for(schedule.get("timezone"), config)
    retention_cap = _snapshot_retention_cap(config)

    next_push = compute_next_push_after(now_utc, schedule, tzinfo)
    link_state["next_push_at"] = next_push.isoformat() if next_push else None

    runtime = None
    if pbs_sync_runtime is not None and link.get("pbs_sync_job_id"):
        runtime = pbs_sync_runtime.get(link["pbs_sync_job_id"])
        link_state["pbs_task_status"] = runtime

    worst_status = "ok"
    worst_reason = None
    alerts = []
    group_states = {}

    task_failed_alert = _maybe_build_task_failed_alert(
        link=link,
        runtime=runtime,
        target_state=target_state,
        target_ds_id=target_ds_id,
        target_source_id=target_state.get("source_id"),
        target_name=target_state.get("name") or target_ds_id,
    )
    if task_failed_alert is not None:
        alerts.append(task_failed_alert)
        worst_status = "behind"
        worst_reason = "Last push sync task failed"

    source_groups = source_state.get("backup_groups") or {}
    target_groups = target_state.get("backup_groups") or {}

    for group in source_groups.values():
        ns = group.get("namespace") or ""
        bt = group.get("backup_type") or ""
        bid = str(group.get("backup_id") or "")
        mapped_ns = map_namespace(ns, link)
        if mapped_ns is None:
            continue
        if not group_matches_filter(bt, bid, link.get("group_filter")):
            continue
        if _is_group_ignored(config, source_ds_id, ns, bt, bid, now_utc):
            continue
        if _is_group_ignored(config, target_ds_id, mapped_ns, bt, bid, now_utc):
            continue

        target_key = _make_target_group_key(mapped_ns, bt, bid)
        group_record, group_alerts, cap_warning = _evaluate_group(
            link=link,
            source_group=group,
            target_group=target_groups.get(target_key),
            mapped_ns=mapped_ns,
            baseline_at=baseline_at,
            tzinfo=tzinfo,
            now_utc=now_utc,
            runtime=runtime,
            retention_cap=retention_cap,
            source_ds_id=source_ds_id,
            target_ds_id=target_ds_id,
            target_source_id=target_state.get("source_id"),
            target_name=target_state.get("name") or target_ds_id,
        )
        group_states[target_key] = group_record
        alerts.extend(group_alerts)
        if cap_warning:
            link_state["cap_warnings"].append(cap_warning)

        status = group_record["status"]
        if status in ("behind", "missing_group"):
            worst_status = "behind"
            worst_reason = f"Group {bt}/{bid}: {status}"
        elif status == "pending_push" and worst_status == "ok":
            worst_status = "pending"

    link_state["status"] = worst_status
    link_state["status_reason"] = worst_reason
    link_state["groups"] = group_states
    return link_state, alerts


def _evaluate_group(
    *, link, source_group, target_group, mapped_ns, baseline_at, tzinfo,
    now_utc, runtime, retention_cap, source_ds_id, target_ds_id,
    target_source_id, target_name,
):
    """Return ``(group_record, alerts, cap_warning)`` for one source group."""
    ns = source_group.get("namespace") or ""
    bt = source_group.get("backup_type") or ""
    bid = str(source_group.get("backup_id") or "")
    display_name = source_group.get("display_name") or f"{bt}/{bid}"
    target_key = _make_target_group_key(mapped_ns, bt, bid)
    group_rule_key = make_rule_key(target_ds_id, mapped_ns, bt, bid)

    baseline_dt = parse_iso(baseline_at) if baseline_at else now_utc
    if baseline_dt is None:
        baseline_dt = now_utc
    if baseline_dt.tzinfo is None:
        baseline_dt = baseline_dt.replace(tzinfo=UTC)
    baseline_ts = int(baseline_dt.astimezone(UTC).timestamp())

    settle = max(0, coerce_int(link.get("source_settle_minutes")) or 0)
    grace = max(1, coerce_int(link.get("push_grace_minutes")) or 90)
    schedule = link.get("schedule") or {}

    observed = sorted(
        (
            s for s in (source_group.get("observed_snapshots") or [])
            if coerce_int(s.get("backup_time")) is not None
            and s["backup_time"] >= baseline_ts
        ),
        key=lambda s: s["backup_time"],
    )
    current_times = {
        s["backup_time"]
        for s in (source_group.get("current_snapshots") or [])
        if isinstance(s.get("backup_time"), int)
    }
    target_times = set()
    if target_group:
        target_times = {
            s["backup_time"]
            for s in (target_group.get("observed_snapshots") or [])
            if isinstance(s.get("backup_time"), int)
        }

    snapshot_rows = []
    for snap in observed:
        t_snap = datetime.fromtimestamp(snap["backup_time"], UTC)
        t_ready = t_snap + timedelta(minutes=settle)
        t_push = compute_next_push_after(t_ready, schedule, tzinfo)
        if t_push is None:
            continue
        t_due = t_push + timedelta(minutes=grace)
        if runtime and runtime.get("running"):
            max_extension = max(grace * 3, grace + 180)
            start_iso = runtime.get("starttime")
            if isinstance(start_iso, str):
                start_dt = parse_iso(start_iso)
                if start_dt is not None:
                    if start_dt.tzinfo is None:
                        start_dt = start_dt.replace(tzinfo=UTC)
                    t_due = max(t_due, start_dt + timedelta(minutes=max_extension))
        snapshot_rows.append({
            "backup_time": snap["backup_time"],
            "t_push_utc": t_push.astimezone(UTC),
            "t_due_utc": t_due.astimezone(UTC),
            "on_target": snap["backup_time"] in target_times,
            "still_on_source": snap["backup_time"] in current_times,
        })

    sync_mode = link.get("sync_mode", "all")
    transfer_last = coerce_int(link.get("transfer_last"))

    if sync_mode == "latest":
        n = transfer_last if transfer_last and transfer_last > 0 else 1
        required_rows = snapshot_rows[-n:] if snapshot_rows else []
    else:
        # ``sync_mode == "all"`` — every snapshot since the baseline must land
        # on the target.  Snapshots that already vanished from the source
        # (pruned locally before the push could run) are excluded to avoid
        # false positives: PBS can prune short-lived snapshots that never get
        # a chance to propagate, and the daemon has no way to prove whether
        # the prune happened before or after ``T_push``.
        required_rows = [r for r in snapshot_rows if r["still_on_source"] or r["on_target"]]

    pending = []
    missing = []
    for row in required_rows:
        if row["on_target"]:
            continue
        if now_utc < row["t_due_utc"]:
            pending.append(row["backup_time"])
        else:
            missing.append(row["backup_time"])

    missing_group = False
    oldest_required = required_rows[0] if required_rows else None
    if target_group is None and oldest_required and now_utc > oldest_required["t_due_utc"]:
        missing_group = True

    if missing_group:
        group_status = "missing_group"
    elif missing:
        group_status = "behind"
    elif pending:
        group_status = "pending_push"
    else:
        group_status = "synced"

    cap_warning = None
    if sync_mode == "all" and retention_cap is not None:
        backup_count = coerce_int(source_group.get("current_snapshot_count"))
        if backup_count is None:
            backup_count = len(source_group.get("current_snapshots") or [])
        if backup_count > retention_cap:
            cap_warning = {
                "target_group_key": target_key,
                "backup_count": backup_count,
                "retention_cap": retention_cap,
                "message": (
                    f"Source group {bt}/{bid} has {backup_count} snapshots "
                    f"(retention cap {retention_cap}); older push-ready "
                    "snapshots may be invisible to the sync-link engine."
                ),
            }

    latest_on_target = None
    for row in snapshot_rows:
        if row["on_target"] and (latest_on_target is None or row["backup_time"] > latest_on_target):
            latest_on_target = row["backup_time"]

    source_last_backup_at = source_group.get("last_backup_at")
    target_last_backup_at = unix_to_iso(latest_on_target) if latest_on_target is not None else (
        target_group.get("last_backup_at") if target_group else None
    )
    next_push_at = None
    next_due_at = None
    for row in required_rows:
        if row["on_target"]:
            continue
        if next_push_at is None or row["t_push_utc"] < parse_iso(next_push_at):
            next_push_at = row["t_push_utc"].isoformat()
        if next_due_at is None or row["t_due_utc"] < parse_iso(next_due_at):
            next_due_at = row["t_due_utc"].isoformat()

    group_record = {
        "target_group_key": target_key,
        "source_namespace": ns,
        "target_namespace": mapped_ns,
        "backup_type": bt,
        "backup_id": bid,
        "display_name": display_name,
        "status": group_status,
        "source_last_backup_at": source_last_backup_at,
        "target_last_backup_at": target_last_backup_at,
        "next_push_at": next_push_at,
        "due_at": next_due_at,
        "pending_backup_times": pending,
        "missing_backup_times": missing,
    }

    alerts = []
    link_id = link["id"]
    display_ns = mapped_ns or "root"
    if missing_group:
        if link.get("alert_on_missing_group", True):
            alerts.append(Alert(
                target_name,
                "Push Group Missing",
                (
                    f"Push target '{target_name}' is missing backup group "
                    f"'{display_name}' (namespace '{display_ns}') after the push "
                    f"window. Oldest expected snapshot: "
                    f"{unix_to_iso(oldest_required['backup_time'])}."
                ),
                priority=4,
                tags=["warning", "arrow_up_small"],
                key=f"sync:{link_id}:missing_group:{group_rule_key}",
                scope="group",
                group_rule_key=group_rule_key,
                datastore_id=target_ds_id,
                namespace=mapped_ns or None,
                source_id=target_source_id,
            ))
    elif missing:
        sample = ", ".join(unix_to_iso(bt) or "" for bt in missing[:3])
        extra = f" (+{len(missing) - 3} more)" if len(missing) > 3 else ""
        alerts.append(Alert(
            target_name,
            "Push Sync Missed",
            (
                f"Push target '{target_name}' is missing {len(missing)} "
                f"backup(s) for '{display_name}' (namespace '{display_ns}') "
                f"after the push window. Missing: {sample}{extra}."
            ),
            priority=4,
            tags=["warning", "arrow_up_small"],
            key=f"sync:{link_id}:missed:{group_rule_key}",
            scope="group",
            group_rule_key=group_rule_key,
            datastore_id=target_ds_id,
            namespace=mapped_ns or None,
            source_id=target_source_id,
        ))

    return group_record, alerts, cap_warning


def _maybe_build_task_failed_alert(
    *, link, runtime, target_state, target_ds_id, target_source_id, target_name,
):
    """Emit ``Push Sync Failed`` when the last PBS sync task ended in error.

    Fires at most once per link (deterministic key ``sync:<link_id>:task_failed``
    so cooldown/acknowledgement/auto-clear keep working). Includes a hint when
    the push target has ``immutable_backup.enabled == true`` — on an immutable
    target, PBS can only append new snapshots, so a failed push against it is
    usually a policy/retention mismatch worth flagging explicitly.

    When no runtime info is available (link isn't bound to a PBS job, PBS
    source isn't reachable, or no finished task has been observed yet) this
    returns ``None`` so the existing ``Push Sync Missed`` / ``Push Group
    Missing`` alerts stay the sole signal.
    """
    if not runtime:
        return None
    last_status = runtime.get("last_status")
    if not last_status:
        return None
    if last_status == "OK":
        return None

    immutable_cfg = (target_state or {}).get("immutable_backup") or {}
    immutable_hint = ""
    if immutable_cfg.get("enabled"):
        immutable_hint = (
            " Note: target has immutable_backup enabled — a failed push against "
            "an immutable datastore usually indicates a retention or replace "
            "conflict."
        )

    endtime = runtime.get("last_endtime")
    endtime_hint = f" Last task ended at {endtime}." if endtime else ""

    return Alert(
        target_name,
        "Push Sync Failed",
        (
            f"PBS sync job for push target '{target_name}' finished with "
            f"status '{last_status}'.{endtime_hint}{immutable_hint}"
        ),
        priority=4,
        tags=["warning", "arrow_up_small"],
        key=f"sync:{link['id']}:task_failed",
        scope="datastore",
        datastore_id=target_ds_id,
        source_id=target_source_id,
    )
