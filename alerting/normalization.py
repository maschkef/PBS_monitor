"""Pure data normalization, migration, and default-state helpers.

No file I/O.  All functions are stateless and have no external dependencies
beyond the Python standard library.  Imported by schedule.py and monitor.py.
"""

import json
import re
from datetime import UTC, datetime

# ── Basic numeric / time converters ──────────────────────────────────────────

def coerce_int(value):
    """Convert a value to int if possible, else return None."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def unix_to_iso(timestamp):
    """Convert a UNIX timestamp to an ISO 8601 string."""
    timestamp = coerce_int(timestamp)
    if timestamp is None:
        return None
    return datetime.fromtimestamp(timestamp, UTC).isoformat()


def format_schedule_time(minute_of_day):
    """Format a minute-of-day integer as HH:MM."""
    hours = minute_of_day // 60
    minutes = minute_of_day % 60
    return f"{hours:02d}:{minutes:02d}"


def weekday_name(index):
    """Return a short weekday name for a 0-based weekday index."""
    return ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][index]


# ── Rule / group key helpers ──────────────────────────────────────────────────

def make_rule_key(datastore_id, namespace, backup_type, backup_id):
    """Build a stable JSON-encoded composite key for persisted group rules."""
    return json.dumps([
        datastore_id or "",
        namespace or "",
        backup_type or "",
        str(backup_id or ""),
    ], separators=(",", ":"))


# ── Slot / rule normalization ─────────────────────────────────────────────────

def normalize_weekly_slots(slots):
    """Normalize and sort weekly slot definitions."""
    normalized = []
    seen = set()
    for slot in slots or []:
        if not isinstance(slot, dict):
            continue
        weekday = coerce_int(slot.get("weekday"))
        minute_of_day = coerce_int(slot.get("minute_of_day"))
        if weekday is None or minute_of_day is None:
            continue
        if weekday < 0 or weekday > 6:
            continue
        if minute_of_day < 0 or minute_of_day > ((24 * 60) - 1):
            continue
        key = (weekday, minute_of_day)
        if key in seen:
            continue
        seen.add(key)
        normalized.append({
            "weekday": weekday,
            "weekday_name": weekday_name(weekday),
            "minute_of_day": minute_of_day,
            "time": format_schedule_time(minute_of_day),
        })
    normalized.sort(key=lambda item: (item["weekday"], item["minute_of_day"]))
    return normalized


def normalize_daily_slots(slots):
    """Normalize and sort daily slot definitions."""
    normalized = []
    seen = set()
    for slot in slots or []:
        if not isinstance(slot, dict):
            continue
        minute_of_day = coerce_int(slot.get("minute_of_day"))
        if minute_of_day is None:
            continue
        if minute_of_day < 0 or minute_of_day > ((24 * 60) - 1):
            continue
        if minute_of_day in seen:
            continue
        seen.add(minute_of_day)
        normalized.append({
            "minute_of_day": minute_of_day,
            "time": format_schedule_time(minute_of_day),
        })
    normalized.sort(key=lambda item: item["minute_of_day"])
    return normalized


def normalize_group_rule(raw_rule):
    """Normalize one persisted group rule entry."""
    if not isinstance(raw_rule, dict):
        raw_rule = {}

    schedule_kind = raw_rule.get("schedule_kind")
    if schedule_kind not in {"daily", "weekly", "interval", "none"}:
        schedule_kind = "none"

    interval_minutes = coerce_int(raw_rule.get("interval_minutes"))
    if interval_minutes is not None and interval_minutes <= 0:
        interval_minutes = None

    interval_anchor_minute = coerce_int(raw_rule.get("interval_anchor_minute"))
    if interval_anchor_minute is not None and not (0 <= interval_anchor_minute <= 1439):
        interval_anchor_minute = None

    return {
        "datastore_id": raw_rule.get("datastore_id") or "",
        "namespace": raw_rule.get("namespace") or "",
        "backup_type": raw_rule.get("backup_type") or "",
        "backup_id": str(raw_rule.get("backup_id", "")),
        "display_name": raw_rule.get("display_name"),
        "locked": bool(raw_rule.get("locked", False)),
        "schedule_kind": schedule_kind,
        "timezone": raw_rule.get("timezone") or "local",
        "daily_slots": normalize_daily_slots(raw_rule.get("daily_slots")),
        "weekly_slots": normalize_weekly_slots(raw_rule.get("weekly_slots")),
        "interval_minutes": interval_minutes,
        "interval_anchor_minute": interval_anchor_minute,
        "updated_at": raw_rule.get("updated_at"),
        "updated_by": raw_rule.get("updated_by") or "learning",
    }


def _parse_expires_at(raw_value):
    """Parse an expires_at value into a normalized ISO 8601 string, or None."""
    if not raw_value or not isinstance(raw_value, str):
        return None
    try:
        from alerting.schedule import parse_iso  # lazy import to avoid cycles
        dt = parse_iso(raw_value)
    except (TypeError, ValueError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.isoformat()


def _is_expired(expires_at_iso, now_utc=None):
    """Return True if the ISO 8601 timestamp is in the past."""
    if not expires_at_iso:
        return False
    try:
        from alerting.schedule import parse_iso  # lazy import to avoid cycles
        dt = parse_iso(expires_at_iso)
    except (TypeError, ValueError):
        return False
    if dt is None:
        return False
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    if now_utc is None:
        now_utc = datetime.now(UTC)
    return dt.astimezone(UTC) <= now_utc


def normalize_ignored_group(raw_group):
    """Normalize one ignored backup-group selector."""
    if not isinstance(raw_group, dict):
        return None

    normalized: dict[str, str | None] = {
        "datastore_id": None,
        "namespace": None,
        "backup_type": None,
        "backup_id": None,
        "display_name": None,
        "expires_at": None,
    }
    for key in ("datastore_id", "namespace", "backup_type", "backup_id"):
        if key not in raw_group:
            continue
        value = raw_group.get(key)
        if value is None:
            continue
        normalized[key] = str(value)
    if all(normalized[k] is None for k in ("datastore_id", "namespace", "backup_type", "backup_id")):
        return None
    if raw_group.get("display_name"):
        normalized["display_name"] = str(raw_group["display_name"])
    normalized["expires_at"] = _parse_expires_at(raw_group.get("expires_at"))
    return normalized


def normalize_ignored_groups(raw_groups):
    """Normalize the configured ignored backup-group selectors."""
    normalized = []
    for raw_group in raw_groups or []:
        entry = normalize_ignored_group(raw_group)
        if entry is not None:
            normalized.append(entry)
    return normalized


def purge_expired_ignored_groups(ignored_groups, now_utc=None):
    """Return a filtered list with expired ignore entries removed."""
    if not ignored_groups:
        return []
    return [
        entry for entry in ignored_groups
        if not _is_expired(entry.get("expires_at"), now_utc=now_utc)
    ]


# ── Push sync-link normalization ─────────────────────────────────────────────

_SYNC_LINK_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]*$")
_SYNC_LINK_ID_MAX_LEN = 64
_SYNC_LINK_SYNC_MODES = ("all", "latest")
_SYNC_LINK_SCHEDULE_KINDS = ("daily", "weekly", "interval")
_SYNC_LINK_GROUP_FILTER_PREFIXES = ("type:", "group:", "regex:")


def _normalize_namespace(raw):
    """Normalize a namespace string, stripping leading/trailing slashes."""
    if raw is None:
        return ""
    if not isinstance(raw, str):
        return ""
    return raw.strip().strip("/")


def _normalize_exclude_namespaces(raw):
    """Normalize the exclude_namespaces list; drops malformed/empty entries."""
    if not isinstance(raw, list):
        return []
    seen = set()
    result = []
    for item in raw:
        if not isinstance(item, str):
            continue
        ns = item.strip().strip("/")
        if not ns:
            continue
        if ns in seen:
            continue
        seen.add(ns)
        result.append(ns)
    return result


def _normalize_group_filter(raw):
    """Normalize a sync-link group_filter {include, exclude} dict."""
    include = []
    exclude = []
    if isinstance(raw, dict):
        for key, bucket in (("include", include), ("exclude", exclude)):
            values = raw.get(key)
            if not isinstance(values, list):
                continue
            seen = set()
            for item in values:
                if not isinstance(item, str):
                    continue
                item = item.strip()
                if not item:
                    continue
                if not item.startswith(_SYNC_LINK_GROUP_FILTER_PREFIXES):
                    continue
                if item in seen:
                    continue
                seen.add(item)
                bucket.append(item)
    return {"include": include, "exclude": exclude}


def _normalize_sync_link_schedule(raw):
    """Normalize a sync-link schedule dict (daily / weekly / interval)."""
    if not isinstance(raw, dict):
        raw = {}
    kind = raw.get("kind")
    if kind not in _SYNC_LINK_SCHEDULE_KINDS:
        kind = "daily"

    timezone = raw.get("timezone")
    if not isinstance(timezone, str) or not timezone.strip():
        timezone = "local"
    else:
        timezone = timezone.strip()

    daily_slots = normalize_daily_slots(raw.get("daily_slots"))
    weekly_slots = normalize_weekly_slots(raw.get("weekly_slots"))

    interval_minutes = coerce_int(raw.get("interval_minutes"))
    if interval_minutes is not None and interval_minutes <= 0:
        interval_minutes = None

    interval_anchor_minute = coerce_int(raw.get("interval_anchor_minute"))
    if interval_anchor_minute is not None and not (0 <= interval_anchor_minute <= 1439):
        interval_anchor_minute = None

    return {
        "kind": kind,
        "timezone": timezone,
        "daily_slots": daily_slots,
        "weekly_slots": weekly_slots,
        "interval_minutes": interval_minutes,
        "interval_anchor_minute": interval_anchor_minute,
    }


def normalize_sync_link(raw_link):
    """Normalize one user-configured push-sync link entry.

    Returns None when the entry is structurally unusable (missing id or
    endpoint). Lenient about optional fields — fills sensible defaults so
    callers can treat the output as a canonical record.
    """
    if not isinstance(raw_link, dict):
        return None

    raw_id = raw_link.get("id")
    if not isinstance(raw_id, str):
        return None
    link_id = raw_id.strip()
    if not link_id or len(link_id) > _SYNC_LINK_ID_MAX_LEN:
        return None
    if not _SYNC_LINK_ID_PATTERN.match(link_id):
        return None

    source_ds = raw_link.get("source_datastore_id")
    target_ds = raw_link.get("target_datastore_id")
    if not isinstance(source_ds, str) or not source_ds.strip():
        return None
    if not isinstance(target_ds, str) or not target_ds.strip():
        return None
    source_ds = source_ds.strip()
    target_ds = target_ds.strip()

    name = raw_link.get("name")
    if not isinstance(name, str) or not name.strip():
        name = link_id
    else:
        name = name.strip()

    source_namespace = _normalize_namespace(raw_link.get("source_namespace"))
    target_namespace = _normalize_namespace(raw_link.get("target_namespace"))
    exclude_namespaces = _normalize_exclude_namespaces(raw_link.get("exclude_namespaces"))

    max_depth = coerce_int(raw_link.get("max_depth"))
    if max_depth is not None and not (0 <= max_depth <= 7):
        max_depth = None

    sync_mode = raw_link.get("sync_mode")
    if sync_mode not in _SYNC_LINK_SYNC_MODES:
        sync_mode = "all"

    transfer_last = coerce_int(raw_link.get("transfer_last"))
    if transfer_last is not None and transfer_last < 1:
        transfer_last = None

    source_settle_minutes = coerce_int(raw_link.get("source_settle_minutes"))
    if source_settle_minutes is None or source_settle_minutes < 0:
        source_settle_minutes = 0

    push_grace_minutes = coerce_int(raw_link.get("push_grace_minutes"))
    if push_grace_minutes is None or push_grace_minutes < 1:
        push_grace_minutes = 90

    pbs_sync_job_id = raw_link.get("pbs_sync_job_id")
    if pbs_sync_job_id is not None:
        if not isinstance(pbs_sync_job_id, str) or not pbs_sync_job_id.strip():
            pbs_sync_job_id = None
        else:
            pbs_sync_job_id = pbs_sync_job_id.strip()

    created_at = raw_link.get("created_at")
    if not isinstance(created_at, str) or not created_at.strip():
        created_at = None
    else:
        created_at = created_at.strip()

    return {
        "id": link_id,
        "name": name,
        "enabled": bool(raw_link.get("enabled", True)),
        "source_datastore_id": source_ds,
        "source_namespace": source_namespace,
        "target_datastore_id": target_ds,
        "target_namespace": target_namespace,
        "exclude_namespaces": exclude_namespaces,
        "max_depth": max_depth,
        "sync_mode": sync_mode,
        "transfer_last": transfer_last,
        "schedule": _normalize_sync_link_schedule(raw_link.get("schedule")),
        "source_settle_minutes": source_settle_minutes,
        "push_grace_minutes": push_grace_minutes,
        "group_filter": _normalize_group_filter(raw_link.get("group_filter")),
        "alert_on_missing_group": bool(raw_link.get("alert_on_missing_group", True)),
        "remove_vanished": bool(raw_link.get("remove_vanished", False)),
        "pbs_sync_job_id": pbs_sync_job_id,
        "created_at": created_at,
    }


def normalize_sync_links(raw_links):
    """Normalize the configured push sync-link list; drops malformed entries."""
    if not isinstance(raw_links, list):
        return []
    result = []
    seen_ids = set()
    for raw in raw_links:
        entry = normalize_sync_link(raw)
        if entry is None:
            continue
        if entry["id"] in seen_ids:
            continue
        seen_ids.add(entry["id"])
        result.append(entry)
    return result


def normalize_acknowledged_alerts(raw_map, now_utc=None):
    """Normalize the user-controlled acknowledged-alert map.

    Expected input shape: ``{alert_key: {expires_at, until_resolved,
    acknowledged_at, note, title}}``.  Returns a dict with the same shape,
    dropping malformed entries and time-bound entries whose ``expires_at`` has
    already passed (unless ``until_resolved`` is true, in which case the entry
    stays regardless of ``expires_at``).
    """
    if not isinstance(raw_map, dict):
        return {}
    normalized = {}
    for raw_key, raw_entry in raw_map.items():
        if not isinstance(raw_key, str) or not raw_key:
            continue
        if not isinstance(raw_entry, dict):
            continue
        until_resolved = bool(raw_entry.get("until_resolved"))
        expires_at_iso = _parse_expires_at(raw_entry.get("expires_at"))
        if not until_resolved:
            if not expires_at_iso:
                continue
            if _is_expired(expires_at_iso, now_utc=now_utc):
                continue
        entry = {
            "expires_at": expires_at_iso,
            "until_resolved": until_resolved,
            "acknowledged_at": raw_entry.get("acknowledged_at") or None,
            "note": raw_entry.get("note") or None,
            "title": raw_entry.get("title") or None,
        }
        normalized[raw_key] = entry
    return normalized


def is_group_ignored(config, datastore_id, namespace, backup_type, backup_id):
    """Return True when a backup group matches an ignore selector."""
    datastore_id = str(datastore_id or "")
    namespace = str(namespace or "")
    backup_type = str(backup_type or "")
    backup_id = str(backup_id or "")

    now_utc = datetime.now(UTC)
    for ignored_group in config.get("ignored_groups") or []:
        if _is_expired(ignored_group.get("expires_at"), now_utc=now_utc):
            continue
        if ignored_group.get("datastore_id") is not None and ignored_group["datastore_id"] != datastore_id:
            continue
        if ignored_group.get("namespace") is not None and ignored_group["namespace"] != namespace:
            continue
        if ignored_group.get("backup_type") is not None and ignored_group["backup_type"] != backup_type:
            continue
        if ignored_group.get("backup_id") is not None and ignored_group["backup_id"] != backup_id:
            continue
        return True
    return False


# ── Default state constructors ────────────────────────────────────────────────

def empty_inventory_summary():
    """Return an empty backup inventory summary."""
    return {
        "namespace_count": 0,
        "group_count": 0,
        "snapshot_count": 0,
    }


def default_storage_history():
    """Return empty storage-history tiers for one datastore.

    Includes the ``backfill_rrd_status`` sibling marker used by the PBS
    RRD backfill: ``None`` means "never attempted"; a dict carries the
    outcome of the last attempt.
    """
    result: dict = {tier: [] for tier in _STORAGE_HISTORY_TIER_KEYS}
    result["backfill_rrd_status"] = None
    return result


def default_datastore_state(name="unknown"):
    """Return default persistent state for one datastore."""
    return {
        "name": name,
        "source_type": "remote_backups",
        "source_id": "default",
        "vanished_at": None,
        "last_inventory_at": None,
        "inventory_summary": empty_inventory_summary(),
        "schedule_summary": {
            "learned_group_count": 0,
            "active_slot_count": 0,
        },
        "backup_groups": {},
        "rescale_history": [],
        "storage_history": default_storage_history(),
    }


def default_state():
    """Return the default persisted state document."""
    return {
        "version": _STATE_VERSION,
        "datastores": {},
        "last_alerts": {},
        "alert_suppress_until": {},
        "acknowledged_alerts": {},
        "sync_links": {},
    }


def default_group_rules():
    """Return the default persisted group-rule document."""
    return {
        "version": _GROUP_RULES_VERSION,
        "groups": {},
    }


# Version constants (must match the values kept in monitor.py for I/O functions).
_STATE_VERSION = 2
_GROUP_RULES_VERSION = 1


# ── Snapshot history helpers ──────────────────────────────────────────────────

def normalize_snapshot_entries(entries, limit=None):
    """Normalize and deduplicate persisted snapshot entries."""
    normalized = {}
    for entry in entries or []:
        if not isinstance(entry, dict):
            continue
        backup_time = coerce_int(entry.get("backup_time"))
        if backup_time is None:
            continue
        record = {
            "backup_time": backup_time,
            "size": coerce_int(entry.get("size")),
            "protected": bool(entry.get("protected", False)),
            "comment": entry.get("comment"),
        }
        # Pass through optional WebUI-only fields; alerting ignores them.
        files = entry.get("files")
        if isinstance(files, list):
            record["files"] = files
        verification = entry.get("verification")
        if verification is not None:
            record["verification"] = verification
        normalized[backup_time] = record
    snapshots = sorted(normalized.values(), key=lambda item: item["backup_time"], reverse=True)
    if limit is not None:
        snapshots = snapshots[:limit]
    return snapshots


def merge_snapshot_histories(existing_entries, new_entries, limit):
    """Merge snapshot history by backup_time, keeping the newest entries."""
    merged = {}
    for entry in normalize_snapshot_entries(existing_entries):
        merged[entry["backup_time"]] = entry
    for entry in normalize_snapshot_entries(new_entries):
        merged[entry["backup_time"]] = entry
    return normalize_snapshot_entries(merged.values(), limit)


# ── Rescale history helpers ───────────────────────────────────────────────────

def _rescale_dedupe_key(entry):
    """Return a stable dedupe key for a normalized rescale entry."""
    entry_id = entry.get("id")
    if entry_id:
        return ("id", entry_id)
    return ("composite", entry.get("timestamp"), entry.get("from_gb"), entry.get("to_gb"))


def normalize_rescale_entries(entries, limit=None):
    """Normalize and deduplicate persisted rescale-log entries.

    Entries are sorted newest first (lexicographic sort on ISO 8601 timestamps
    is equivalent to chronological order for well-formed UTC timestamps).
    """
    normalized = {}
    for entry in entries or []:
        if not isinstance(entry, dict):
            continue
        timestamp = entry.get("timestamp")
        if not isinstance(timestamp, str) or not timestamp:
            continue
        from_gb = coerce_int(entry.get("from_gb"))
        to_gb = coerce_int(entry.get("to_gb"))
        reason = entry.get("reason") if isinstance(entry.get("reason"), str) else None
        entry_id = entry.get("id") if isinstance(entry.get("id"), str) else None
        clean = {
            "id": entry_id,
            "timestamp": timestamp,
            "from_gb": from_gb,
            "to_gb": to_gb,
            "reason": reason,
            "automatic": bool(entry.get("automatic", False)),
        }
        normalized[_rescale_dedupe_key(clean)] = clean
    ordered = sorted(normalized.values(), key=lambda item: item["timestamp"], reverse=True)
    if limit is not None:
        ordered = ordered[:limit]
    return ordered


def merge_rescale_entries(existing_entries, new_entries, limit):
    """Merge rescale history by id (or composite key), keeping newest first."""
    merged = {}
    for entry in normalize_rescale_entries(existing_entries):
        merged[_rescale_dedupe_key(entry)] = entry
    for entry in normalize_rescale_entries(new_entries):
        merged[_rescale_dedupe_key(entry)] = entry
    return normalize_rescale_entries(merged.values(), limit)


# ── Storage-usage history helpers ────────────────────────────────────────────

_STORAGE_HISTORY_TIER_KEYS = ("raw", "hourly", "sixhour", "daily")
_STORAGE_HISTORY_RAW_RETENTION_DAYS = 7
_STORAGE_HISTORY_HOURLY_RETENTION_DAYS = 30
_STORAGE_HISTORY_SIXHOUR_RETENTION_DAYS = 90
_STORAGE_HISTORY_DAILY_RETENTION_DAYS = None  # None → never prune daily tier.
_STORAGE_HISTORY_MIN_INTERVAL_SECONDS = 300

_STORAGE_HISTORY_BUCKET_SECONDS = {
    "hourly": 3600,
    "sixhour": 6 * 3600,
    "daily": 86400,
}
_SECONDS_PER_DAY = 86400


def _coerce_float(value):
    """Convert a value to float when possible, else return None."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


_STORAGE_POINT_SOURCES = ("polled", "backfill_rrd")


def _normalize_storage_point(entry):
    """Normalize one storage-history data point; return None for invalid input.

    Accepts an optional ``source`` field (one of
    ``_STORAGE_POINT_SOURCES``); legacy points without that key default
    to ``"polled"`` so pre-backfill state remains correctly labelled.
    """
    if not isinstance(entry, dict):
        return None
    ts = coerce_int(entry.get("ts"))
    if ts is None or ts <= 0:
        return None
    source = entry.get("source")
    if source not in _STORAGE_POINT_SOURCES:
        source = "polled"
    return {
        "ts": ts,
        "used_bytes": _coerce_float(entry.get("used_bytes")),
        "available_bytes": _coerce_float(entry.get("available_bytes")),
        "used_percent": _coerce_float(entry.get("used_percent")),
        "source": source,
    }


def normalize_storage_history(obj):
    """Normalize a storage_history object into the canonical four-tier shape.

    Also passes the ``backfill_rrd_status`` sibling through (defaulting
    to ``None``) so the RRD backfill marker survives a load/save cycle.
    """
    result: dict = {tier: [] for tier in _STORAGE_HISTORY_TIER_KEYS}
    result["backfill_rrd_status"] = None
    if not isinstance(obj, dict):
        return result
    for tier in _STORAGE_HISTORY_TIER_KEYS:
        entries = obj.get(tier)
        if not isinstance(entries, list):
            continue
        deduped = {}
        for raw in entries:
            point = _normalize_storage_point(raw)
            if point is None:
                continue
            deduped[point["ts"]] = point
        result[tier] = sorted(deduped.values(), key=lambda p: p["ts"])
    bf_status = obj.get("backfill_rrd_status")
    if isinstance(bf_status, dict) or bf_status is None:
        result["backfill_rrd_status"] = bf_status
    return result


def _storage_history_config(config):
    """Resolve storage-history settings from a config dict with safe fallbacks."""
    sh_cfg = {}
    if isinstance(config, dict):
        maybe_cfg = config.get("storage_history")
        if isinstance(maybe_cfg, dict):
            sh_cfg = maybe_cfg

    def _pos_int(key, default):
        val = coerce_int(sh_cfg.get(key))
        return val if val is not None and val > 0 else default

    daily_raw = sh_cfg.get("daily_retention_days", _STORAGE_HISTORY_DAILY_RETENTION_DAYS)
    if daily_raw is None:
        daily_retention = None
    else:
        daily_retention = coerce_int(daily_raw)
        if daily_retention is not None and daily_retention <= 0:
            daily_retention = None

    return {
        "raw_retention_days": _pos_int("raw_retention_days", _STORAGE_HISTORY_RAW_RETENTION_DAYS),
        "hourly_retention_days": _pos_int(
            "hourly_retention_days", _STORAGE_HISTORY_HOURLY_RETENTION_DAYS,
        ),
        "sixhour_retention_days": _pos_int(
            "sixhour_retention_days", _STORAGE_HISTORY_SIXHOUR_RETENTION_DAYS,
        ),
        "daily_retention_days": daily_retention,
        "min_sample_interval_seconds": _pos_int(
            "min_sample_interval_seconds", _STORAGE_HISTORY_MIN_INTERVAL_SECONDS,
        ),
    }


def append_storage_sample(history, sample, config=None):
    """Append a sample to the raw tier; dedup when the previous sample is close.

    Mutates *history* in place.  Expects the input already shaped by
    ``normalize_storage_history`` (missing keys are created on demand).
    Returns True when the sample was appended, False when skipped.
    """
    point = _normalize_storage_point(sample)
    if point is None:
        return False
    resolved = _storage_history_config(config)
    min_interval = resolved["min_sample_interval_seconds"]

    raw = history.setdefault("raw", [])
    if raw and (point["ts"] - raw[-1]["ts"]) < min_interval:
        return False
    for existing in raw:
        if existing["ts"] == point["ts"]:
            return False
    raw.append(point)
    raw.sort(key=lambda p: p["ts"])
    return True


def _median(values):
    """Return the median of *values*, ignoring None.  Empty input → None."""
    numbers = [v for v in values if v is not None]
    if not numbers:
        return None
    numbers.sort()
    n = len(numbers)
    mid = n // 2
    if n % 2 == 1:
        return float(numbers[mid])
    return (numbers[mid - 1] + numbers[mid]) / 2.0


def _promote_tier(src_entries, dst_entries, bucket_seconds, cutoff_ts):
    """Move src points older than cutoff into dst as bucket medians.

    Returns ``(remaining_src, updated_dst)``.  Buckets already present in
    *dst_entries* are preserved (we do not re-aggregate stable history).
    """
    keep = []
    aged = []
    for entry in src_entries:
        (aged if entry["ts"] < cutoff_ts else keep).append(entry)

    dst_by_ts = {entry["ts"]: entry for entry in dst_entries}
    buckets = {}
    for entry in aged:
        bucket_start = entry["ts"] - (entry["ts"] % bucket_seconds)
        buckets.setdefault(bucket_start, []).append(entry)

    for bucket_start, entries in buckets.items():
        if bucket_start in dst_by_ts:
            continue
        # Mixed polled+backfill buckets collapse to ``polled`` so promoted
        # history reflects the live-polled baseline whenever any such
        # point was present during the aggregation window.
        all_backfill = all(
            (e.get("source") or "polled") == "backfill_rrd" for e in entries
        )
        dst_by_ts[bucket_start] = {
            "ts": bucket_start,
            "used_bytes": _median(e["used_bytes"] for e in entries),
            "available_bytes": _median(e["available_bytes"] for e in entries),
            "used_percent": _median(e["used_percent"] for e in entries),
            "source": "backfill_rrd" if all_backfill else "polled",
        }

    return keep, sorted(dst_by_ts.values(), key=lambda p: p["ts"])


def promote_storage_history(history, config=None, now_ts=None):
    """Downsample aged points from one tier into the next.

    Chain: raw → hourly → sixhour → daily.  Each promotion step groups aged
    points by the destination tier's bucket size and stores the per-field
    median.  Mutates *history* in place.
    """
    if not isinstance(history, dict):
        return

    resolved = _storage_history_config(config)
    if now_ts is None:
        now_ts = int(datetime.now(UTC).timestamp())

    for tier in _STORAGE_HISTORY_TIER_KEYS:
        history.setdefault(tier, [])

    promotions = [
        ("raw", "hourly", resolved["raw_retention_days"]),
        ("hourly", "sixhour", resolved["hourly_retention_days"]),
        ("sixhour", "daily", resolved["sixhour_retention_days"]),
    ]
    for src_key, dst_key, retention_days in promotions:
        cutoff = now_ts - retention_days * _SECONDS_PER_DAY
        bucket_seconds = _STORAGE_HISTORY_BUCKET_SECONDS[dst_key]
        history[src_key], history[dst_key] = _promote_tier(
            history[src_key], history[dst_key], bucket_seconds, cutoff,
        )


def prune_storage_history(history, config=None, now_ts=None):
    """Drop daily points older than daily_retention_days when a limit is set."""
    if not isinstance(history, dict):
        return
    resolved = _storage_history_config(config)
    daily_retention = resolved["daily_retention_days"]
    if daily_retention is None:
        return
    if now_ts is None:
        now_ts = int(datetime.now(UTC).timestamp())
    cutoff = now_ts - daily_retention * _SECONDS_PER_DAY
    history["daily"] = [p for p in history.get("daily", []) if p["ts"] >= cutoff]


def insert_backfill_point(history, point, tier, boundary_ts):
    """Insert a pre-aggregated backfill point into *history* at *tier*.

    Caller is responsible for snapping *point["ts"]* to the destination
    tier's bucket boundary and for computing per-field medians across any
    source rows that collapsed into the same bucket.

    Returns True on insert / overwrite-of-backfill, False when blocked by
    the ``boundary_ts`` guard or by an existing polled sample at the same
    ``ts`` (polled-first-wins).  The inserted point always carries
    ``source="backfill_rrd"``.
    """
    if not isinstance(history, dict) or not isinstance(point, dict):
        return False
    ts = point.get("ts")
    if not isinstance(ts, int) or ts <= 0:
        return False
    if ts >= boundary_ts:
        return False
    tier_entries = history.setdefault(tier, [])
    stored = {
        "ts": ts,
        "used_bytes": point.get("used_bytes"),
        "available_bytes": point.get("available_bytes"),
        "used_percent": point.get("used_percent"),
        "source": "backfill_rrd",
    }
    for i, existing in enumerate(tier_entries):
        if existing.get("ts") == ts:
            # Legacy entries without ``source`` are treated as polled —
            # we never overwrite a live-polled sample with backfill data.
            if (existing.get("source") or "polled") == "polled":
                return False
            tier_entries[i] = stored
            return True
    tier_entries.append(stored)
    tier_entries.sort(key=lambda p: p["ts"])
    return True


# ── State / rule migration ────────────────────────────────────────────────────

def migrate_inventory_summary(summary):
    """Normalize an inventory summary loaded from state."""
    if not isinstance(summary, dict):
        return empty_inventory_summary()

    normalized = empty_inventory_summary()
    for key in normalized:
        value = coerce_int(summary.get(key))
        normalized[key] = value if value is not None else 0
    return normalized


def migrate_backup_group_state(raw_group):
    """Normalize a persisted backup-group state entry."""
    if not isinstance(raw_group, dict):
        raw_group = {}

    backup_type = raw_group.get("backup_type") or "unknown"
    backup_id = str(raw_group.get("backup_id", ""))
    current_snapshots = normalize_snapshot_entries(
        raw_group.get("current_snapshots") or raw_group.get("recent_snapshots"),
        _MAX_CURRENT_SNAPSHOT_DETAILS,
    )
    observed_snapshots = normalize_snapshot_entries(
        raw_group.get("observed_snapshots") or current_snapshots,
        _MAX_OBSERVED_SNAPSHOT_HISTORY,
    )

    current_snapshot_count = coerce_int(raw_group.get("current_snapshot_count"))
    if current_snapshot_count is None:
        current_snapshot_count = coerce_int(raw_group.get("backup_count"))
    if current_snapshot_count is None:
        current_snapshot_count = len(current_snapshots)

    protected_snapshot_count = coerce_int(raw_group.get("protected_snapshot_count"))
    if protected_snapshot_count is None:
        protected_snapshot_count = sum(1 for entry in current_snapshots if entry["protected"])

    schedule_model = raw_group.get("schedule_model")
    if not isinstance(schedule_model, dict):
        schedule_model = {
            "status": "learning",
            "timezone": "local",
            "evaluated_at": None,
            "slot_count": 0,
            "active_slot_count": 0,
            "slots": [],
        }

    learned_schedule_model = raw_group.get("learned_schedule_model")
    if not isinstance(learned_schedule_model, dict):
        learned_schedule_model = None

    return {
        "namespace": raw_group.get("namespace") or "",
        "backup_type": backup_type,
        "backup_id": backup_id,
        "display_name": raw_group.get("display_name") or raw_group.get("comment") or f"{backup_type}/{backup_id}",
        "comment": raw_group.get("comment"),
        "first_observed_at": raw_group.get("first_observed_at"),
        "last_observed_at": raw_group.get("last_observed_at"),
        "missing_since": raw_group.get("missing_since"),
        "last_backup_at": raw_group.get("last_backup_at") or raw_group.get("last_backup"),
        "current_snapshot_count": current_snapshot_count,
        "protected_snapshot_count": protected_snapshot_count,
        "current_snapshots": current_snapshots,
        "observed_snapshots": observed_snapshots,
        "learned_schedule_model": learned_schedule_model,
        "schedule_model": schedule_model,
    }


def migrate_state(raw_state):
    """Migrate older persisted state into the current schema."""
    state = {
        "version": _STATE_VERSION,
        "datastores": {},
        "last_alerts": {},
        "alert_suppress_until": {},
        "acknowledged_alerts": {},
        "sync_links": {},
    }
    if not isinstance(raw_state, dict):
        return state

    last_alerts = raw_state.get("last_alerts")
    if isinstance(last_alerts, dict):
        state["last_alerts"] = last_alerts

    suppress_until = raw_state.get("alert_suppress_until")
    if isinstance(suppress_until, dict):
        state["alert_suppress_until"] = {
            str(k): str(v) for k, v in suppress_until.items() if v
        }

    state["acknowledged_alerts"] = normalize_acknowledged_alerts(
        raw_state.get("acknowledged_alerts"),
    )

    raw_sync_links = raw_state.get("sync_links")
    if isinstance(raw_sync_links, dict):
        state["sync_links"] = {
            str(k): v for k, v in raw_sync_links.items() if isinstance(v, dict)
        }

    raw_datastores = raw_state.get("datastores")
    if not isinstance(raw_datastores, dict):
        return state

    for ds_id, raw_ds_state in raw_datastores.items():
        ds_name = ds_id
        if isinstance(raw_ds_state, dict):
            ds_name = raw_ds_state.get("name") or ds_id

        migrated_ds_state = default_datastore_state(ds_name)
        if isinstance(raw_ds_state, dict):
            raw_source_type = raw_ds_state.get("source_type")
            if isinstance(raw_source_type, str) and raw_source_type:
                migrated_ds_state["source_type"] = raw_source_type
            raw_source_id = raw_ds_state.get("source_id")
            if isinstance(raw_source_id, str) and raw_source_id:
                migrated_ds_state["source_id"] = raw_source_id
            migrated_ds_state["last_inventory_at"] = raw_ds_state.get("last_inventory_at")
            migrated_ds_state["inventory_summary"] = migrate_inventory_summary(
                raw_ds_state.get("inventory_summary")
            )
            if isinstance(raw_ds_state.get("schedule_summary"), dict):
                migrated_ds_state["schedule_summary"] = {
                    "learned_group_count": coerce_int(
                        raw_ds_state["schedule_summary"].get("learned_group_count")
                    ) or 0,
                    "active_slot_count": coerce_int(
                        raw_ds_state["schedule_summary"].get("active_slot_count")
                    ) or 0,
                }
            raw_groups = raw_ds_state.get("backup_groups")
            if isinstance(raw_groups, dict):
                migrated_ds_state["backup_groups"] = {
                    str(group_key): migrate_backup_group_state(group_state)
                    for group_key, group_state in raw_groups.items()
                }
            migrated_ds_state["rescale_history"] = normalize_rescale_entries(
                raw_ds_state.get("rescale_history"),
                _MAX_RESCALE_HISTORY_ENTRIES,
            )
            migrated_ds_state["storage_history"] = normalize_storage_history(
                raw_ds_state.get("storage_history"),
            )

        # Repair PBS entries whose source attribution was never written
        # correctly by older daemon builds — the ds_id prefix encodes the
        # source unambiguously.
        if ds_id.startswith("pbs:"):
            parts = ds_id.split(":", 2)
            if len(parts) == 3 and parts[1]:
                migrated_ds_state["source_type"] = "pbs"
                migrated_ds_state["source_id"] = parts[1]

        state["datastores"][str(ds_id)] = migrated_ds_state

    return state


def migrate_group_rules(raw_rules):
    """Normalize persisted group rules."""
    rules = {
        "version": _GROUP_RULES_VERSION,
        "groups": {},
    }
    if not isinstance(raw_rules, dict):
        return rules

    raw_groups = raw_rules.get("groups")
    if not isinstance(raw_groups, dict):
        return rules

    rules["groups"] = {
        str(rule_key): normalize_group_rule(rule)
        for rule_key, rule in raw_groups.items()
    }
    return rules


# Module-level capacity constants used by migrate_backup_group_state.
# These are set to match monitor.py's MAX_* constants and must stay in sync.
_MAX_CURRENT_SNAPSHOT_DETAILS = 24
_MAX_OBSERVED_SNAPSHOT_HISTORY = 1000
_MAX_RESCALE_HISTORY_ENTRIES = 1000
