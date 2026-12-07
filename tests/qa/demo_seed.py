"""Write a deterministic demo ``ALERTING_DATA_DIR`` (config + state +
group rules + notification log) anchored on ``DEMO_RUN_NOW``.

The output is consumed by both standalone demo runs (`WEBUI_PORT=5112`)
and the Docker QA compose profile.  The seed intentionally includes:

- one Cloud "healthy" datastore,
- one Cloud "warning" datastore (~83 % full) with a missed-backup group
  and an acknowledged Storage-Usage alarm,
- one PBS datastore (local source).  Its storage history is seeded with
  ``source="backfill_rrd"`` samples and a corresponding
  ``backfill_rrd_status`` marker so the chart has content before the
  daemon ever runs.

The script is dependency-free — pure Python stdlib plus
``tests.qa.demo_data`` — so it can run inside the Docker images without
any extra install step.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from demo_data import (
    CLOUD_DS1_ID,
    CLOUD_DS1_NAME,
    CLOUD_DS2_ID,
    CLOUD_DS2_NAME,
    CLOUD_PUBLIC_HOST_OFFSITE,
    CLOUD_PUBLIC_HOST_PROD,
    PBS_DATASTORE_ID,
    PBS_NODE,
    PBS_SOURCE_ID,
    PBS_STORE,
    build_world,
    resolve_run_now,
)

# Projected UI defaults so the seed matches what the UI would show.
_SECONDS_PER_DAY = 86400
_NOTIFICATION_LOG_CAP = 500
_STATE_VERSION = 2
_GROUP_RULES_VERSION = 1


# ─── Utility ────────────────────────────────────────────────────────────

def _iso(epoch: float) -> str:
    from datetime import UTC, datetime
    return datetime.fromtimestamp(int(epoch), UTC).isoformat()


def _make_group_key(namespace: str, backup_type: str, backup_id: str) -> str:
    return json.dumps(
        [namespace or "", backup_type or "", str(backup_id or "")],
        separators=(",", ":"),
    )


def _make_rule_key(datastore_id: str, namespace: str, backup_type: str, backup_id: str) -> str:
    return json.dumps(
        [datastore_id or "", namespace or "", backup_type or "", str(backup_id or "")],
        separators=(",", ":"),
    )


# ─── Storage history generator ──────────────────────────────────────────

def _total_at_hour(h_ago: int, capacity_schedule: list[tuple[int, int]]) -> int:
    """Return active datastore capacity (bytes) at ``h_ago`` hours before ``run_now``.

    ``capacity_schedule`` is ordered from oldest threshold to newest:
    ``[(days_ago_threshold, total_bytes), ...]`` where each entry applies once
    ``h_ago <= days_ago_threshold * 24``.
    """
    active = capacity_schedule[0][1]
    for days_ago, total_bytes in capacity_schedule:
        if h_ago <= days_ago * 24:
            active = total_bytes
    return active


def _storage_point(ts: int, used_bytes: float, total: int, source: str) -> dict:
    used = max(round(total * 0.05), min(round(total * 0.98), round(used_bytes)))
    avail = total - used
    return {
        "ts": ts,
        "used_bytes": float(used),
        "available_bytes": float(avail),
        "used_percent": round(used / total * 100, 2),
        "source": source,
    }


def _build_storage_history(
    run_now: int,
    *,
    capacity_schedule: list[tuple[int, int]],
    start_used_bytes: float,
    target_used_bytes: float,
    daily_growth_range: tuple[float, float],
    gc_interval_days: int,
    gc_phase_days: int,
    gc_reclaim_range: tuple[float, float],
    burst_events: dict[int, float] | None = None,
    calibration_days: int = 20,
    seed: int = 42,
    source_label: str = "polled",
) -> dict:
    """Simulate 180 days of realistic PBS usage (nightly backup steps + GC drops).

    Runs chronologically hour-by-hour so ``raw``, ``hourly``, ``sixhour`` and
    ``daily`` tiers all sample the same underlying trajectory, while calibrating
    the final ``calibration_days`` window to land smoothly on
    ``target_used_bytes`` at ``ts == run_now``.
    """
    rng = random.Random(seed)
    burst_events = burst_events or {}
    max_hours = 180 * 24

    # Pre-roll daily deltas & GC drops per ``day_idx`` (days ago: 179 -> 0).
    daily_plan: dict[int, tuple[float, float]] = {}
    for d in range(179, -1, -1):
        inc = rng.uniform(*daily_growth_range) + burst_events.get(d, 0.0)
        reclaim = 0.0
        if d > 0 and gc_interval_days > 0 and (d % gc_interval_days) == gc_phase_days:
            reclaim = rng.uniform(*gc_reclaim_range)
        daily_plan[d] = (inc, reclaim)

    # Simulate chronologically from h_ago = max_hours - 1 down to 0.
    sim_used: dict[int, float] = {}
    used = float(start_used_bytes)
    for h_ago in range(max_hours - 1, -1, -1):
        ts = run_now - h_ago * 3600
        hour_utc = (ts // 3600) % 24
        day_idx = h_ago // 24
        inc, reclaim = daily_plan[day_idx]

        # Backups mostly run in the 01:00–03:00 UTC window plus small daytime syncs.
        if hour_utc == 1:
            used += inc * 0.45
        elif hour_utc == 2:
            used += inc * 0.35
        elif hour_utc == 3:
            used += inc * 0.12
        elif hour_utc in (12, 18):
            used += inc * 0.04

        if hour_utc == 5 and reclaim > 0:
            used -= reclaim

        cap = _total_at_hour(h_ago, capacity_schedule)
        used = max(cap * 0.05, min(cap * 0.95, used))
        sim_used[h_ago] = used

    # Calibrate the final window (after any recent capacity step) so ts=run_now
    # lands cleanly on target_used_bytes without distorting the step/sawtooth shape.
    calib_h = min(calibration_days * 24, max_hours - 1)
    anchor_used = sim_used[calib_h]
    sim_span = sim_used[0] - anchor_used
    target_span = target_used_bytes - anchor_used
    if abs(sim_span) > 1.0:
        scale = target_span / sim_span
        for h_ago in range(calib_h - 1, -1, -1):
            sim_used[h_ago] = anchor_used + (sim_used[h_ago] - anchor_used) * scale
    sim_used[0] = float(target_used_bytes)

    raw, hourly, sixhour, daily = [], [], [], []

    # Raw: last 7 days, hourly spacing.
    for h_ago in range(7 * 24):
        ts = run_now - h_ago * 3600
        if ts <= 0:
            continue
        cap = _total_at_hour(h_ago, capacity_schedule)
        raw.append(_storage_point(ts, sim_used[h_ago], cap, source_label))

    # Hourly: 7–30 days ago, one sample per hour.
    for h_ago in range(7 * 24, 30 * 24):
        ts = run_now - h_ago * 3600
        cap = _total_at_hour(h_ago, capacity_schedule)
        hourly.append(_storage_point(ts, sim_used[h_ago], cap, source_label))

    # Sixhour: 30–90 days ago, one sample every 6h.
    for s_total in range(30 * 4, 90 * 4):
        h_ago = s_total * 6
        ts = run_now - h_ago * 3600
        cap = _total_at_hour(h_ago, capacity_schedule)
        sixhour.append(_storage_point(ts, sim_used[h_ago], cap, source_label))

    # Daily: 90–179 days ago, one sample per day.
    for d in range(90, 180):
        h_ago = d * 24
        ts = run_now - h_ago * 3600
        cap = _total_at_hour(h_ago, capacity_schedule)
        daily.append(_storage_point(ts, sim_used[h_ago], cap, source_label))

    # Each tier must be sorted ascending by ts (canonical persistence shape).
    raw.sort(key=lambda p: p["ts"])
    hourly.sort(key=lambda p: p["ts"])
    sixhour.sort(key=lambda p: p["ts"])
    daily.sort(key=lambda p: p["ts"])

    return {
        "raw": raw,
        "hourly": hourly,
        "sixhour": sixhour,
        "daily": daily,
        "backfill_rrd_status": None,
    }


# ─── Datastore state ────────────────────────────────────────────────────

def _group_record(group_key: str, namespace: str, backup_type: str, backup_id: str,
                  last_backup_ts: int, backup_count: int, display_name: str) -> dict:
    return {
        "group_key": group_key,
        "namespace": namespace or "",
        "backup_type": backup_type,
        "backup_id": backup_id,
        "display_name": display_name,
        "comment": display_name,
        "last_backup_at": _iso(last_backup_ts),
        "backup_count": backup_count,
        "protected_snapshot_count": 0,
        "current_snapshots": [
            {
                "backup_time": last_backup_ts - i * _SECONDS_PER_DAY,
                "backup_time_iso": _iso(last_backup_ts - i * _SECONDS_PER_DAY),
                "size": 1_200_000_000 + i * 11_000_000,
                "size_human": None,
                "protected": False,
                "comment": None,
                "file_count": 2,
                "verification_state": "ok",
            }
            for i in range(5)
        ],
    }


def _cloud_ds_state_prod(run_now: int) -> dict:
    groups = {}
    for (ns, bt, bid, name, offset) in (
        ("",     "ct",   "110",     "web-frontend",      7200),
        ("",     "vm",   "201",     "postgres-primary",  5400),
        ("prod", "vm",   "202",     "postgres-replica",  6000),
        ("prod", "host", "mail-01", "mail-01 full",      3600),
    ):
        key = _make_group_key(ns, bt, bid)
        groups[key] = _group_record(key, ns, bt, bid, run_now - offset, 30, name)

    return {
        "name": CLOUD_DS1_NAME,
        "source_type": "remote_backups",
        "source_id": "cloud",
        "vanished_at": None,
        "last_inventory_at": _iso(run_now - 15 * 60),
        "inventory_summary": {
            "namespace_count": 2, "group_count": len(groups),
            "snapshot_count": sum(g["backup_count"] for g in groups.values()),
        },
        "schedule_summary": {"learned_group_count": len(groups), "active_slot_count": len(groups)},
        "backup_groups": groups,
        "rescale_history": [
            {"id": "rl-prod-01", "from_gb": 0, "to_gb": 1000, "automatic": False,
             "reason": "initial_provision", "timestamp": _iso(run_now - 365 * _SECONDS_PER_DAY)},
            {"id": "rl-prod-02", "from_gb": 1000, "to_gb": 2000, "automatic": True,
             "reason": "autoscale_up", "timestamp": _iso(run_now - 45 * _SECONDS_PER_DAY)},
        ],
        "storage_history": _build_storage_history(
            run_now,
            capacity_schedule=[(180, 1_000 * 1000**3), (45, 2_000 * 1000**3)],
            start_used_bytes=360 * 1000**3,
            target_used_bytes=int(2_000 * 1000**3 * 0.42),
            daily_growth_range=(5 * 1000**3, 12 * 1000**3),
            gc_interval_days=7,
            gc_phase_days=3,
            gc_reclaim_range=(28 * 1000**3, 52 * 1000**3),
            burst_events={52: 65 * 1000**3},
            calibration_days=45,
            seed=101,
        ),
    }


def _cloud_ds_state_offsite(run_now: int) -> dict:
    groups = {}
    for (ns, bt, bid, name, last_offset, backup_count) in (
        ("", "ct",   "500",        "archive-nginx", _SECONDS_PER_DAY, 20),
        ("", "host", "audit-logs", "audit logs",    4 * _SECONDS_PER_DAY + 3600, 18),
        ("", "vm",   "700",        "jenkins",       2 * 3600, 35),
    ):
        key = _make_group_key(ns, bt, bid)
        groups[key] = _group_record(key, ns, bt, bid, run_now - last_offset, backup_count, name)

    return {
        "name": CLOUD_DS2_NAME,
        "source_type": "remote_backups",
        "source_id": "cloud",
        "vanished_at": None,
        "last_inventory_at": _iso(run_now - 20 * 60),
        "inventory_summary": {
            "namespace_count": 1, "group_count": len(groups),
            "snapshot_count": sum(g["backup_count"] for g in groups.values()),
        },
        "schedule_summary": {"learned_group_count": 2, "active_slot_count": 2},
        "backup_groups": groups,
        "rescale_history": [
            {"id": "rl-offsite-01", "from_gb": 0, "to_gb": 500, "automatic": False,
             "reason": "initial_provision", "timestamp": _iso(run_now - 200 * _SECONDS_PER_DAY)},
            {"id": "rl-offsite-02", "from_gb": 500, "to_gb": 1000, "automatic": True,
             "reason": "autoscale_up", "timestamp": _iso(run_now - 20 * _SECONDS_PER_DAY)},
        ],
        "storage_history": _build_storage_history(
            run_now,
            capacity_schedule=[(180, 500 * 1000**3), (20, 1_000 * 1000**3)],
            start_used_bytes=140 * 1000**3,
            target_used_bytes=int(1_000 * 1000**3 * 0.832),
            daily_growth_range=(7 * 1000**3, 12 * 1000**3),
            gc_interval_days=5,
            gc_phase_days=2,
            gc_reclaim_range=(33 * 1000**3, 45 * 1000**3),
            burst_events={
                24: 45 * 1000**3,
                16: 95 * 1000**3,
                15: 60 * 1000**3,
                10: 80 * 1000**3,
                4: 55 * 1000**3,
            },
            calibration_days=19,
            seed=202,
        ),
    }


def _pbs_ds_state(run_now: int) -> dict:
    groups = {}
    for (ns, bt, bid, name, offset) in (
        ("",    "vm", "100", "nas-vm",         7200),
        ("",    "ct", "150", "home-assistant", 10800),
        ("lab", "ct", "160", "jellyfin",       14400),
    ):
        key = _make_group_key(ns, bt, bid)
        groups[key] = _group_record(key, ns, bt, bid, run_now - offset, 18, name)

    history = _build_storage_history(
        run_now,
        capacity_schedule=[(180, 8 * 1024**4)],
        start_used_bytes=1.6 * 1024**4,
        target_used_bytes=int(8 * 1024**4 * 0.37),
        daily_growth_range=(16 * 1024**3, 30 * 1024**3),
        gc_interval_days=7,
        gc_phase_days=4,
        gc_reclaim_range=(95 * 1024**3, 145 * 1024**3),
        burst_events={25: 120 * 1024**3},
        calibration_days=30,
        seed=303,
        source_label="backfill_rrd",
    )
    history["backfill_rrd_status"] = {
        "status": "ok",
        "timeframes_fetched": ["day", "month", "year", "decade"],
        "points_added": sum(len(v) for k, v in history.items() if k != "backfill_rrd_status"),
        "oldest_ts": run_now - 180 * _SECONDS_PER_DAY,
    }

    return {
        "name": PBS_STORE,
        "source_type": "pbs",
        "source_id": PBS_SOURCE_ID,
        "vanished_at": None,
        "last_inventory_at": _iso(run_now - 10 * 60),
        "inventory_summary": {
            "namespace_count": 2, "group_count": len(groups),
            "snapshot_count": sum(g["backup_count"] for g in groups.values()),
        },
        "schedule_summary": {"learned_group_count": 3, "active_slot_count": 3},
        "backup_groups": groups,
        "rescale_history": [],
        "storage_history": history,
    }


# ─── Group rules ────────────────────────────────────────────────────────

def _group_rules(run_now: int) -> dict:
    """Learned schedules + 1 user-locked override."""
    rules = {}

    learned = [
        (CLOUD_DS1_ID, "",     "ct",   "110", "web-frontend"),
        (CLOUD_DS1_ID, "",     "vm",   "201", "postgres-primary"),
        (CLOUD_DS1_ID, "prod", "vm",   "202", "postgres-replica"),
        (CLOUD_DS2_ID, "",     "vm",   "700", "jenkins"),
        (PBS_DATASTORE_ID, "",    "vm", "100", "nas-vm"),
        (PBS_DATASTORE_ID, "",    "ct", "150", "home-assistant"),
        (PBS_DATASTORE_ID, "lab", "ct", "160", "jellyfin"),
    ]
    for ds, ns, bt, bid, name in learned:
        key = _make_rule_key(ds, ns, bt, bid)
        rules[key] = {
            "datastore_id": ds,
            "namespace": ns,
            "backup_type": bt,
            "backup_id": bid,
            "display_name": name,
            "locked": False,
            "schedule_kind": "daily",
            "timezone": "local",
            "daily_slots": [{"minute_of_day": 180, "time": "03:00"}],
            "weekly_slots": [],
            "interval_minutes": None,
            "interval_anchor_minute": None,
            "updated_at": _iso(run_now - 7 * _SECONDS_PER_DAY),
            "updated_by": "learning",
        }

    # One user-locked rule — audit-logs expected daily at 02:30.
    locked_key = _make_rule_key(CLOUD_DS2_ID, "", "host", "audit-logs")
    rules[locked_key] = {
        "datastore_id": CLOUD_DS2_ID,
        "namespace": "",
        "backup_type": "host",
        "backup_id": "audit-logs",
        "display_name": "audit logs",
        "locked": True,
        "schedule_kind": "daily",
        "timezone": "local",
        "daily_slots": [{"minute_of_day": 150, "time": "02:30"}],
        "weekly_slots": [],
        "interval_minutes": None,
        "interval_anchor_minute": None,
        "updated_at": _iso(run_now - 2 * _SECONDS_PER_DAY),
        "updated_by": "user",
    }

    return {"version": _GROUP_RULES_VERSION, "groups": rules}


# ─── Notification log ───────────────────────────────────────────────────

def _notification_log(run_now: int) -> list[dict]:
    """Return 6–8 realistic entries ordered oldest → newest."""
    entries = [
        {
            "timestamp": _iso(run_now - 6 * 3600),
            "source": "alerting",
            "title": f"Storage High Usage: {CLOUD_DS2_NAME}",
            "message": "offsite-archive-02 is at 83.2 % (warn threshold 80 %).",
            "priority": 4,
            "datastore_name": CLOUD_DS2_NAME,
            "alert_key": f"storage_warn:{CLOUD_DS2_ID}",
        },
        {
            "timestamp": _iso(run_now - 5 * 3600),
            "source": "alerting",
            "title": f"Verification Error: {CLOUD_DS2_NAME}",
            "message": "Latest verification run reported 1 failed group (audit-logs).",
            "priority": 4,
            "datastore_name": CLOUD_DS2_NAME,
            "alert_key": f"verification_error:{CLOUD_DS2_ID}",
        },
        {
            "timestamp": _iso(run_now - 4 * 3600),
            "source": "alerting",
            "title": f"Missed Backup: {CLOUD_DS2_NAME}",
            "message": "host/audit-logs: expected daily at 02:30, last run 4d 1h ago.",
            "priority": 5,
            "datastore_name": CLOUD_DS2_NAME,
            "alert_key": f"missed_backup:{CLOUD_DS2_ID}:host/audit-logs",
        },
        {
            "timestamp": _iso(run_now - 3 * 3600),
            "source": "webui",
            "title": "Dry-run completed",
            "message": "Preview of missed-backup alerts executed via /api/alerting/test/dry-run.",
            "priority": 3,
            "datastore_name": None,
            "alert_key": None,
        },
        {
            "timestamp": _iso(run_now - 2 * 3600 - 15 * 60),
            "source": "alerting",
            "title": f"Replication Stale: {CLOUD_DS1_NAME}",
            "message": "No sync in the last 75 min (threshold 60 min).",
            "priority": 4,
            "datastore_name": CLOUD_DS1_NAME,
            "alert_key": f"replication_stale:{CLOUD_DS1_ID}",
        },
        {
            "timestamp": _iso(run_now - 90 * 60),
            "source": "alerting",
            "title": f"Replication Recovered: {CLOUD_DS1_NAME}",
            "message": "Last sync 10 min ago — within threshold.",
            "priority": 3,
            "datastore_name": CLOUD_DS1_NAME,
            "alert_key": f"replication_recovered:{CLOUD_DS1_ID}",
        },
        {
            "timestamp": _iso(run_now - 20 * 60),
            "source": "alerting",
            "title": f"GC Completed: {PBS_STORE}",
            "message": "Garbage collection OK — removed 1.2 GiB in 20 min.",
            "priority": 3,
            "datastore_name": PBS_STORE,
            "alert_key": f"gc_ok:{PBS_DATASTORE_ID}",
        },
    ]
    return entries[-_NOTIFICATION_LOG_CAP:]


# ─── Config.json ────────────────────────────────────────────────────────

def _config(mock_api_base: str, run_now: int) -> dict:
    """Config pointed at the mock, with external pushes disabled."""
    return {
        "api_base": mock_api_base,
        "ntfy_url": "",
        "ntfy_topic": "",
        "ntfy_token": "",
        "heartbeat_url": "",
        "heartbeat_fail_url": "",
        "ignored_groups": [
            {
                "datastore_id": CLOUD_DS2_ID,
                "namespace": "",
                "backup_type": "ct",
                "backup_id": "500",
                "display_name": "archive-nginx",
                "expires_at": None,
                "note": "Legacy group, decommissioned Q3.",
            },
        ],
        "thresholds": {
            "storage_warn_percent": 80,
            "storage_crit_percent": 90,
            "gc_max_age_hours": 36,
            "verification_max_age_days": 14,
            "replication_stale_multiplier": 2.0,
            "replication_stale_grace_minutes": 30,
        },
        "quiet_hours": {"enabled": False, "start": "22:00", "end": "07:00", "min_priority": 4},
        "notification_priorities": {"warning": 4, "critical": 5, "per_alert": {}},
        "schedule_learning": {
            "enabled": True, "timezone": "local", "history_window_days": 60,
            "min_occurrences": 2, "time_tolerance_minutes": 30, "due_grace_minutes": 30,
            "stale_after_days": 8, "snapshot_retention_count": 50,
            "observed_snapshot_history_max": 1000, "downgrade_when_offschedule": True,
        },
        "alert_cooldown_minutes": 60,
        "daemon_interval_seconds": 1800,
        "storage_history": {
            "raw_retention_days": 7, "hourly_retention_days": 30,
            "sixhour_retention_days": 90, "daily_retention_days": None,
            "min_sample_interval_seconds": 300, "rescale_history_max_entries": 1000,
        },
        "pbs_backfill": {
            "enabled": True,
            "timeframes": ["day", "month", "year", "decade"],
            "cf": "AVERAGE",
        },
        "status_feed": {
            "enabled": True,
            "url": f"{mock_api_base}/status/index.json",
            "cache_minutes": 10,
            "lookback_minutes": 120,
            "default_host": CLOUD_PUBLIC_HOST_PROD,
        },
        "host_overrides": [
            {"datastore_id": CLOUD_DS2_ID, "namespace": "", "host": CLOUD_PUBLIC_HOST_OFFSITE},
        ],
        "sources": [
            {
                "id": "cloud",
                "type": "remote_backups",
                "api_base": mock_api_base,
                "api_key_env": "API_KEY",
            },
            {
                "id": PBS_SOURCE_ID,
                "type": "pbs",
                "label": "Home PBS",
                "base_url": mock_api_base,
                "node": PBS_NODE,
                "token_env": "PBS_HOMELAB_TOKEN",
                "verify_tls": True,
                "datastores": [PBS_STORE],
            },
        ],
        "sync_links": [
            {
                "id": "homelab-to-prod",
                "name": "Homelab PBS → Cloud prod",
                "enabled": True,
                "source_datastore_id": PBS_DATASTORE_ID,
                "source_namespace": "",
                "target_datastore_id": CLOUD_DS1_ID,
                "target_namespace": "pbs-mirror",
                "exclude_namespaces": [],
                "max_depth": None,
                "sync_mode": "all",
                "transfer_last": None,
                "schedule": {
                    "kind": "daily",
                    "timezone": "UTC",
                    "daily_slots": [{"minute_of_day": 210, "time": "03:30"}],
                    "weekly_slots": [],
                    "interval_minutes": None,
                    "interval_anchor_minute": None,
                },
                "source_settle_minutes": 15,
                "push_grace_minutes": 90,
                "group_filter": {"backup_types": [], "backup_ids": []},
                "alert_on_missing_group": True,
                "remove_vanished": False,
                "pbs_sync_job_id": "homelab-to-cloud-prod",
                "created_at": _iso(run_now - 30 * _SECONDS_PER_DAY),
            },
        ],
    }


# ─── State.json ─────────────────────────────────────────────────────────

def _sync_links_state(run_now: int) -> dict:
    """Pre-computed runtime state for the seeded ``homelab-to-prod`` sync link.

    The daemon re-evaluates this on every tick, but the seed value makes the UI
    dashboard render a meaningful Push-Links overview before the first tick —
    one group ``synced``, one ``pending_push``.
    """
    group_vm = _make_group_key("pbs-mirror", "vm", "100")
    group_ct = _make_group_key("pbs-mirror", "ct", "150")
    next_push_at = _iso(run_now + 2 * 3600)
    return {
        "homelab-to-prod": {
            "status": "pending",
            "status_reason": None,
            "evaluated_at": _iso(run_now - 5 * 60),
            "baseline_at": _iso(run_now - 30 * _SECONDS_PER_DAY),
            "next_push_at": next_push_at,
            "cap_warnings": [],
            "pbs_task_status": {
                "running": False,
                "last_status": "OK",
                "endtime": _iso(run_now - 20 * 3600),
            },
            "groups": {
                group_vm: {
                    "target_group_key": group_vm,
                    "source_namespace": "",
                    "target_namespace": "pbs-mirror",
                    "backup_type": "vm",
                    "backup_id": "100",
                    "display_name": "nas-vm",
                    "status": "synced",
                    "source_last_backup_at": _iso(run_now - 7200),
                    "target_last_backup_at": _iso(run_now - 6900),
                    "next_push_at": None,
                    "due_at": None,
                    "pending_backup_times": [],
                    "missing_backup_times": [],
                },
                group_ct: {
                    "target_group_key": group_ct,
                    "source_namespace": "",
                    "target_namespace": "pbs-mirror",
                    "backup_type": "ct",
                    "backup_id": "150",
                    "display_name": "home-assistant",
                    "status": "pending_push",
                    "source_last_backup_at": _iso(run_now - 10800),
                    "target_last_backup_at": _iso(run_now - 10800 - _SECONDS_PER_DAY),
                    "next_push_at": next_push_at,
                    "due_at": _iso(run_now + 2 * 3600 + 90 * 60),
                    "pending_backup_times": [run_now - 10800],
                    "missing_backup_times": [],
                },
            },
        },
    }


def _state(run_now: int) -> dict:
    datastores = {
        CLOUD_DS1_ID: _cloud_ds_state_prod(run_now),
        CLOUD_DS2_ID: _cloud_ds_state_offsite(run_now),
        PBS_DATASTORE_ID: _pbs_ds_state(run_now),
    }
    # Alert keys are ``<datastore_name>:<title>`` (see Alert.key in
    # alerting/schedule.py). Using the raw type key here would silently fail
    # the lookup in ``build_visual_alerting`` and the UI would never render
    # an "Unacknowledge" button.
    storage_ack_key = f"{CLOUD_DS2_NAME}:Storage Warning"
    return {
        "version": _STATE_VERSION,
        "datastores": datastores,
        "last_alerts": {
            storage_ack_key: _iso(run_now - 6 * 3600),
            f"{CLOUD_DS2_NAME}:Missed Backup Window": _iso(run_now - 4 * 3600),
        },
        "alert_suppress_until": {},
        "acknowledged_alerts": {
            storage_ack_key: {
                "expires_at": _iso(run_now + 24 * 3600),
                "until_resolved": False,
                "acknowledged_at": _iso(run_now - 3 * 3600),
                "note": "Known — autoscaler scheduled next step up for tomorrow.",
                "title": f"Storage High Usage: {CLOUD_DS2_NAME}",
            },
        },
        "sync_links": _sync_links_state(run_now),
    }


# ─── CLI ────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-dir", required=True,
        help="Target directory (ALERTING_DATA_DIR) to populate.",
    )
    parser.add_argument(
        "--mock-api-base", default="http://127.0.0.1:18080",
        help="URL the alerting daemon should use for the mock API "
             "(default: http://127.0.0.1:18080).",
    )
    parser.add_argument(
        "--run-now", type=int, default=None,
        help="Override DEMO_RUN_NOW (epoch seconds, UTC).",
    )
    return parser.parse_args()


def _write_json(path: Path, body) -> None:
    path.write_text(json.dumps(body, indent=2))


def main() -> int:
    args = _parse_args()
    data_dir = Path(args.data_dir).expanduser().resolve()
    data_dir.mkdir(parents=True, exist_ok=True)

    run_now = resolve_run_now(default=args.run_now)
    # Keep the generator / mock-server pair in lockstep without needing the
    # caller to export DEMO_RUN_NOW separately.
    os.environ["DEMO_RUN_NOW"] = str(run_now)
    # Build the world once to verify the world is consistent with the seed.
    build_world(run_now)

    _write_json(data_dir / "config.json", _config(args.mock_api_base, run_now))
    _write_json(data_dir / "state.json", _state(run_now))
    _write_json(data_dir / "group_rules.json", _group_rules(run_now))
    _write_json(data_dir / "notification_log.json", _notification_log(run_now))

    print(
        f"demo_seed: wrote config.json, state.json, group_rules.json, "
        f"notification_log.json into {data_dir}  (DEMO_RUN_NOW={run_now})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
