"""Deterministic fake-world generator shared by mock-server & seed-generator.

Everything is anchored on a single integer epoch ``run_now`` so that the
mock-server (what the live API currently returns) and the demo seed (what
the alerting daemon has persisted so far) stay coherent across a demo
run.  There is no external I/O and no project imports here — the module
is intentionally dependency-free so the mock-server image can ship with
only Python-stdlib.

Design notes
------------
- Cloud and PBS data share this module: every datastore record is listed
  under the ``cloud_datastores`` / ``pbs_stores`` top-level keys.
- Timestamps live in UTC epoch seconds; the generator never consults the
  host clock on its own, only the ``run_now`` argument it is given.
- Group IDs ("ct/110", "vm/201", …) and snapshot counts are picked to
  produce screenshot-friendly values without claiming to represent real
  customers.
"""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime

# ─── Identity constants ─────────────────────────────────────────────────

CLOUD_DS1_ID = "6613a1f2e4b0c8a1d2e3f401"
CLOUD_DS1_NAME = "prod-eu-pbs-01"
CLOUD_DS2_ID = "6613a1f2e4b0c8a1d2e3f402"
CLOUD_DS2_NAME = "offsite-archive-02"

PBS_SOURCE_ID = "homelab"
PBS_STORE = "homelab-pbs"
PBS_NODE = "localhost"
PBS_DATASTORE_ID = f"pbs:{PBS_SOURCE_ID}:{PBS_STORE}"

CLOUD_PUBLIC_HOST_PROD = "dus1-1.pbs-host.de"
CLOUD_PUBLIC_HOST_OFFSITE = "hil1-1.pbs-host.de"

# ─── Time anchoring ─────────────────────────────────────────────────────

def resolve_run_now(default: int | None = None) -> int:
    """Return the ``run_now`` epoch used by the demo world.

    Order of preference:
      1. ``DEMO_RUN_NOW`` env var (integer epoch, UTC).
      2. ``default`` argument if provided.
      3. host clock, rounded down to the full minute.
    """
    raw = os.environ.get("DEMO_RUN_NOW", "").strip()
    if raw:
        try:
            return int(raw)
        except ValueError:
            pass
    if default is not None:
        return int(default)
    now = int(time.time())
    return now - (now % 60)


def _iso(epoch: int) -> str:
    return datetime.fromtimestamp(int(epoch), UTC).isoformat()


# ─── Cloud datastores ───────────────────────────────────────────────────

def _cloud_ds_prod(run_now: int) -> dict:
    """Healthy, well-filled production datastore."""
    total_bytes = 2_000 * 1000**3        # 2 TB provisioned (base-1000)
    used_bytes = int(total_bytes * 0.42)
    avail_bytes = total_bytes - used_bytes
    return {
        "id": CLOUD_DS1_ID,
        "name": CLOUD_DS1_NAME,
        "size_gb": 2000,
        "metrics": {
            "used_bytes": used_bytes,
            "available_bytes": avail_bytes,
            "used_percent": round(used_bytes / total_bytes * 100, 1),
            "backup_count": 342,
        },
        "gc": {
            "last_run": _iso(run_now - 5 * 3600),
            "status": "ok",
            "next_scheduled": _iso(run_now + 19 * 3600),
        },
        "verification": {
            "last_run": _iso(run_now - 2 * 86400),
            "status": "ok",
            "next_scheduled": _iso(run_now + 5 * 86400),
        },
        "autoscaling": {
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 60,
            "upper_threshold_percent": 85,
        },
        "immutable_backup": {"enabled": True},
        "created_at": _iso(run_now - 365 * 86400),
    }


def _cloud_ds_offsite(run_now: int) -> dict:
    """Warning-tier datastore ~83 % full."""
    total_bytes = 1_000 * 1000**3        # 1 TB provisioned
    used_bytes = int(total_bytes * 0.832)
    avail_bytes = total_bytes - used_bytes
    return {
        "id": CLOUD_DS2_ID,
        "name": CLOUD_DS2_NAME,
        "size_gb": 1000,
        "metrics": {
            "used_bytes": used_bytes,
            "available_bytes": avail_bytes,
            "used_percent": round(used_bytes / total_bytes * 100, 1),
            "backup_count": 128,
        },
        "gc": {
            "last_run": _iso(run_now - 9 * 3600),
            "status": "ok",
            "next_scheduled": _iso(run_now + 15 * 3600),
        },
        "verification": {
            "last_run": _iso(run_now - 7 * 86400),
            "status": "error",
            "next_scheduled": _iso(run_now + 0 * 86400 + 4 * 3600),
        },
        "autoscaling": {
            "enabled": True,
            "scale_up_only": True,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 80,
        },
        "immutable_backup": {"enabled": False},
        "created_at": _iso(run_now - 200 * 86400),
    }


def _cloud_detail_extras(summary: dict, run_now: int) -> dict:
    """Return the extra fields the detail endpoint adds on top of the list item."""
    detail: dict = dict(summary)
    if summary["id"] == CLOUD_DS1_ID:
        detail["prune"] = {
            "schedule": "daily",
            "keep_last": 7,
            "keep_hourly": None,
            "keep_daily": 30,
            "keep_weekly": 12,
            "keep_monthly": 12,
            "keep_yearly": 2,
        }
        detail["immutable_backup"] = {"enabled": True, "disable_requested": False}
        detail["replication"] = {
            "enabled": True,
            "factor": 2,
            "interval_minutes": 60,
            "last_sync": _iso(run_now - 45 * 60),
            "next_sync": _iso(run_now + 15 * 60),
        }
    else:
        detail["prune"] = {
            "schedule": "daily",
            "keep_last": 3,
            "keep_hourly": None,
            "keep_daily": 14,
            "keep_weekly": 8,
            "keep_monthly": 6,
            "keep_yearly": 1,
        }
        detail["immutable_backup"] = {"enabled": False, "disable_requested": False}
        detail["replication"] = {
            "enabled": False,
            "factor": 1,
            "interval_minutes": 0,
            "last_sync": None,
            "next_sync": None,
        }
    return detail


# ─── Cloud backups ──────────────────────────────────────────────────────

def _cloud_backups_prod(run_now: int) -> dict:
    """Two namespaces (root + prod) with four groups + daily snapshots."""
    root_ns = ""
    prod_ns = "prod"
    groups = [
        {"backup_type": "ct", "backup_id": "110", "last_backup": run_now - 7200,
         "backup_count": 42, "comment": "web-frontend", "namespace": root_ns},
        {"backup_type": "vm", "backup_id": "201", "last_backup": run_now - 5400,
         "backup_count": 30, "comment": "postgres-primary", "namespace": root_ns},
        {"backup_type": "vm", "backup_id": "202", "last_backup": run_now - 6000,
         "backup_count": 30, "comment": "postgres-replica", "namespace": prod_ns},
        {"backup_type": "host", "backup_id": "mail-01", "last_backup": run_now - 3600,
         "backup_count": 30, "comment": "mail-01 full", "namespace": prod_ns},
    ]
    snapshots: list[dict] = []
    for g in groups:
        for i in range(min(10, g["backup_count"])):
            ts = g["last_backup"] - i * 86400
            verification = {
                "state": "ok" if i != 2 else ("failed" if g["backup_id"] == "202" else "ok"),
            }
            snapshots.append({
                "backup_type": g["backup_type"],
                "backup_id": g["backup_id"],
                "backup_time": ts,
                "size": 1_200_000_000 + (i * 11_000_000),
                "protected": i == 0 and g["backup_id"] == "mail-01",
                "comment": g["comment"] if i == 0 else None,
                "files": [
                    {"filename": "index.json.blob", "size": 4096, "csum": None},
                    {"filename": "root.pxar.didx", "size": 950_000_000 + i * 11_000_000, "csum": None},
                ],
                "verification": verification,
                "namespace": g["namespace"],
            })
    return {
        "namespaces": [
            {"ns": root_ns, "comment": None},
            {"ns": prod_ns, "comment": "Production snapshots"},
        ],
        "groups": groups,
        "snapshots": snapshots,
    }


def _cloud_backups_offsite(run_now: int) -> dict:
    """Single-namespace archive with one overdue group (triggers missed-backup alert)."""
    groups = [
        {"backup_type": "ct", "backup_id": "500", "last_backup": run_now - 86400,
         "backup_count": 20, "comment": "archive-nginx", "namespace": ""},
        # 'audit-logs' deliberately overdue (last run > 3 days ago)
        {"backup_type": "host", "backup_id": "audit-logs",
         "last_backup": run_now - 4 * 86400 - 3600,
         "backup_count": 18, "comment": "audit logs", "namespace": ""},
        {"backup_type": "vm", "backup_id": "700", "last_backup": run_now - 2 * 3600,
         "backup_count": 35, "comment": "jenkins", "namespace": ""},
    ]
    snapshots: list[dict] = []
    for g in groups:
        for i in range(min(8, g["backup_count"])):
            ts = g["last_backup"] - i * 86400
            v_state = "unverified" if i >= 6 else "ok"
            if g["backup_id"] == "audit-logs" and i == 0:
                v_state = "failed"
            snapshots.append({
                "backup_type": g["backup_type"],
                "backup_id": g["backup_id"],
                "backup_time": ts,
                "size": 540_000_000 + i * 8_000_000,
                "protected": False,
                "comment": g["comment"] if i == 0 else None,
                "files": [
                    {"filename": "index.json.blob", "size": 4096, "csum": None},
                    {"filename": "catalog.pcat1.didx", "size": 540_000_000 + i * 8_000_000, "csum": None},
                ],
                "verification": {"state": v_state},
                "namespace": "",
            })
    return {
        "namespaces": [
            {"ns": "", "comment": None},
        ],
        "groups": groups,
        "snapshots": snapshots,
    }


# ─── Cloud rescale log ──────────────────────────────────────────────────

def _cloud_rescale_prod(run_now: int) -> list[dict]:
    return [
        {
            "id": "rl-prod-01",
            "from_gb": 0,
            "to_gb": 1000,
            "automatic": False,
            "reason": "initial_provision",
            "timestamp": _iso(run_now - 365 * 86400),
        },
        {
            "id": "rl-prod-02",
            "from_gb": 1000,
            "to_gb": 2000,
            "automatic": True,
            "reason": "autoscale_up",
            "timestamp": _iso(run_now - 45 * 86400),
        },
    ]


def _cloud_rescale_offsite(run_now: int) -> list[dict]:
    return [
        {
            "id": "rl-offsite-01",
            "from_gb": 0,
            "to_gb": 500,
            "automatic": False,
            "reason": "initial_provision",
            "timestamp": _iso(run_now - 200 * 86400),
        },
        {
            "id": "rl-offsite-02",
            "from_gb": 500,
            "to_gb": 1000,
            "automatic": True,
            "reason": "autoscale_up",
            "timestamp": _iso(run_now - 20 * 86400),
        },
    ]


# ─── PBS datastore (homelab) ────────────────────────────────────────────

def _pbs_status(run_now: int) -> dict:
    total = 8 * 1024**4                # 8 TiB
    used = int(total * 0.37)
    avail = total - used - (200 * 1024**3)   # 200 GiB reservation
    return {"total": total, "used": used, "avail": avail}


def _pbs_backups(run_now: int) -> dict:
    """Two PBS namespaces + 3 groups with 10 snapshots each."""
    nss = [
        {"ns": "", "comment": None},
        {"ns": "lab", "comment": "lab workloads"},
    ]
    groups = [
        {"backup-type": "vm", "backup-id": "100", "last-backup": run_now - 7200,
         "backup-count": 24, "comment": "nas-vm", "namespace": ""},
        {"backup-type": "ct", "backup-id": "150", "last-backup": run_now - 10800,
         "backup-count": 20, "comment": "home-assistant", "namespace": ""},
        {"backup-type": "ct", "backup-id": "160", "last-backup": run_now - 14400,
         "backup-count": 18, "comment": "jellyfin", "namespace": "lab"},
    ]
    snapshots: list[dict] = []
    for g in groups:
        for i in range(10):
            ts = g["last-backup"] - i * 86400
            snapshots.append({
                "backup-type": g["backup-type"],
                "backup-id": g["backup-id"],
                "backup-time": ts,
                "size": 2_200_000_000 + i * 9_000_000,
                "protected": False,
                "comment": g["comment"] if i == 0 else None,
                "files": [
                    {"filename": "index.json.blob", "size": 4096},
                    {"filename": "root.pxar.didx", "size": 2_200_000_000 + i * 9_000_000},
                ],
                "verification": {"state": "ok"},
                "namespace": g["namespace"],
            })
    return {"namespaces": nss, "groups": groups, "snapshots": snapshots}


def _pbs_tasks_gc(run_now: int) -> list[dict]:
    """Return 3 completed GC tasks newest-first."""
    tasks = []
    for i in range(3):
        start = run_now - (i + 1) * 86400 - 3600
        tasks.append({
            "upid": f"UPID:{PBS_NODE}:00001234:GC-{i}:",
            "node": PBS_NODE,
            "type": "garbage_collection",
            "starttime": start,
            "endtime": start + 1200,
            "status": "OK",
            "worker_type": "garbage-collection",
            "worker_id": PBS_STORE,
        })
    return tasks


def _pbs_tasks_verify(run_now: int) -> list[dict]:
    tasks = []
    for i in range(2):
        start = run_now - (i * 7 + 2) * 86400
        tasks.append({
            "upid": f"UPID:{PBS_NODE}:00005678:VERIFY-{i}:",
            "node": PBS_NODE,
            "type": "verificationjob",
            "starttime": start,
            "endtime": start + 1800,
            "status": "OK",
            "worker_type": "verify",
            "worker_id": PBS_STORE,
        })
    return tasks


def _pbs_rrd_points(run_now: int, step: int, total_rows: int, dense: int) -> list[dict]:
    """Build a synthetic PBS RRD row list for one timeframe.

    Sparse-row-prefix shape taken from the production fixtures in
    tests/e2e/pbs/rrd/ so the backfill logic walks identical code paths.
    """
    total = float(8 * 1024**4)
    reservation = float(200 * 1024**3)
    rows: list[dict] = []
    sparse = total_rows - dense
    for i in range(total_rows):
        ts = run_now - (total_rows - 1 - i) * step
        if i < sparse:
            rows.append({"time": ts})
        else:
            dense_idx = i - sparse
            frac = 0.30 + 0.40 * dense_idx / max(1, dense - 1)
            used = round(total * frac)
            avail = total - reservation - used
            rows.append({"available": avail, "time": ts, "total": total, "used": used})
    return rows


def _pbs_rrd(run_now: int) -> dict:
    """RRD per timeframe — mirrors the tests/e2e/pbs/rrd/ fixture layout."""
    return {
        "hour":   _pbs_rrd_points(run_now,     60,   61,    61),
        "day":    _pbs_rrd_points(run_now,     60,   1440,  1439),
        "week":   _pbs_rrd_points(run_now,   1800,   337,   337),
        "month":  _pbs_rrd_points(run_now,   1800,   1440,  1439),
        "year":   _pbs_rrd_points(run_now,  21600,   1440,  112),
        "decade": _pbs_rrd_points(run_now, 604800,   523,   5),
    }


def _pbs_config_datastore() -> dict:
    return {
        "name": PBS_STORE,
        "path": f"/mnt/datastore/{PBS_STORE}",
        "gc-schedule": "daily",
        "prune-schedule": "daily",
        "verify-new": True,
    }


def _pbs_config_prune() -> list[dict]:
    return [
        {
            "id": "homelab-default",
            "store": PBS_STORE,
            "ns": "",
            "schedule": "daily 02:00",
            "keep-last": 3,
            "keep-daily": 14,
            "keep-weekly": 8,
            "keep-monthly": 6,
            "keep-yearly": 1,
        },
    ]


def _pbs_config_verify() -> list[dict]:
    return [
        {
            "id": "homelab-weekly",
            "store": PBS_STORE,
            "schedule": "sat 03:00",
            "outdated-after": 7,
        },
    ]


def _pbs_version() -> dict:
    return {"version": "4.2.3", "release": "1", "repoid": "0123abcd"}


# ─── Status feed ────────────────────────────────────────────────────────

def _status_feed_document(run_now: int) -> dict:
    """JSON:API-style status page document with 1 active + 2 resolved reports."""
    return {
        "data": {
            "id": "1",
            "type": "status_page",
            "attributes": {
                "aggregate_state": "degraded",
                "updated_at": _iso(run_now),
            },
        },
        "included": [
            {
                "id": "100",
                "type": "status_page_resource",
                "attributes": {
                    "public_name": CLOUD_PUBLIC_HOST_PROD,
                    "aggregate_state": "operational",
                },
            },
            {
                "id": "101",
                "type": "status_page_resource",
                "attributes": {
                    "public_name": CLOUD_PUBLIC_HOST_OFFSITE,
                    "aggregate_state": "degraded",
                },
            },
            {
                "id": "500",
                "type": "status_report",
                "attributes": {
                    "title": f"Slow verification on {CLOUD_PUBLIC_HOST_OFFSITE}",
                    "report_type": "automatic",
                    "aggregate_state": "degraded",
                    "starts_at": _iso(run_now - 90 * 60),
                    "ends_at": None,
                    "affected_resources": [
                        {"status_page_resource_id": 101},
                    ],
                },
            },
            {
                "id": "501",
                "type": "status_report",
                "attributes": {
                    "title": f"Scheduled maintenance on {CLOUD_PUBLIC_HOST_PROD}",
                    "report_type": "maintenance",
                    "aggregate_state": "resolved",
                    "starts_at": _iso(run_now - 3 * 86400),
                    "ends_at": _iso(run_now - 3 * 86400 + 2 * 3600),
                    "affected_resources": [
                        {"status_page_resource_id": 100},
                    ],
                },
            },
            {
                "id": "502",
                "type": "status_report",
                "attributes": {
                    "title": "Edge routing hiccup (eu-central)",
                    "report_type": "automatic",
                    "aggregate_state": "resolved",
                    "starts_at": _iso(run_now - 7 * 86400),
                    "ends_at": _iso(run_now - 7 * 86400 + 25 * 60),
                    "affected_resources": [],
                },
            },
        ],
    }


# ─── Public endpoints (aggregate stats) ─────────────────────────────────

def _public_stats() -> dict:
    return {
        "total_storage": {"totalStorage": 245000, "hosts": 12},
        "backups_30d": {"count": 48230},
        "traffic_30d": {"total": 1342.57, "edge": 1234.0},
    }


# ─── Public aggregate entry point ──────────────────────────────────────

def build_world(run_now: int) -> dict:
    """Return the full demo-world dict anchored on ``run_now``."""
    cloud_list = [_cloud_ds_prod(run_now), _cloud_ds_offsite(run_now)]
    cloud_detail = {ds["id"]: _cloud_detail_extras(ds, run_now) for ds in cloud_list}
    return {
        "run_now": run_now,
        "cloud": {
            "list": cloud_list,
            "detail": cloud_detail,
            "backups": {
                CLOUD_DS1_ID: _cloud_backups_prod(run_now),
                CLOUD_DS2_ID: _cloud_backups_offsite(run_now),
            },
            "rescale": {
                CLOUD_DS1_ID: _cloud_rescale_prod(run_now),
                CLOUD_DS2_ID: _cloud_rescale_offsite(run_now),
            },
            "public": _public_stats(),
        },
        "pbs": {
            "node": PBS_NODE,
            "source_id": PBS_SOURCE_ID,
            "store": PBS_STORE,
            "version": _pbs_version(),
            "status": _pbs_status(run_now),
            "backups": _pbs_backups(run_now),
            "tasks": {
                "garbage_collection": _pbs_tasks_gc(run_now),
                "verificationjob": _pbs_tasks_verify(run_now),
            },
            "rrd": _pbs_rrd(run_now),
            "config_datastore": _pbs_config_datastore(),
            "config_prune": _pbs_config_prune(),
            "config_verify": _pbs_config_verify(),
        },
        "status_feed": _status_feed_document(run_now),
    }


__all__ = [
    "CLOUD_DS1_ID",
    "CLOUD_DS1_NAME",
    "CLOUD_DS2_ID",
    "CLOUD_DS2_NAME",
    "CLOUD_PUBLIC_HOST_OFFSITE",
    "CLOUD_PUBLIC_HOST_PROD",
    "PBS_DATASTORE_ID",
    "PBS_NODE",
    "PBS_SOURCE_ID",
    "PBS_STORE",
    "build_world",
    "resolve_run_now",
]
