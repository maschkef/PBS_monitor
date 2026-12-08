"""Phase 4 WebUI tests for push-sync-link evaluation across the dashboard routes.

Covers the scenarios enumerated in ``temp/push-sync-links-multi-phase-plan.md``:

- ``/api/datastores`` builds ``sync_info`` on every entry (``as_source_links``,
  ``as_target_links``, ``groups_by_key``) and routes push alerts onto the
  target datastore when ``remote_backups`` is listed **before** ``pbs``.
- ``/api/datastores/metrics`` (lightweight path, no inventory fetch) still
  evaluates sync-links against persisted state and surfaces push alerts on
  the target.
- ``/api/alerting/test/dry-run`` goes through Pass 1 + Pass 2 end-to-end and
  returns ``Push Sync Missed`` for the target datastore regardless of source
  order.
- Dashboard acknowledgement on a ``sync:...:missed:...`` key downgrades the
  push alert to warning (effective_priority=3) without suppressing it.
- The ``/api/alerting/sync-links/preview`` endpoint replays the engine
  against persisted state only (no HTTP fetch) and returns per-link
  summaries with groups + push alerts.
- ``/api/alerting/group-rule`` returns a ``hint`` when the saved rule covers
  a group managed by an enabled push-sync-link.

No real network calls are made; adapters are mocked via monkeypatch.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from alerting import monitor as alert_monitor
from alerting.normalization import make_rule_key, normalize_sync_link
from alerting.sources import PbsAdapter, RemoteBackupsAdapter

# ── Shared fixtures / helpers ───────────────────────────────────────────────

def _write_config(tmp_path: Path, data: dict) -> None:
    (tmp_path / "config.json").write_text(json.dumps(data))


def _write_state(tmp_path: Path, state: dict) -> None:
    (tmp_path / "state.json").write_text(json.dumps(state))


def _snap(backup_time: int) -> dict:
    return {
        "backup_time": int(backup_time),
        "size": 1024,
        "protected": False,
        "comment": None,
    }


def _group_state(namespace: str, bt: str, bid: str, snap_times: list[int]) -> dict:
    snaps = sorted((_snap(t) for t in snap_times), key=lambda s: -s["backup_time"])
    return {
        "namespace": namespace,
        "backup_type": bt,
        "backup_id": str(bid),
        "display_name": f"{bt}/{bid}",
        "first_observed_at": "2020-01-01T00:00:00+00:00",
        "last_observed_at": "2020-01-01T00:00:00+00:00",
        "missing_since": None,
        "last_backup_at": (
            datetime.fromtimestamp(max(snap_times), UTC).isoformat()
            if snap_times else None
        ),
        "current_snapshot_count": len(snap_times),
        "protected_snapshot_count": 0,
        "current_snapshots": snaps,
        "observed_snapshots": snaps,
    }


def _ds_state(name: str, source_type: str, source_id: str, groups: list[dict]) -> dict:
    ds = alert_monitor.default_datastore_state(name)
    ds["source_type"] = source_type
    ds["source_id"] = source_id
    ds["backup_groups"] = {
        json.dumps([g["namespace"], g["backup_type"], g["backup_id"]],
                   separators=(",", ":")): g
        for g in groups
    }
    return ds


def _pbs_detail() -> dict:
    return {
        "id": "pbs:home:store",
        "name": "home-store",
        "source_type": "pbs",
        "source_id": "home",
        "size_gb": 100,
        "metrics": {"used_bytes": 1, "available_bytes": 1,
                    "used_percent": 10.0, "backup_count": 1},
        "gc": {}, "verification": {}, "replication": {}, "prune": {},
        "autoscaling": {}, "immutable_backup": {},
    }


def _cloud_detail(include_mirror: bool = True) -> dict:
    return {
        "id": "cloud-ds",
        "name": "cloud-store",
        "source_type": "remote_backups",
        "source_id": "cloud",
        "size_gb": 100,
        "created_at": "2024-01-01T00:00:00Z",
        "metrics": {"used_bytes": 1, "available_bytes": 1,
                    "used_percent": 10.0,
                    "backup_count": 1 if include_mirror else 0},
        "gc": {}, "verification": {}, "replication": {}, "prune": {},
        "autoscaling": {}, "immutable_backup": {},
    }


def _sync_link_cfg(**overrides) -> dict:
    base = {
        "id": "home-to-cloud",
        "name": "home → cloud",
        "enabled": True,
        "source_datastore_id": "pbs:home:store",
        "target_datastore_id": "cloud-ds",
        "schedule": {
            "kind": "interval",
            "timezone": "UTC",
            "interval_minutes": 60,
            "interval_anchor_minute": 0,
        },
        "source_settle_minutes": 0,
        "push_grace_minutes": 30,
        "sync_mode": "all",
        "alert_on_missing_group": True,
        # Baseline well in the past so existing snapshots count.
        "created_at": "2020-01-01T00:00:00+00:00",
    }
    base.update(overrides)
    normalized = normalize_sync_link(base)
    assert normalized is not None, f"invalid test link fixture: {base}"
    return normalized


def _config_with_pbs_before_cloud(sync_links: list[dict]) -> dict:
    return {
        "sources": [
            {"id": "home", "type": "pbs",
             "base_url": "https://pbs.example.com:8007",
             "node": "localhost", "token_env": "PBS_TEST_TOKEN"},
            {"id": "cloud", "type": "remote_backups",
             "api_base": "https://api.example.com"},
        ],
        "sync_links": sync_links,
    }


def _config_with_cloud_before_pbs(sync_links: list[dict]) -> dict:
    return {
        "sources": [
            {"id": "cloud", "type": "remote_backups",
             "api_base": "https://api.example.com"},
            {"id": "home", "type": "pbs",
             "base_url": "https://pbs.example.com:8007",
             "node": "localhost", "token_env": "PBS_TEST_TOKEN"},
        ],
        "sync_links": sync_links,
    }


@pytest.fixture
def push_scenario(monkeypatch):
    """Patch both adapters for a PBS source with a snapshot + empty cloud target.

    Returns ``(snap_time, make_state)``. ``make_state`` produces a state-dict
    the test can tweak and write to ``state.json`` before hitting a route.
    """
    monkeypatch.setenv("API_KEY", "secret")
    monkeypatch.setenv("PBS_TEST_TOKEN", "tok")

    # Snapshot 10 hours ago → interval=60min grace=30min means long overdue.
    snap_time = int((datetime.now(UTC) - timedelta(hours=10)).timestamp())

    monkeypatch.setattr(
        PbsAdapter, "fetch_datastores", lambda self: [_pbs_detail()],
    )
    monkeypatch.setattr(
        RemoteBackupsAdapter, "fetch_datastores", lambda self: [_cloud_detail(False)],
    )
    monkeypatch.setattr(
        RemoteBackupsAdapter, "fetch_rescale_log", lambda self, ds_id: [],
    )
    monkeypatch.setattr(
        PbsAdapter, "fetch_backup_inventory",
        lambda self, ds_id, *, snapshot_cap: {
            "summary": {"namespace_count": 1, "group_count": 1,
                        "snapshot_count": 1},
            "groups": [{
                "group_key": json.dumps(["", "vm", "100"], separators=(",", ":")),
                "namespace": "", "backup_type": "vm", "backup_id": "100",
                "display_name": "vm/100", "comment": None,
                "last_backup_at": datetime.fromtimestamp(snap_time, UTC).isoformat(),
                "backup_count": 1, "protected_snapshot_count": 0,
                "current_snapshots": [_snap(snap_time)],
            }],
        },
    )
    monkeypatch.setattr(
        RemoteBackupsAdapter, "fetch_backup_inventory",
        lambda self, ds_id, *, snapshot_cap: {
            "summary": {"namespace_count": 0, "group_count": 0,
                        "snapshot_count": 0},
            "groups": [],
        },
    )

    def make_state(acked_key: str | None = None) -> dict:
        state = alert_monitor.default_state()
        state["datastores"]["pbs:home:store"] = _ds_state(
            "home-store", "pbs", "home",
            [_group_state("", "vm", "100", [snap_time])],
        )
        state["datastores"]["cloud-ds"] = _ds_state(
            "cloud-store", "remote_backups", "cloud",
            [_group_state("", "vm", "100", [])],
        )
        if acked_key:
            state["acknowledged_alerts"] = {
                acked_key: {
                    "until_resolved": True,
                    "acknowledged_at": datetime.now(UTC).isoformat(),
                    "expires_at": None,
                    "title": "Push Sync Missed",
                },
            }
        return state

    return snap_time, make_state


# ── /api/datastores ────────────────────────────────────────────────────────

class TestDatastoresSyncInfo:
    def test_sync_info_present_on_every_entry(self, client_no_auth, monkeypatch,
                                              tmp_path, push_scenario):
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        rv = client_no_auth.get("/api/datastores")
        assert rv.status_code == 200
        by_id = {d["id"]: d for d in rv.get_json()}
        assert set(by_id) == {"pbs:home:store", "cloud-ds"}
        for ds in by_id.values():
            info = ds.get("sync_info")
            assert info is not None
            assert "as_source_links" in info
            assert "as_target_links" in info
            assert "groups_by_key" in info

        # The PBS entry is the source side of the link.
        pbs_links = by_id["pbs:home:store"]["sync_info"]["as_source_links"]
        assert len(pbs_links) == 1
        assert pbs_links[0]["link_id"] == "home-to-cloud"
        assert pbs_links[0]["source_datastore_id"] == "pbs:home:store"
        assert pbs_links[0]["target_datastore_id"] == "cloud-ds"

        # The cloud entry is the target side; has link summary + per-group info.
        cloud = by_id["cloud-ds"]
        cloud_info = cloud["sync_info"]
        assert len(cloud_info["as_target_links"]) == 1
        assert cloud_info["as_target_links"][0]["link_id"] == "home-to-cloud"
        groups_by_key = cloud_info["groups_by_key"]
        assert len(groups_by_key) == 1
        [group_info] = groups_by_key.values()
        assert group_info["managed_by_link_id"] == "home-to-cloud"
        assert group_info["backup_type"] == "vm"
        assert group_info["backup_id"] == "100"

    def test_push_alert_routed_to_target_regardless_of_source_order(
        self, client_no_auth, monkeypatch, tmp_path, push_scenario,
    ):
        """Cloud (target) listed before PBS (source) still yields the same alert.

        The 2-pass flow builds ``managed_target_groups`` once all inventories
        are collected, so iteration order must not affect Pass 2 output.
        """
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_cloud_before_pbs([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        rv = client_no_auth.get("/api/datastores")
        assert rv.status_code == 200
        by_id = {d["id"]: d for d in rv.get_json()}

        cloud = by_id["cloud-ds"]
        push_alerts = [
            a for a in cloud["alerting"]["alerts"]
            if a.get("key", "").startswith("sync:home-to-cloud:missed:")
        ]
        assert len(push_alerts) == 1
        assert push_alerts[0]["priority"] == 4
        assert push_alerts[0]["effective_priority"] == 4
        # Target became critical because the push alert was merged in.
        assert cloud["health"] == "critical"
        # _finalize_pass2 reconciles issues to a single "N active alerts" line
        # — the push-sync alert count is reflected in that aggregate.
        assert any("active alerts" in i for i in cloud["issues"])

        # The cloud (target) side must NOT carry a missed-backup alert — the
        # managed-target-groups cascade suppression kept the schedule-based
        # alert silent in favour of the push-sync alert.
        cloud_missed = [
            a for a in cloud["alerting"]["alerts"]
            if "Missed Backup" in a.get("title", "")
        ]
        assert cloud_missed == []

    def test_acknowledgement_downgrades_push_alert_to_warning(
        self, client_no_auth, monkeypatch, tmp_path, push_scenario,
    ):
        """An ``until_resolved`` ack on ``sync:...:missed:...`` → effective=3."""
        _snap_time, make_state = push_scenario
        rule_key = make_rule_key("cloud-ds", "", "vm", "100")
        alert_key = f"sync:home-to-cloud:missed:{rule_key}"
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state(acked_key=alert_key))

        rv = client_no_auth.get("/api/datastores")
        assert rv.status_code == 200
        by_id = {d["id"]: d for d in rv.get_json()}
        cloud = by_id["cloud-ds"]
        push = [
            a for a in cloud["alerting"]["alerts"]
            if a.get("key") == alert_key
        ]
        assert len(push) == 1
        assert push[0]["priority"] == 4
        assert push[0]["effective_priority"] == 3  # downgraded for dashboard
        # Downgraded max_priority flips the health to warning, not critical.
        assert cloud["alerting"]["max_priority"] == 3


# ── /api/datastores/metrics ────────────────────────────────────────────────

class TestDatastoresMetricsSyncInfo:
    def test_metrics_surfaces_push_alert_from_persisted_state(
        self, client_no_auth, monkeypatch, tmp_path, push_scenario,
    ):
        """Lightweight metrics path has no inventory fetch; must still see the
        push-alert that the engine produces from persisted state."""
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        rv = client_no_auth.get("/api/datastores/metrics")
        assert rv.status_code == 200
        by_id = {d["id"]: d for d in rv.get_json()}
        cloud = by_id["cloud-ds"]
        push = [
            a for a in cloud["alerting"]["alerts"]
            if a.get("key", "").startswith("sync:home-to-cloud:missed:")
        ]
        assert len(push) == 1
        assert cloud["alerting"]["max_priority"] == 4
        # sync_info present on both entries.
        assert "sync_info" in by_id["cloud-ds"]
        assert "sync_info" in by_id["pbs:home:store"]


# ── /api/alerting/test/dry-run ─────────────────────────────────────────────

class TestDryRunSyncLinks:
    def test_dry_run_reports_push_sync_missed(self, client_logged_in, monkeypatch,
                                              tmp_path, push_scenario):
        client, csrf = client_logged_in
        _snap_time, make_state = push_scenario
        # Cloud-before-PBS exercises the deterministic 2-pass guarantee.
        _write_config(tmp_path, _config_with_cloud_before_pbs([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        rv = client.post(
            "/api/alerting/test/dry-run",
            headers={"X-CSRF-Token": csrf, "Content-Type": "application/json"},
        )
        assert rv.status_code == 200, rv.get_data(as_text=True)
        data = rv.get_json()
        # Flatten alerts across result rows.
        all_alerts = [a for r in data["results"] for a in r["alerts"]]
        push_alerts = [a for a in all_alerts if a["title"] == "Push Sync Missed"]
        assert len(push_alerts) == 1, data
        # And it would actually be sent (no quiet-hours / cooldown mocking).
        assert push_alerts[0]["would_send"] is True
        assert push_alerts[0]["priority"] == 4

        # The push alert is attached to the cloud (target) datastore entry,
        # not to the pbs (source) entry.
        cloud_row = next(
            (r for r in data["results"] if r["datastore"] == "cloud-store"),
            None,
        )
        assert cloud_row is not None
        assert any(a["title"] == "Push Sync Missed" for a in cloud_row["alerts"])


# ── /api/alerting/sync-links/preview ───────────────────────────────────────

class TestSyncLinksPreview:
    def test_preview_reports_links_and_alerts_from_state(
        self, client_no_auth, monkeypatch, tmp_path, push_scenario,
    ):
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        rv = client_no_auth.get("/api/alerting/sync-links/preview")
        assert rv.status_code == 200
        data = rv.get_json()
        assert data["mode"] == "cached"
        assert data["source_errors"] == {}
        assert len(data["links"]) == 1
        link = data["links"][0]
        assert link["link_id"] == "home-to-cloud"
        assert link["source_datastore_id"] == "pbs:home:store"
        assert link["target_datastore_id"] == "cloud-ds"
        assert link["status"] in ("behind", "pending", "ok")
        assert "effective_timezone" in link
        assert "source_last_inventory_at" in link
        assert "target_last_inventory_at" in link
        assert "evaluated_at" in link
        assert isinstance(link["groups"], list)
        assert len(link["groups"]) == 1
        assert link["groups"][0]["backup_type"] == "vm"

        assert len(data["alerts"]) == 1
        assert data["alerts"][0]["title"] == "Push Sync Missed"
        assert data["alerts"][0]["key"].startswith("sync:home-to-cloud:missed:")

    def test_preview_no_fetch_on_adapters(self, client_no_auth, monkeypatch,
                                         tmp_path, push_scenario):
        """Preview must not call any adapter fetch method."""
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        # Replace adapter fetches with bombs: if called, the test fails.
        def _boom(*a, **kw):
            raise AssertionError("preview must not fetch from adapters")

        monkeypatch.setattr(RemoteBackupsAdapter, "fetch_datastores", _boom)
        monkeypatch.setattr(PbsAdapter, "fetch_datastores", _boom)
        monkeypatch.setattr(RemoteBackupsAdapter, "fetch_backup_inventory", _boom)
        monkeypatch.setattr(PbsAdapter, "fetch_backup_inventory", _boom)

        rv = client_no_auth.get("/api/alerting/sync-links/preview")
        assert rv.status_code == 200

    def test_preview_live_polls_adapters_when_state_is_stale(
        self, client_no_auth, monkeypatch, tmp_path, push_scenario,
    ):
        """``?live=1`` fetches current inventories without mutating state.json."""
        snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        stale_state = make_state()
        _write_state(tmp_path, stale_state)
        state_before = (tmp_path / "state.json").read_text()

        # Live target now has the snapshot that was missing in stale state.json.
        monkeypatch.setattr(
            RemoteBackupsAdapter, "fetch_datastores",
            lambda self: [_cloud_detail(True)],
        )
        monkeypatch.setattr(
            RemoteBackupsAdapter, "fetch_backup_inventory",
            lambda self, ds_id, *, snapshot_cap: {
                "summary": {"namespace_count": 1, "group_count": 1,
                            "snapshot_count": 1},
                "groups": [{
                    "group_key": json.dumps(["", "vm", "100"], separators=(",", ":")),
                    "namespace": "", "backup_type": "vm", "backup_id": "100",
                    "display_name": "vm/100", "comment": None,
                    "last_backup_at": datetime.fromtimestamp(snap_time, UTC).isoformat(),
                    "backup_count": 1, "protected_snapshot_count": 0,
                    "current_snapshots": [_snap(snap_time)],
                }],
            },
        )

        rv = client_no_auth.get("/api/alerting/sync-links/preview?live=1")
        assert rv.status_code == 200
        data = rv.get_json()
        assert data["mode"] == "live"
        assert data["source_errors"] == {}
        assert data["alerts"] == []
        assert len(data["links"]) == 1
        link = data["links"][0]
        assert link["status"] == "ok"
        assert link["source_last_inventory_at"] is not None
        assert link["target_last_inventory_at"] is not None
        assert len(link["groups"]) == 1
        assert link["groups"][0]["status"] == "synced"
        # Read-only WebUI guarantee: persisted state.json is untouched.
        assert (tmp_path / "state.json").read_text() == state_before

    def test_preview_live_handles_adapter_failure_gracefully(
        self, client_no_auth, monkeypatch, tmp_path, push_scenario,
    ):
        """When a source fails during ``?live=1``, report source_errors + paused."""
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        def _fail_pbs(self):
            raise RuntimeError("PBS connection refused")

        monkeypatch.setattr(PbsAdapter, "fetch_datastores", _fail_pbs)

        rv = client_no_auth.get("/api/alerting/sync-links/preview?live=1")
        assert rv.status_code == 200
        data = rv.get_json()
        assert data["mode"] == "live"
        assert "home" in data["source_errors"]
        assert "connection refused" in data["source_errors"]["home"]
        assert len(data["links"]) == 1
        assert data["links"][0]["status"] == "paused_source_unavailable"


# ── /api/alerting/group-rule hint ──────────────────────────────────────────

class TestGroupRuleHint:
    def test_hint_emitted_for_managed_target_group(
        self, client_logged_in, monkeypatch, tmp_path, push_scenario,
    ):
        """Saving a rule on a cloud-side push-sync-link-managed group → hint."""
        client, csrf = client_logged_in
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        rv = client.post(
            "/api/alerting/group-rule",
            headers={"X-CSRF-Token": csrf, "Content-Type": "application/json"},
            json={
                "datastore_id": "cloud-ds",
                "namespace": "",
                "backup_type": "vm",
                "backup_id": "100",
                "schedule_kind": "daily",
                "daily_slots": [{"minute_of_day": 0}],
                "timezone": "UTC",
            },
        )
        assert rv.status_code == 200, rv.get_data(as_text=True)
        data = rv.get_json()
        assert data.get("ok") is True
        assert "hint" in data
        assert "push-sync-link" in data["hint"]

    def test_no_hint_for_unmanaged_group(
        self, client_logged_in, monkeypatch, tmp_path, push_scenario,
    ):
        """Saving a rule on a PBS-only group with no link → no hint."""
        client, csrf = client_logged_in
        _snap_time, make_state = push_scenario
        # No sync_links configured.
        _write_config(tmp_path, _config_with_pbs_before_cloud([]))
        _write_state(tmp_path, make_state())

        rv = client.post(
            "/api/alerting/group-rule",
            headers={"X-CSRF-Token": csrf, "Content-Type": "application/json"},
            json={
                "datastore_id": "pbs:home:store",
                "namespace": "",
                "backup_type": "vm",
                "backup_id": "100",
                "schedule_kind": "daily",
                "daily_slots": [{"minute_of_day": 0}],
                "timezone": "UTC",
            },
        )
        assert rv.status_code == 200
        data = rv.get_json()
        assert data.get("ok") is True
        assert "hint" not in data


# ── Phase 5: WebUI HTML + config wiring ────────────────────────────────────

class TestPushLinksWebUIShape:
    def test_dashboard_html_contains_push_links_tab(self, client_no_auth):
        """The settings modal must expose the Push Links tab + its placeholders."""
        rv = client_no_auth.get("/")
        assert rv.status_code == 200
        body = rv.get_data(as_text=True)
        # Tab panel + list anchors.
        assert 'id="tab-sync-links"' in body
        assert 'id="syncLinksList"' in body
        assert 'id="syncLinksEmpty"' in body
        assert 'id="syncLinksOverview"' in body
        assert 'id="addSyncLinkBtn"' in body
        assert 'id="syncLinksRefreshBtn"' in body
        # Per-alert priority selects for the three push-link alert kinds.
        assert 'id="cfg-prio-alert-push_sync_missed"' in body
        assert 'id="cfg-prio-alert-push_group_missing"' in body
        assert 'id="cfg-prio-alert-push_sync_failed"' in body


class TestPushLinksPerAlertRoundtrip:
    def test_push_per_alert_values_persist(
        self, client_logged_in, monkeypatch, tmp_path,
    ):
        """POST /api/alerting/config with push-link per_alert → GET returns them."""
        client, csrf = client_logged_in
        monkeypatch.setenv("API_KEY", "secret")
        rv = client.post(
            "/api/alerting/config",
            headers={"X-CSRF-Token": csrf, "Content-Type": "application/json"},
            json={
                "notification_priorities": {
                    "warning": 4,
                    "critical": 5,
                    "per_alert": {
                        "push_sync_missed": 5,
                        "push_group_missing": "ignore",
                        "push_sync_failed": 4,
                    },
                },
            },
        )
        assert rv.status_code == 200, rv.get_data(as_text=True)
        rv = client.get("/api/alerting/config")
        assert rv.status_code == 200
        cfg = rv.get_json()["config"]
        per_alert = cfg["notification_priorities"]["per_alert"]
        assert per_alert["push_sync_missed"] == 5
        assert per_alert["push_group_missing"] == "ignore"
        assert per_alert["push_sync_failed"] == 4


class TestSyncLinksPreviewShape:
    """Shape-lock: the UI depends on these top-level + per-link fields."""

    def test_preview_shape_lock(self, client_no_auth, monkeypatch, tmp_path,
                                push_scenario):
        _snap_time, make_state = push_scenario
        _write_config(tmp_path, _config_with_pbs_before_cloud([_sync_link_cfg()]))
        _write_state(tmp_path, make_state())

        rv = client_no_auth.get("/api/alerting/sync-links/preview")
        assert rv.status_code == 200
        data = rv.get_json()
        assert "links" in data and "alerts" in data
        assert isinstance(data["links"], list) and data["links"]
        link = data["links"][0]
        # Fields the overview + detail renderers consume.
        for key in (
            "link_id", "name", "status", "status_reason",
            "source_datastore_id", "target_datastore_id",
            "source_namespace", "target_namespace",
            "sync_mode", "enabled", "next_push_at",
            "cap_warnings", "groups",
        ):
            assert key in link, f"missing field: {key}"
        assert isinstance(link["cap_warnings"], list)
        assert isinstance(link["groups"], list)
        # Group entries must have the per-group fields the UI renders.
        group = link["groups"][0]
        for key in (
            "managed_by_link_id", "link_name", "status",
            "source_namespace", "target_namespace",
            "backup_type", "backup_id", "display_name",
            "source_last_backup_at", "target_last_backup_at",
            "next_push_at", "group_rule_key",
        ):
            assert key in group, f"missing group field: {key}"
