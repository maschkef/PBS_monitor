"""Phase 6 tests for PBS /config/sync + /tasks?typefilter=syncjob integration.

Covers:
- ``PbsAdapter.fetch_sync_jobs`` normalisation & graceful 401/403/404 degradation.
- ``PbsAdapter.fetch_sync_job_tasks`` running + last-finished parsing.
- End-to-end integration in ``evaluate_sync_links``: a ``running=true`` task
  suppresses ``Push Sync Missed`` up to the documented safety cap and surfaces
  the per-link ``pbs_task_status``.
- ``Push Sync Failed`` emission with the immutable-target hint when the last
  finished task failed.
- The ``GET /api/alerting/sources/<source_id>/pbs-sync-jobs`` WebUI wizard
  endpoint.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import requests

from alerting.sources.pbs import PbsAdapter
from alerting.sync_links import evaluate_sync_links

TEST_PASSWORD = "Test_P@ssword_42!"


# ── Helpers ────────────────────────────────────────────────────────────────

def _http_error(status: int) -> requests.HTTPError:
    resp = requests.Response()
    resp.status_code = status
    return requests.HTTPError(f"{status} test", response=resp)


def _make_pbs_adapter(**overrides) -> PbsAdapter:
    base = {
        "source_id": "home",
        "base_url": "https://pbs.home",
        "node": "pbs",
        "token_env": "PBS_TOKEN",
    }
    base.update(overrides)
    return PbsAdapter(**base)


class _ApiGetStub:
    """Record (path, params) and return a canned response per path."""

    def __init__(self, responses):
        self.responses = responses
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, path, params=None):
        self.calls.append((path, dict(params or {})))
        if path not in self.responses:
            raise AssertionError(f"Unexpected PBS API call: {path} {params}")
        value = self.responses[path]
        if isinstance(value, Exception):
            raise value
        if callable(value):
            return value(params)
        return value


# ── fetch_sync_jobs ────────────────────────────────────────────────────────

class TestFetchSyncJobs:
    def test_normalises_push_jobs_only(self, monkeypatch):
        adapter = _make_pbs_adapter()
        stub = _ApiGetStub({
            "/api2/json/config/sync": [
                {
                    "id": "s-home-cloud",
                    "store": "backup",
                    "ns": "prod",
                    "remote": "cloud",
                    "remote-store": "cloud-ds",
                    "remote-ns": "mirror",
                    "schedule": "*-*-* 04:00",
                    "sync-direction": "push",
                    "max-depth": 2,
                    "transfer-last": 1,
                    "group-filter": "type:vm,group:vm/100",
                    "remove-vanished": True,
                    "disable": False,
                    "comment": "nightly push",
                },
                {
                    # Non-push entry must be skipped.
                    "id": "s-cloud-home",
                    "store": "backup",
                    "sync-direction": "pull",
                    "schedule": "daily",
                },
            ],
        })
        monkeypatch.setattr(adapter, "_api_get", stub)

        jobs = adapter.fetch_sync_jobs()

        assert len(jobs) == 1
        job = jobs[0]
        assert job["id"] == "s-home-cloud"
        assert job["store"] == "backup"
        assert job["ns"] == "prod"
        assert job["remote"] == "cloud"
        assert job["remote_store"] == "cloud-ds"
        assert job["remote_ns"] == "mirror"
        assert job["schedule"] == "*-*-* 04:00"
        assert job["max_depth"] == 2
        assert job["transfer_last"] == 1
        assert job["group_filter"] == ["type:vm", "group:vm/100"]
        assert job["remove_vanished"] is True
        assert job["enabled"] is True
        assert job["sync_direction"] == "push"

    def test_filter_by_store(self, monkeypatch):
        adapter = _make_pbs_adapter()
        stub = _ApiGetStub({
            "/api2/json/config/sync": [
                {"id": "a", "store": "ssd", "sync-direction": "push"},
                {"id": "b", "store": "hdd", "sync-direction": "push"},
            ],
        })
        monkeypatch.setattr(adapter, "_api_get", stub)
        jobs = adapter.fetch_sync_jobs(store="ssd")
        assert [j["id"] for j in jobs] == ["a"]

    @pytest.mark.parametrize("code", [401, 403, 404])
    def test_degrades_gracefully_on_auth_or_missing(self, monkeypatch, code):
        adapter = _make_pbs_adapter()
        stub = _ApiGetStub({"/api2/json/config/sync": _http_error(code)})
        monkeypatch.setattr(adapter, "_api_get", stub)

        assert adapter.fetch_sync_jobs() == []

    def test_other_http_error_propagates(self, monkeypatch):
        adapter = _make_pbs_adapter()
        stub = _ApiGetStub({"/api2/json/config/sync": _http_error(500)})
        monkeypatch.setattr(adapter, "_api_get", stub)
        with pytest.raises(requests.HTTPError):
            adapter.fetch_sync_jobs()

    def test_disabled_flag_preserved(self, monkeypatch):
        adapter = _make_pbs_adapter()
        stub = _ApiGetStub({
            "/api2/json/config/sync": [
                {
                    "id": "paused", "store": "ssd",
                    "sync-direction": "push",
                    "disable": True,
                },
            ],
        })
        monkeypatch.setattr(adapter, "_api_get", stub)
        jobs = adapter.fetch_sync_jobs()
        assert jobs[0]["enabled"] is False


# ── fetch_sync_job_tasks ───────────────────────────────────────────────────

class TestFetchSyncJobTasks:
    def test_running_task_reports_active_starttime_and_upid(self, monkeypatch):
        adapter = _make_pbs_adapter()
        start_ts = int(datetime(2026, 12, 7, 2, 0, tzinfo=UTC).timestamp())
        stub = _ApiGetStub({
            "/api2/json/nodes/pbs/tasks": lambda p: (
                [{
                    "upid": "UPID:pbs:running",
                    "starttime": start_ts,
                    "worker_id": "store:backup:s-home-cloud",
                }] if p.get("running") == "true" else []
            ),
        })
        monkeypatch.setattr(adapter, "_api_get", stub)

        info = adapter.fetch_sync_job_tasks("backup", "s-home-cloud")
        assert info["running"] is True
        assert info["active_starttime"] is not None
        assert info["upid"] == "UPID:pbs:running"
        assert info["last_status"] is None
        assert info["last_endtime"] is None

    def test_last_finished_task_status_parsed(self, monkeypatch):
        adapter = _make_pbs_adapter()
        end_ts = int(datetime(2026, 12, 7, 2, 10, tzinfo=UTC).timestamp())
        stub = _ApiGetStub({
            "/api2/json/nodes/pbs/tasks": lambda p: (
                [] if p.get("running") == "true" else [{
                    "upid": "UPID:pbs:done",
                    "starttime": end_ts - 600,
                    "endtime": end_ts,
                    "status": "job errors — see task log",
                    "worker_id": "store:backup:s-home-cloud",
                }]
            ),
        })
        monkeypatch.setattr(adapter, "_api_get", stub)

        info = adapter.fetch_sync_job_tasks("backup", "s-home-cloud")
        assert info["running"] is False
        assert info["last_status"] == "job errors — see task log"
        assert info["last_endtime"] is not None
        assert info["upid"] == "UPID:pbs:done"

    def test_filter_by_job_id_skips_other_workers(self, monkeypatch):
        adapter = _make_pbs_adapter()
        end_ts = int(datetime(2026, 12, 7, 2, 10, tzinfo=UTC).timestamp())
        stub = _ApiGetStub({
            "/api2/json/nodes/pbs/tasks": lambda p: (
                [] if p.get("running") == "true" else [
                    {
                        "upid": "UPID:other",
                        "endtime": end_ts, "status": "OK",
                        "worker_id": "store:backup:some-other-job",
                    },
                ]
            ),
        })
        monkeypatch.setattr(adapter, "_api_get", stub)

        info = adapter.fetch_sync_job_tasks("backup", "s-home-cloud")
        assert info["last_status"] is None

    @pytest.mark.parametrize("code", [401, 403, 404])
    def test_degrades_on_permission_errors(self, monkeypatch, code):
        adapter = _make_pbs_adapter()
        stub = _ApiGetStub({
            "/api2/json/nodes/pbs/tasks": _http_error(code),
        })
        monkeypatch.setattr(adapter, "_api_get", stub)

        info = adapter.fetch_sync_job_tasks("backup")
        assert info == {
            "running": False,
            "active_starttime": None,
            "last_status": None,
            "last_endtime": None,
            "upid": None,
        }


# ── Integration with evaluate_sync_links ───────────────────────────────────

def _snap(backup_time):
    return {"backup_time": int(backup_time), "size": 1024, "protected": False}


def _state_with_source_target(*, source_snap_times, target_snap_times):
    """Build a minimal ``state`` with one PBS source and one cloud target."""
    now = int(datetime(2026, 12, 7, 6, 0, tzinfo=UTC).timestamp())
    group_key = json.dumps(["", "vm", "100"], separators=(",", ":"))
    source_group = {
        "group_key": group_key,
        "namespace": "",
        "backup_type": "vm",
        "backup_id": "100",
        "display_name": "vm/100",
        "last_backup_at": datetime.fromtimestamp(
            max(source_snap_times), UTC,
        ).isoformat() if source_snap_times else None,
        "current_snapshot_count": len(source_snap_times),
        "current_snapshots": [_snap(t) for t in source_snap_times],
        "observed_snapshots": [_snap(t) for t in source_snap_times],
    }
    target_group = {
        "group_key": group_key,
        "namespace": "",
        "backup_type": "vm",
        "backup_id": "100",
        "display_name": "vm/100",
        "last_backup_at": (
            datetime.fromtimestamp(max(target_snap_times), UTC).isoformat()
            if target_snap_times else None
        ),
        "current_snapshot_count": len(target_snap_times),
        "current_snapshots": [_snap(t) for t in target_snap_times],
        "observed_snapshots": [_snap(t) for t in target_snap_times],
    }
    return {
        "datastores": {
            "pbs:home:backup": {
                "name": "backup",
                "source_type": "pbs",
                "source_id": "home",
                "vanished_at": None,
                "backup_groups": {group_key: source_group},
            },
            "cloud-ds": {
                "name": "Cloud",
                "source_type": "remote_backups",
                "source_id": "cloud",
                "vanished_at": None,
                "backup_groups": {group_key: target_group},
            },
        },
    }, now


def _make_link(*, pbs_sync_job_id=None, settle=20, grace=90, baseline_at=None):
    link = {
        "id": "home-to-cloud",
        "name": "Home → Cloud",
        "enabled": True,
        "source_datastore_id": "pbs:home:backup",
        "source_namespace": "",
        "target_datastore_id": "cloud-ds",
        "target_namespace": "",
        "exclude_namespaces": [],
        "max_depth": None,
        "sync_mode": "all",
        "transfer_last": None,
        "schedule": {
            "kind": "daily",
            "timezone": "UTC",
            "daily_slots": [{"minute_of_day": 240}],  # 04:00 UTC
            "weekly_slots": [],
        },
        "source_settle_minutes": settle,
        "push_grace_minutes": grace,
        "group_filter": {"include": [], "exclude": []},
        "alert_on_missing_group": True,
        "remove_vanished": False,
        "pbs_sync_job_id": pbs_sync_job_id,
        "created_at": "2026-12-01T00:00:00+00:00",
    }
    if baseline_at is not None:
        link["created_at"] = baseline_at
    return link


class TestSyncLinksRuntimeIntegration:
    def test_running_task_suppresses_missed_alert_within_cap(self):
        """A running PBS sync task defers ``Push Sync Missed`` within the cap."""
        snap_time = int(datetime(2026, 12, 7, 2, 0, tzinfo=UTC).timestamp())
        state, _ = _state_with_source_target(
            source_snap_times=[snap_time], target_snap_times=[],
        )
        link = _make_link(pbs_sync_job_id="s-home-cloud")
        # now = 06:00 UTC: snapshot at 02:00, push_window 04:00, grace 90m =
        # due at 05:30. Without runtime we'd alert. With a running task that
        # started 15 min ago, the cap pushes due to start+max(grace*3, grace+180)
        # = start + 270 min, well past now.
        now_utc = datetime(2026, 12, 7, 6, 0, tzinfo=UTC)
        start_iso = (now_utc - timedelta(minutes=15)).isoformat()
        runtime = {
            "s-home-cloud": {
                "running": True,
                "active_starttime": start_iso,
                "starttime": start_iso,
                "last_status": None,
                "last_endtime": None,
                "upid": "UPID:pbs:running",
            },
        }

        alerts, states = evaluate_sync_links(
            [link], state, config={}, fetched_datastore_ids={
                "pbs:home:backup", "cloud-ds",
            }, now_utc=now_utc, pbs_sync_runtime=runtime,
        )
        titles = [a.title for a in alerts]
        assert "Push Sync Missed" not in titles
        link_state = states["home-to-cloud"]
        assert link_state["pbs_task_status"] == runtime["s-home-cloud"]

    def test_missed_alert_fires_when_runtime_absent(self):
        """Without runtime info the default push_grace applies unchanged."""
        snap_time = int(datetime(2026, 12, 7, 2, 0, tzinfo=UTC).timestamp())
        state, _ = _state_with_source_target(
            source_snap_times=[snap_time], target_snap_times=[],
        )
        link = _make_link()
        now_utc = datetime(2026, 12, 7, 6, 0, tzinfo=UTC)

        alerts, _ = evaluate_sync_links(
            [link], state, config={}, fetched_datastore_ids={
                "pbs:home:backup", "cloud-ds",
            }, now_utc=now_utc,
        )
        titles = [a.title for a in alerts]
        assert "Push Sync Missed" in titles

    def test_push_sync_failed_emits_immutable_hint(self):
        """A failed last-task emits ``Push Sync Failed`` with immutable context."""
        snap_time = int(datetime(2026, 12, 7, 2, 0, tzinfo=UTC).timestamp())
        state, _ = _state_with_source_target(
            source_snap_times=[snap_time], target_snap_times=[snap_time],
        )
        # Tag the cloud target as immutable.
        state["datastores"]["cloud-ds"]["immutable_backup"] = {"enabled": True}
        link = _make_link(pbs_sync_job_id="s-home-cloud")
        now_utc = datetime(2026, 12, 7, 6, 0, tzinfo=UTC)
        runtime = {
            "s-home-cloud": {
                "running": False,
                "active_starttime": None,
                "starttime": None,
                "last_status": "backup aborted",
                "last_endtime": (now_utc - timedelta(minutes=5)).isoformat(),
                "upid": "UPID:pbs:failed",
            },
        }

        alerts, states = evaluate_sync_links(
            [link], state, config={}, fetched_datastore_ids={
                "pbs:home:backup", "cloud-ds",
            }, now_utc=now_utc, pbs_sync_runtime=runtime,
        )
        failed = [a for a in alerts if a.title == "Push Sync Failed"]
        assert len(failed) == 1
        assert "immutable" in failed[0].message.lower()
        assert failed[0].key == "sync:home-to-cloud:task_failed"
        assert failed[0].priority == 4
        assert states["home-to-cloud"]["status"] == "behind"

    def test_push_sync_failed_skipped_when_last_status_ok(self):
        snap_time = int(datetime(2026, 12, 7, 2, 0, tzinfo=UTC).timestamp())
        state, _ = _state_with_source_target(
            source_snap_times=[snap_time], target_snap_times=[snap_time],
        )
        link = _make_link(pbs_sync_job_id="s-home-cloud")
        now_utc = datetime(2026, 12, 7, 6, 0, tzinfo=UTC)
        runtime = {
            "s-home-cloud": {
                "running": False,
                "active_starttime": None, "starttime": None,
                "last_status": "OK",
                "last_endtime": (now_utc - timedelta(minutes=5)).isoformat(),
                "upid": "UPID:pbs:ok",
            },
        }

        alerts, _ = evaluate_sync_links(
            [link], state, config={}, fetched_datastore_ids={
                "pbs:home:backup", "cloud-ds",
            }, now_utc=now_utc, pbs_sync_runtime=runtime,
        )
        assert all(a.title != "Push Sync Failed" for a in alerts)


# ── WebUI endpoint ─────────────────────────────────────────────────────────

@pytest.fixture
def pbs_source_app(monkeypatch, client_no_auth, tmp_path):
    """Pre-populate config.json with a PBS source for /pbs-sync-jobs tests."""
    from webui import app as webapp

    config_path = Path(webapp.ALERTING_CONFIG_PATH)
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps({
        "api_base": "https://api.remote-backups.com",
        "sources": [
            {"id": "default", "type": "remote_backups",
             "api_base": "https://api.remote-backups.com",
             "api_key_env": "API_KEY"},
            {"id": "home", "type": "pbs",
             "base_url": "https://pbs.home", "node": "pbs",
             "token_env": "PBS_HOME_TOKEN",
             "verify_tls": True, "datastores": []},
        ],
    }))

    recorded: dict = {"calls": []}

    class FakePbsAdapter:
        source_id = "home"

        def fetch_sync_jobs(self, store=None):
            recorded["calls"].append(("fetch_sync_jobs", store))
            return [
                {
                    "id": "s-home-cloud",
                    "store": "backup",
                    "ns": "prod",
                    "remote": "cloud",
                    "remote_store": "cloud-ds",
                    "remote_ns": "mirror",
                    "schedule": "*-*-* 04:00",
                    "max_depth": 2,
                    "transfer_last": 1,
                    "group_filter": ["type:vm"],
                    "remove_vanished": True,
                    "enabled": True,
                    "sync_direction": "push",
                    "comment": "nightly",
                },
            ]

    from alerting.sources import registry as _registry

    def _fake_build_source(cfg_entry):
        if (cfg_entry.get("type") or "remote_backups") == "pbs":
            return FakePbsAdapter()
        return _registry.build_source(cfg_entry)

    # The route resolves adapters via webui.app.build_source — patch that
    # binding specifically.
    monkeypatch.setattr(webapp, "build_source", _fake_build_source)
    # Mark the fake instance as a PbsAdapter so the isinstance() guard in the
    # route accepts it.
    monkeypatch.setattr(webapp, "PbsAdapter", FakePbsAdapter)
    return client_no_auth, recorded


class TestPbsSyncJobsEndpoint:
    def test_returns_push_jobs_with_prefilled_preview(self, pbs_source_app):
        client, _ = pbs_source_app
        rv = client.get("/api/alerting/sources/home/pbs-sync-jobs")
        assert rv.status_code == 200, rv.data
        body = rv.get_json()
        assert "jobs" in body
        assert len(body["jobs"]) == 1
        job = body["jobs"][0]
        assert job["id"] == "s-home-cloud"
        assert job["schedule"] == "*-*-* 04:00"
        assert job["enabled"] is True
        preview = job["preview"]
        assert preview["source_datastore_id"] == "pbs:home:backup"
        assert preview["source_namespace"] == "prod"
        assert preview["target_namespace"] == "mirror"
        assert preview["max_depth"] == 2
        assert preview["transfer_last"] == 1
        assert preview["group_filter"] == ["type:vm"]
        assert preview["pbs_sync_job_id"] == "s-home-cloud"

    def test_unknown_source_returns_404(self, pbs_source_app):
        client, _ = pbs_source_app
        rv = client.get("/api/alerting/sources/nope/pbs-sync-jobs")
        assert rv.status_code == 404

    def test_remote_backups_source_returns_400(self, pbs_source_app):
        client, _ = pbs_source_app
        rv = client.get("/api/alerting/sources/default/pbs-sync-jobs")
        assert rv.status_code == 400
