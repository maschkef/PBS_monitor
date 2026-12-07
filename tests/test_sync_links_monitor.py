"""Phase 3 integration tests for the 2-pass ``run_check`` loop.

Exercises the end-to-end plumbing introduced in Phase 3 of
``temp/push-sync-links-multi-phase-plan.md``:

- source order (``remote_backups`` before ``pbs``) still produces consistent
  sync-link alerts on the first cycle
- cascade suppression: a missed backup on the sync source silences the sync
  target
- real push failure on the cloud target → ``Push Sync Missed`` carrying the
  target's ``datastore_id``/``source_id``
- source offline (``API Unreachable``) → target stays quiet, link pauses
- ``acknowledge_alarm`` with ``until_resolved`` on ``sync:...:missed:...``
  is auto-cleared once the push catches up
- ``per_alert`` override for ``push_sync_missed`` (``"ignore"``) and quiet
  hours suppress the push alert exactly like normal datastore alerts
- status-feed enrichment is applied to ``PBS → remote_backups`` targets but
  **not** to ``PBS → PBS`` locally-targeted alerts (regression guard against
  ``default_host`` glueing unrelated incidents to local PBS alerts)
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import ClassVar

import pytest

from alerting import monitor as alert_monitor
from alerting.sources import HealthResult, SourceAdapter

# ── Test doubles ────────────────────────────────────────────────────────────

class FakeAdapter:
    """Minimal in-memory SourceAdapter test double with inventory support."""

    def __init__(
        self,
        source_id: str,
        *,
        health: HealthResult | None = None,
        datastores: list[dict] | None = None,
        inventories: dict[str, dict] | None = None,
    ) -> None:
        self._source_id = source_id
        self._health = health or HealthResult(status="ok", message="healthy")
        self._datastores = datastores or []
        self._inventories = inventories or {}
        self.fetch_inventory_calls: list[str] = []

    @property
    def source_id(self) -> str:
        return self._source_id

    def check_health(self) -> HealthResult:
        return self._health

    def fetch_datastores(self) -> list[dict]:
        return list(self._datastores)

    def fetch_backup_inventory(self, datastore_id: str, *, snapshot_cap: int) -> dict:
        self.fetch_inventory_calls.append(datastore_id)
        inv = self._inventories.get(datastore_id)
        if inv is None:
            return {
                "summary": {"namespace_count": 0, "group_count": 0, "snapshot_count": 0},
                "groups": [],
            }
        return inv

    def fetch_rescale_log(self, datastore_id: str) -> list[dict]:
        return []


def _snap(backup_time: int, *, size: int = 1024, protected: bool = False) -> dict:
    return {"backup_time": int(backup_time), "size": size, "protected": protected,
            "comment": None}


def _group_record(namespace: str, bt: str, bid: str, snap_times: list[int]) -> dict:
    """Build a `groups[]` entry in the shape apply_backup_inventory_state eats."""
    snaps = sorted((_snap(t) for t in snap_times), key=lambda s: -s["backup_time"])
    return {
        "group_key": json.dumps([namespace, bt, str(bid)], separators=(",", ":")),
        "namespace": namespace,
        "backup_type": bt,
        "backup_id": str(bid),
        "display_name": f"{bt}/{bid}",
        "comment": None,
        "last_backup_at": (
            datetime.fromtimestamp(max(snap_times), UTC).isoformat()
            if snap_times else None
        ),
        "backup_count": len(snap_times),
        "protected_snapshot_count": 0,
        "current_snapshots": snaps,
    }


def _inventory(groups: list[dict]) -> dict:
    snapshot_count = sum(g["backup_count"] for g in groups)
    namespaces = {g["namespace"] for g in groups}
    return {
        "summary": {
            "namespace_count": len(namespaces),
            "group_count": len(groups),
            "snapshot_count": snapshot_count,
        },
        "groups": groups,
    }


def _now() -> datetime:
    return datetime.now(UTC)


# ── Shared fixtures ────────────────────────────────────────────────────────

@pytest.fixture
def monitor_env(tmp_path, monkeypatch):
    """Point every monitor path at `tmp_path` and silence outbound HTTP."""
    monkeypatch.setattr(alert_monitor, "CONFIG_PATH", tmp_path / "config.json")
    monkeypatch.setattr(alert_monitor, "STATE_PATH", tmp_path / "state.json")
    monkeypatch.setattr(
        alert_monitor, "NOTIFICATION_LOG_PATH", tmp_path / "notification_log.json",
    )
    monkeypatch.setattr(
        alert_monitor, "GROUP_RULES_PATH", tmp_path / "group_rules.json",
    )

    ntfy_calls: list[dict] = []

    def _fake_send_ntfy(config, alert):
        ntfy_calls.append({
            "key": alert.key,
            "title": alert.title,
            "priority": alert.priority,
            "datastore_id": getattr(alert, "datastore_id", None),
            "source_id": getattr(alert, "source_id", None),
            "message": alert.message,
        })
        return True

    monkeypatch.setattr(alert_monitor, "send_ntfy", _fake_send_ntfy)

    # Default: no-op enrichment so network stays untouched; individual tests
    # can re-patch this with their own spy.
    monkeypatch.setattr(
        alert_monitor,
        "_enrich_alert_with_status_feed",
        lambda alert, config, event_time=None: None,
    )

    config = {
        **alert_monitor.DEFAULT_CONFIG,
        "ntfy_topic": "test-topic",
        "status_feed": {**alert_monitor.DEFAULT_CONFIG["status_feed"], "enabled": False},
        "heartbeat_url": "",
        "heartbeat_fail_url": "",
        "sync_links": [],
    }
    state = alert_monitor.default_state()

    def register_adapters(mapping: dict[str, FakeAdapter]):
        def _fake_build_source(cfg_entry):
            adapter = mapping.get(cfg_entry.get("id"))
            if adapter is None:
                raise AssertionError(f"unexpected source {cfg_entry!r}")
            return adapter
        monkeypatch.setattr(alert_monitor, "build_source", _fake_build_source)

    return {
        "config": config,
        "state": state,
        "ntfy_calls": ntfy_calls,
        "register_adapters": register_adapters,
        "monkeypatch": monkeypatch,
    }


# ── Scenario builders ──────────────────────────────────────────────────────

def _build_cascade_sources(*, snap_time: int, settle_minutes: int = 20,
                           grace_minutes: int = 90, include_push_target: bool = True):
    """Return (sources_cfg, adapters, sync_links_cfg).

    Models a Proxmox setup: a local PBS datastore ``pbs:home:store`` pushes
    into a cloud target ``cloud-ds``. The pbs snapshot sits at ``snap_time``;
    the cloud mirror is seeded with the same snapshot time when
    ``include_push_target`` is true, otherwise it stays empty (to simulate a
    failed push).
    """
    sources_cfg = [
        {"id": "cloud", "type": "remote_backups",
         "api_base": "https://a", "api_key_env": "API_KEY"},
        {"id": "pbs-home", "type": "pbs",
         "base_url": "https://pbs", "node": "pbs", "token_env": "T"},
    ]
    pbs_ds = {
        "id": "pbs:pbs-home:store", "name": "home-store",
        "metrics": {"used_bytes": 1, "available_bytes": 1, "used_percent": 10,
                    "backup_count": 1},
        "source_type": "pbs", "source_id": "pbs-home",
        "gc": {}, "verification": {},
    }
    cloud_ds = {
        "id": "cloud-ds", "name": "cloud-store",
        "metrics": {"used_bytes": 1, "available_bytes": 1, "used_percent": 10,
                    "backup_count": 1 if include_push_target else 0},
        "source_type": "remote_backups", "source_id": "cloud",
        "gc": {}, "verification": {},
    }
    pbs_adapter = FakeAdapter(
        "pbs-home",
        datastores=[pbs_ds],
        inventories={
            "pbs:pbs-home:store": _inventory([
                _group_record("", "vm", "100", [snap_time]),
            ]),
        },
    )
    cloud_group_snaps = [snap_time] if include_push_target else []
    cloud_adapter = FakeAdapter(
        "cloud",
        datastores=[cloud_ds],
        inventories={
            "cloud-ds": _inventory([
                _group_record("", "vm", "100", cloud_group_snaps),
            ]),
        },
    )
    sync_links_cfg = [{
        "id": "home-to-cloud",
        "name": "home → cloud",
        "enabled": True,
        "source_datastore_id": "pbs:pbs-home:store",
        "target_datastore_id": "cloud-ds",
        "source_namespace": "",
        "target_namespace": "",
        "exclude_namespaces": [],
        "max_depth": None,
        "sync_mode": "all",
        "transfer_last": None,
        "schedule": {
            "kind": "daily",
            "timezone": "UTC",
            "daily_slots": [{"minute_of_day": 0}],  # midnight UTC
        },
        "source_settle_minutes": settle_minutes,
        "push_grace_minutes": grace_minutes,
        "group_filter": {"include": [], "exclude": []},
        "alert_on_missing_group": True,
        "remove_vanished": False,
        "pbs_sync_job_id": None,
        # Place the baseline far in the past so the snapshot counts.
        "created_at": "2020-01-01T00:00:00+00:00",
    }]
    return sources_cfg, {"pbs-home": pbs_adapter, "cloud": cloud_adapter}, sync_links_cfg


def _prime_history(env, *, pbs_has: bool = True):
    """Seed state so the sync source isn't flagged as new-this-cycle.

    Phase 3 skips missed-backup evaluation for newly observed groups.  For
    tests that need a ``Missed Backup`` alert on the pbs side we must plant
    a first_observed_at from before the current cycle.
    """
    state = env["state"]
    if pbs_has:
        pbs_ds_state = alert_monitor.default_datastore_state("home-store")
        pbs_ds_state["source_type"] = "pbs"
        pbs_ds_state["source_id"] = "pbs-home"
        pbs_ds_state["backup_groups"] = {
            json.dumps(["", "vm", "100"], separators=(",", ":")): {
                "namespace": "", "backup_type": "vm", "backup_id": "100",
                "display_name": "vm/100",
                "first_observed_at": "2020-01-01T00:00:00+00:00",
                "last_observed_at": "2020-01-01T00:00:00+00:00",
                "missing_since": None, "last_backup_at": None,
                "current_snapshot_count": 0, "protected_snapshot_count": 0,
                "current_snapshots": [], "observed_snapshots": [],
            },
        }
        state["datastores"]["pbs:pbs-home:store"] = pbs_ds_state
    cloud_ds_state = alert_monitor.default_datastore_state("cloud-store")
    cloud_ds_state["source_type"] = "remote_backups"
    cloud_ds_state["source_id"] = "cloud"
    cloud_ds_state["backup_groups"] = {
        json.dumps(["", "vm", "100"], separators=(",", ":")): {
            "namespace": "", "backup_type": "vm", "backup_id": "100",
            "display_name": "vm/100",
            "first_observed_at": "2020-01-01T00:00:00+00:00",
            "last_observed_at": "2020-01-01T00:00:00+00:00",
            "missing_since": None, "last_backup_at": None,
            "current_snapshot_count": 0, "protected_snapshot_count": 0,
            "current_snapshots": [], "observed_snapshots": [],
        },
    }
    state["datastores"]["cloud-ds"] = cloud_ds_state


# ── Tests ──────────────────────────────────────────────────────────────────

class TestFakeAdapterProtocol:
    def test_satisfies_source_adapter_protocol(self):
        assert isinstance(FakeAdapter("x"), SourceAdapter)


class TestSyncLinkRunCheck:
    def test_source_order_cloud_before_pbs_still_works(self, monitor_env):
        """Cloud source listed before PBS must still yield a correct eval.

        Pass 1 collects datastores_by_id from every source before
        ``collect_managed_target_groups`` runs, so iteration order is
        irrelevant for cascade suppression.
        """
        env = monitor_env
        snap_time = int((_now() - timedelta(hours=3)).timestamp())
        sources, adapters, sync_links = _build_cascade_sources(snap_time=snap_time)
        env["config"]["sources"] = sources
        env["config"]["sync_links"] = sync_links
        env["register_adapters"](adapters)

        alert_monitor.run_check(env["config"], env["state"])

        link_state = env["state"]["sync_links"].get("home-to-cloud")
        assert link_state is not None
        # Both endpoints were polled this cycle → the link must not pause.
        assert link_state["status"] in ("ok", "pending", "behind")

    def test_cascade_suppression_source_missing_backup_target_silent(
        self, monitor_env,
    ):
        """Backup missing on source → only source alerts; target stays silent."""
        env = monitor_env
        # Snapshot is "old" relative to the pbs schedule, so missed-backup
        # evaluation on the source would normally fire.  The target's mirror
        # has the same snapshot time (so no Push Sync Missed).
        snap_time = int((_now() - timedelta(hours=48)).timestamp())
        sources, adapters, sync_links = _build_cascade_sources(snap_time=snap_time)
        env["config"]["sources"] = sources
        env["config"]["sync_links"] = sync_links
        env["register_adapters"](adapters)
        _prime_history(env)

        alert_monitor.run_check(env["config"], env["state"])

        # Any missed-backup alert that fires must name the pbs target, never
        # the cloud mirror (which is "managed" and must stay silent).
        cloud_missed = [
            c for c in env["ntfy_calls"]
            if c["datastore_id"] == "cloud-ds"
            and c["title"] in ("Missed Backup Window", "Missed Backup Interval")
        ]
        assert cloud_missed == []
        # And no Push Sync Missed either — the cloud mirror is in sync.
        push_missed = [c for c in env["ntfy_calls"] if c["title"] == "Push Sync Missed"]
        assert push_missed == []

    def test_push_failure_target_missing_snapshot_fires_push_sync_missed(
        self, monitor_env,
    ):
        """Source has snapshot, target does not → Push Sync Missed on target."""
        env = monitor_env
        # Snapshot 10h ago, scheduled push at midnight UTC + 90min grace →
        # definitely overdue by now.
        snap_time = int((_now() - timedelta(hours=10)).timestamp())
        sources, adapters, sync_links = _build_cascade_sources(
            snap_time=snap_time, include_push_target=False,
        )
        # Tighten the schedule to force evaluation in the past.
        sync_links[0]["schedule"] = {
            "kind": "interval",
            "timezone": "UTC",
            "interval_minutes": 60,
            "interval_anchor_minute": 0,
        }
        sync_links[0]["push_grace_minutes"] = 30
        env["config"]["sources"] = sources
        env["config"]["sync_links"] = sync_links
        env["register_adapters"](adapters)
        _prime_history(env)

        alert_monitor.run_check(env["config"], env["state"])

        pushes = [c for c in env["ntfy_calls"] if c["title"] == "Push Sync Missed"]
        assert len(pushes) == 1, env["ntfy_calls"]
        assert pushes[0]["datastore_id"] == "cloud-ds"
        assert pushes[0]["source_id"] == "cloud"
        assert pushes[0]["key"].startswith("sync:home-to-cloud:missed:")

    def test_source_offline_pauses_link_and_target_stays_quiet(self, monitor_env):
        """If the source is unreachable the link pauses — no false target alerts."""
        env = monitor_env
        sources, adapters, sync_links = _build_cascade_sources(
            snap_time=int((_now() - timedelta(hours=10)).timestamp()),
            include_push_target=False,  # cloud "mirror" is missing
        )
        # Pbs source goes down this cycle.
        adapters["pbs-home"]._health = HealthResult(
            status="down", error=RuntimeError("boom"), message="unreachable",
        )
        env["config"]["sources"] = sources
        env["config"]["sync_links"] = sync_links
        env["register_adapters"](adapters)
        _prime_history(env)

        alert_monitor.run_check(env["config"], env["state"])

        pushes = [c for c in env["ntfy_calls"] if c["title"] == "Push Sync Missed"]
        assert pushes == []
        # Link must switch into a paused_source_unavailable state.
        link_state = env["state"]["sync_links"]["home-to-cloud"]
        assert link_state["status"] == "paused_source_unavailable"
        # And the pbs side raised an API Unreachable (platform) alert.
        assert "platform:pbs-home:API Unreachable" in env["state"]["last_alerts"]

    def test_acknowledgement_auto_clears_on_resolved_push(self, monitor_env):
        """`until_resolved` ack on sync:<id>:missed:… is cleared next cycle."""
        env = monitor_env
        snap_time = int((_now() - timedelta(hours=10)).timestamp())
        sources, adapters, sync_links = _build_cascade_sources(
            snap_time=snap_time, include_push_target=False,
        )
        sync_links[0]["schedule"] = {
            "kind": "interval", "timezone": "UTC",
            "interval_minutes": 60, "interval_anchor_minute": 0,
        }
        sync_links[0]["push_grace_minutes"] = 30
        env["config"]["sources"] = sources
        env["config"]["sync_links"] = sync_links
        env["register_adapters"](adapters)
        _prime_history(env)

        alert_monitor.run_check(env["config"], env["state"])

        pushes = [c for c in env["ntfy_calls"] if c["title"] == "Push Sync Missed"]
        assert len(pushes) == 1
        alert_key = pushes[0]["key"]
        # Operator acks until_resolved.
        env["state"].setdefault("acknowledged_alerts", {})[alert_key] = {
            "until_resolved": True,
            "acknowledged_at": _now().isoformat(),
            "expires_at": None,
            "note": "upstream investigation",
            "title": "Push Sync Missed",
        }

        # Push catches up: the cloud mirror now has the snapshot.
        adapters["cloud"]._inventories["cloud-ds"] = _inventory([
            _group_record("", "vm", "100", [snap_time]),
        ])
        env["ntfy_calls"].clear()
        alert_monitor.run_check(env["config"], env["state"])

        # No new Push Sync Missed, and the acknowledgement was auto-cleared.
        assert [c for c in env["ntfy_calls"] if c["title"] == "Push Sync Missed"] == []
        assert alert_key not in env["state"]["acknowledged_alerts"]

    def test_per_alert_override_ignore_suppresses_push_sync_missed(self, monitor_env):
        """per_alert ignore on ``push_sync_missed`` silences the push alert."""
        env = monitor_env
        snap_time = int((_now() - timedelta(hours=10)).timestamp())
        sources, adapters, sync_links = _build_cascade_sources(
            snap_time=snap_time, include_push_target=False,
        )
        sync_links[0]["schedule"] = {
            "kind": "interval", "timezone": "UTC",
            "interval_minutes": 60, "interval_anchor_minute": 0,
        }
        sync_links[0]["push_grace_minutes"] = 30
        env["config"]["sources"] = sources
        env["config"]["sync_links"] = sync_links
        env["config"]["notification_priorities"] = {
            "warning": 4, "critical": 5,
            "per_alert": {"push_sync_missed": "ignore"},
        }
        env["register_adapters"](adapters)
        _prime_history(env)

        alert_monitor.run_check(env["config"], env["state"])

        assert [c for c in env["ntfy_calls"] if c["title"] == "Push Sync Missed"] == []
        # The cooldown state must stay empty for this key too — no state write
        # for suppressed alerts.
        assert not any(
            k.startswith("sync:home-to-cloud:missed:")
            for k in env["state"].get("last_alerts", {})
        )

    def test_quiet_hours_drop_push_sync_missed_when_below_min_priority(
        self, monitor_env,
    ):
        """Quiet hours with min_priority=5 drop a priority-4 push alert."""
        env = monitor_env
        snap_time = int((_now() - timedelta(hours=10)).timestamp())
        sources, adapters, sync_links = _build_cascade_sources(
            snap_time=snap_time, include_push_target=False,
        )
        sync_links[0]["schedule"] = {
            "kind": "interval", "timezone": "UTC",
            "interval_minutes": 60, "interval_anchor_minute": 0,
        }
        sync_links[0]["push_grace_minutes"] = 30
        env["config"]["sources"] = sources
        env["config"]["sync_links"] = sync_links
        env["config"]["quiet_hours"] = {
            "enabled": True, "start": "00:00", "end": "23:59", "min_priority": 5,
        }
        env["register_adapters"](adapters)
        _prime_history(env)

        alert_monitor.run_check(env["config"], env["state"])

        pushes = [c for c in env["ntfy_calls"] if c["title"] == "Push Sync Missed"]
        assert pushes == []


class TestStatusFeedGuard:
    """Regression coverage for the PBS-prefixed datastore_id guard.

    status_feed's ``default_host`` applies to every datastore alert that
    lacks a host override — which, before Phase 3, would also match alerts
    whose target is a local ``PBS → PBS`` datastore and attach unrelated
    ``remote-backups.com`` incidents to them.  The guard in
    ``enrich_alert`` skips enrichment whenever ``datastore_id`` begins with
    ``pbs:`` (or ``source_type == "pbs"``).
    """

    def test_remote_backups_datastore_alert_is_still_enriched(self, monkeypatch):
        """Baseline: a cloud datastore alert is enriched normally."""
        from alerting import status_feed

        feed_fixture = {
            "included": [
                {"type": "status_page_resource",
                 "id": "r1",
                 "attributes": {"public_name": "api.example.com"}},
                {"type": "status_report",
                 "id": "rep1",
                 "attributes": {
                     "title": "API latency spike",
                     "report_type": "incident",
                     "aggregate_state": "investigating",
                     "starts_at": None,
                     "ends_at": None,
                     "affected_resources": [{"status_page_resource_id": "r1"}],
                 }},
            ],
        }
        monkeypatch.setattr(
            status_feed, "fetch_status_feed",
            lambda *a, **kw: feed_fixture,
        )

        class _Alert:
            title = "Missed Backup Window"
            message = "orig"
            datastore_id = "cloud-ds"
            namespace = ""
            tags: ClassVar[list[str]] = []

        alert = _Alert()
        alert.tags = []
        config = {
            "status_feed": {"enabled": True, "default_host": "api.example.com"},
            "host_overrides": [],
        }
        status_feed.enrich_alert(alert, config, event_time=_now())
        assert "Possibly related platform incident" in alert.message

    def test_local_pbs_datastore_alert_is_not_enriched(self, monkeypatch):
        """PBS-prefixed datastore_id must suppress status-feed enrichment."""
        from alerting import status_feed

        # If fetch_status_feed is reached the guard failed; raise loudly.
        def _should_not_fetch(*a, **kw):
            raise AssertionError("status feed must not be consulted for pbs: alerts")

        monkeypatch.setattr(status_feed, "fetch_status_feed", _should_not_fetch)

        class _Alert:
            title = "Push Sync Missed"
            message = "push overdue"
            datastore_id = "pbs:lab:store"
            namespace = ""
            tags: ClassVar[list[str]] = []

        alert = _Alert()
        alert.tags = []
        config = {
            "status_feed": {"enabled": True, "default_host": "api.example.com"},
            "host_overrides": [],
        }
        status_feed.enrich_alert(alert, config, event_time=_now())
        # Message is untouched.
        assert alert.message == "push overdue"

    def test_source_type_pbs_also_suppresses_enrichment(self, monkeypatch):
        """Fallback guard: source_type == 'pbs' without a pbs: prefix works too."""
        from alerting import status_feed

        monkeypatch.setattr(
            status_feed, "fetch_status_feed",
            lambda *a, **kw: (_ for _ in ()).throw(
                AssertionError("status feed must not be consulted"),
            ),
        )

        class _Alert:
            title = "Missed Backup Window"
            message = "m"
            datastore_id = "legacy-ds-id"
            source_type = "pbs"
            namespace = ""
            tags: ClassVar[list[str]] = []

        alert = _Alert()
        config = {
            "status_feed": {"enabled": True, "default_host": "api.example.com"},
            "host_overrides": [],
        }
        status_feed.enrich_alert(alert, config, event_time=_now())
        assert alert.message == "m"
