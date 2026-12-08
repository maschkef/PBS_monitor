"""Tests for the Phase 2 push-sync-link engine (``alerting/sync_links.py``).

Covers the required scenarios from ``temp/push-sync-links-multi-phase-plan.md``:

- namespace mapping (1:1, prefix + max_depth, exclude exact + sub)
- group_filter (type:/group:/regex: include + exclude; invalid regex)
- source_settle_minutes (snapshot just before slot → pushes to next slot)
- push_grace_minutes (before grace = pending, after grace = missed)
- sync_mode="latest" / transfer_last=1 (only the latest row required)
- baseline created_at (old snapshots never alarm)
- DST (Europe/Berlin summer/winter transition)
- vanished_at / fetch failure on source or target → paused, 0 alerts
- ignored_groups on source and target → group skipped
- new source group missing on target → Push Group Missing
- snapshot pruned before push → no false positive
- A → B → C topological order
"""

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from alerting.normalization import (
    default_datastore_state,
    default_state,
    normalize_sync_link,
)
from alerting.sync_links import (
    _is_group_ignored,
    collect_managed_target_groups,
    compute_next_push_after,
    evaluate_sync_links,
    group_matches_filter,
    is_snapshot_removal_explained_by_sync_link,
    map_namespace,
    normalize_namespace_path,
    topological_sort_sync_links,
)

BERLIN = ZoneInfo("Europe/Berlin")


# ── Helpers ────────────────────────────────────────────────────────────────

def _link(**overrides):
    """Return a normalized sync link with sensible defaults."""
    base = {
        "id": "l1",
        "source_datastore_id": "pbs:home:store",
        "target_datastore_id": "cloud-ds",
        "schedule": {
            "kind": "daily",
            "timezone": "Europe/Berlin",
            "daily_slots": [{"minute_of_day": 240}],  # 04:00 CET/CEST
        },
        "source_settle_minutes": 20,
        "push_grace_minutes": 90,
        "sync_mode": "all",
        "enabled": True,
    }
    base.update(overrides)
    link = normalize_sync_link(base)
    assert link is not None, f"test fixture produced an invalid link: {base}"
    return link


def _snap(backup_time):
    return {
        "backup_time": int(backup_time),
        "size": 1024,
        "protected": False,
        "comment": None,
    }


def _group(namespace, bt, bid, backup_times, current_times=None):
    """Build a backup_groups entry.

    ``backup_times`` populates both observed_snapshots and (by default)
    current_snapshots. Pass ``current_times=[...]`` to simulate pruning —
    snapshots in ``backup_times`` but not in ``current_times`` are treated as
    pruned on the source.
    """
    if current_times is None:
        current_times = list(backup_times)
    observed = sorted((_snap(t) for t in backup_times), key=lambda s: -s["backup_time"])
    current = sorted((_snap(t) for t in current_times), key=lambda s: -s["backup_time"])
    last_backup = (
        datetime.fromtimestamp(max(backup_times), UTC).isoformat()
        if backup_times else None
    )
    return {
        "namespace": namespace,
        "backup_type": bt,
        "backup_id": str(bid),
        "display_name": f"{bt}/{bid}",
        "first_observed_at": "2026-01-01T00:00:00+00:00",
        "last_observed_at": "2026-12-06T00:00:00+00:00",
        "missing_since": None,
        "last_backup_at": last_backup,
        "current_snapshot_count": len(current_times),
        "protected_snapshot_count": 0,
        "current_snapshots": current,
        "observed_snapshots": observed,
    }


def _ds_state(ds_id, source_type, source_id, groups=None, vanished_at=None, name=None):
    ds = default_datastore_state(name or ds_id)
    ds["source_type"] = source_type
    ds["source_id"] = source_id
    ds["vanished_at"] = vanished_at
    ds["last_inventory_at"] = "2026-12-06T00:00:00+00:00"
    groups = groups or {}
    backup_groups = {}
    import json

    for group in groups:
        key = json.dumps(
            [group["namespace"], group["backup_type"], group["backup_id"]],
            separators=(",", ":"),
        )
        backup_groups[key] = group
    ds["backup_groups"] = backup_groups
    return ds


def _state(*ds_entries, sync_link_states=None):
    state = default_state()
    for ds_id, ds_state in ds_entries:
        state["datastores"][ds_id] = ds_state
    if sync_link_states:
        state["sync_links"] = sync_link_states
    return state


def _ts(iso):
    """Short helper returning a tz-aware UTC backup_time integer from an ISO string."""
    dt = datetime.fromisoformat(iso)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp())


# ── Namespace mapping ──────────────────────────────────────────────────────

class TestNamespaceMapping:
    def test_normalize_strips_slashes_and_whitespace(self):
        assert normalize_namespace_path("  /pve/  ") == "pve"
        assert normalize_namespace_path(None) == ""
        assert normalize_namespace_path(42) == ""

    def test_one_to_one_root(self):
        link = _link(source_namespace="", target_namespace="")
        assert map_namespace("", link) == ""
        assert map_namespace("pve", link) == "pve"
        assert map_namespace("pve/sub", link) == "pve/sub"

    def test_prefix_mapping(self):
        link = _link(source_namespace="pve", target_namespace="cloud")
        assert map_namespace("pve", link) == "cloud"
        assert map_namespace("pve/vm100", link) == "cloud/vm100"
        assert map_namespace("pve/level1/level2", link) == "cloud/level1/level2"

    def test_outside_source_namespace_returns_none(self):
        link = _link(source_namespace="pve", target_namespace="cloud")
        assert map_namespace("other", link) is None
        assert map_namespace("", link) is None

    def test_exclude_exact_namespace(self):
        link = _link(exclude_namespaces=["local-only"])
        assert map_namespace("local-only", link) is None
        assert map_namespace("other", link) == "other"

    def test_exclude_sub_namespace(self):
        link = _link(exclude_namespaces=["local-only"])
        assert map_namespace("local-only/vault", link) is None
        assert map_namespace("local-onlyish", link) == "local-onlyish"

    def test_max_depth_relative(self):
        link = _link(source_namespace="pve", target_namespace="cloud", max_depth=1)
        assert map_namespace("pve", link) == "cloud"
        assert map_namespace("pve/vm100", link) == "cloud/vm100"
        assert map_namespace("pve/level1/level2", link) is None

    def test_max_depth_zero_allows_only_root(self):
        link = _link(source_namespace="pve", target_namespace="cloud", max_depth=0)
        assert map_namespace("pve", link) == "cloud"
        assert map_namespace("pve/sub", link) is None


# ── Group filter ───────────────────────────────────────────────────────────

class TestGroupFilter:
    def test_empty_filter_allows_everything(self):
        assert group_matches_filter("vm", "100", {}) is True
        assert group_matches_filter("ct", "200", None) is True

    def test_include_by_type(self):
        gf = {"include": ["type:vm"], "exclude": []}
        assert group_matches_filter("vm", "100", gf) is True
        assert group_matches_filter("ct", "200", gf) is False

    def test_include_by_group(self):
        gf = {"include": ["group:ct/105"], "exclude": []}
        assert group_matches_filter("ct", "105", gf) is True
        assert group_matches_filter("ct", "106", gf) is False
        assert group_matches_filter("vm", "105", gf) is False

    def test_exclude_by_regex(self):
        gf = {"include": [], "exclude": ["regex:^vm/9"]}
        assert group_matches_filter("vm", "100", gf) is True
        assert group_matches_filter("vm", "900", gf) is False
        assert group_matches_filter("ct", "900", gf) is True

    def test_include_and_exclude_combine(self):
        gf = {"include": ["type:vm"], "exclude": ["group:vm/999"]}
        assert group_matches_filter("vm", "100", gf) is True
        assert group_matches_filter("vm", "999", gf) is False
        assert group_matches_filter("ct", "100", gf) is False

    def test_invalid_regex_never_matches(self):
        # Compiled runtime check would raise re.error; the helper swallows it
        # so a broken rule never accidentally matches everything.
        gf = {"include": [], "exclude": ["regex:(unterminated"]}
        assert group_matches_filter("vm", "100", gf) is True


# ── Topological sort ──────────────────────────────────────────────────────

class TestTopologicalSort:
    def test_chain_abc(self):
        link_ab = _link(id="ab", source_datastore_id="A", target_datastore_id="B")
        link_bc = _link(id="bc", source_datastore_id="B", target_datastore_id="C")
        sorted_links = topological_sort_sync_links([link_bc, link_ab])
        assert [link["id"] for link in sorted_links] == ["ab", "bc"]

    def test_independent_links_preserve_order(self):
        link_xy = _link(id="xy", source_datastore_id="X", target_datastore_id="Y")
        link_pq = _link(id="pq", source_datastore_id="P", target_datastore_id="Q")
        sorted_links = topological_sort_sync_links([link_xy, link_pq])
        assert [link["id"] for link in sorted_links] == ["xy", "pq"]

    def test_fallback_on_cycle(self):
        # The validator rejects cycles, but the engine should not crash if one
        # survives; it falls back to input order.
        link_ab = _link(id="ab", source_datastore_id="A", target_datastore_id="B")
        link_ba = _link(id="ba", source_datastore_id="B", target_datastore_id="A")
        sorted_links = topological_sort_sync_links([link_ab, link_ba])
        assert [link["id"] for link in sorted_links] == ["ab", "ba"]


# ── compute_next_push_after ────────────────────────────────────────────────

class TestComputeNextPushAfter:
    def test_daily_same_day(self):
        schedule = {
            "kind": "daily",
            "timezone": "Europe/Berlin",
            "daily_slots": [{"minute_of_day": 240}],
        }
        # 2026-11-15 00:00 UTC = 01:00 CET → next push 04:00 CET = 03:00 UTC
        result = compute_next_push_after(datetime(2026, 11, 15, 0, 0, tzinfo=UTC), schedule)
        assert result.astimezone(BERLIN).hour == 4
        assert result.astimezone(UTC) == datetime(2026, 11, 15, 3, 0, tzinfo=UTC)

    def test_daily_past_slot_rolls_to_tomorrow(self):
        schedule = {
            "kind": "daily",
            "timezone": "Europe/Berlin",
            "daily_slots": [{"minute_of_day": 240}],
        }
        # 2026-11-15 05:00 UTC = 06:00 CET → next push 2026-11-16 04:00 CET
        result = compute_next_push_after(datetime(2026, 11, 15, 5, 0, tzinfo=UTC), schedule)
        local = result.astimezone(BERLIN)
        assert (local.year, local.month, local.day, local.hour) == (2026, 11, 16, 4)

    def test_weekly(self):
        schedule = {
            "kind": "weekly",
            "timezone": "Europe/Berlin",
            "weekly_slots": [{"weekday": 1, "minute_of_day": 240}],  # Tue 04:00
        }
        # Monday 2026-11-16 12:00 Berlin → next push Tue 2026-11-17 04:00 Berlin
        monday_noon = datetime(2026, 11, 16, 11, 0, tzinfo=UTC)
        result = compute_next_push_after(monday_noon, schedule)
        local = result.astimezone(BERLIN)
        assert local.weekday() == 1
        assert (local.year, local.month, local.day, local.hour) == (2026, 11, 17, 4)

    def test_interval_with_anchor(self):
        schedule = {
            "kind": "interval",
            "timezone": "Europe/Berlin",
            "interval_minutes": 60,
            "interval_anchor_minute": 0,
        }
        # Berlin 09:15 → next push 10:00 Berlin
        dt = datetime(2026, 11, 15, 8, 15, tzinfo=UTC)  # 09:15 CET
        result = compute_next_push_after(dt, schedule)
        assert result.astimezone(BERLIN) == datetime(2026, 11, 15, 10, 0, tzinfo=BERLIN)

    def test_empty_slots_returns_none(self):
        assert compute_next_push_after(
            datetime.now(UTC),
            {"kind": "daily", "timezone": "UTC", "daily_slots": []},
        ) is None

    def test_unknown_kind_returns_none(self):
        assert compute_next_push_after(
            datetime.now(UTC),
            {"kind": "cron", "timezone": "UTC"},
        ) is None

    def test_dst_summer_to_winter_transition(self):
        # In 2026, Europe/Berlin leaves CEST at 2026-10-25 03:00 → 02:00.
        schedule = {
            "kind": "daily",
            "timezone": "Europe/Berlin",
            "daily_slots": [{"minute_of_day": 240}],  # 04:00
        }
        # Saturday 2026-10-24 06:00 UTC = 08:00 CEST → next push Sat 04:00 has
        # already passed (today's 04:00 CEST was 2 hours earlier), so the next
        # valid slot is Sunday 2026-10-25 04:00 CET = 03:00 UTC (not 02:00
        # UTC, because DST ended that morning).
        result = compute_next_push_after(datetime(2026, 10, 24, 6, 0, tzinfo=UTC), schedule)
        assert result.astimezone(UTC) == datetime(2026, 10, 25, 3, 0, tzinfo=UTC)

    def test_dst_winter_to_summer_transition(self):
        # 2026-03-29 CET → CEST at 02:00 → 03:00. Daily 04:00 slot is well
        # outside the gap, so this just confirms we hand out the right local
        # wall-clock time on the transition day.
        schedule = {
            "kind": "daily",
            "timezone": "Europe/Berlin",
            "daily_slots": [{"minute_of_day": 240}],
        }
        # Saturday 2026-03-28 15:00 UTC = 16:00 CET → next push Sunday
        # 2026-03-29 04:00 CEST = 02:00 UTC.
        result = compute_next_push_after(datetime(2026, 3, 28, 15, 0, tzinfo=UTC), schedule)
        assert result.astimezone(UTC) == datetime(2026, 3, 29, 2, 0, tzinfo=UTC)


# ── evaluate_sync_links: paused / disabled / broken ────────────────────────

class TestLinkStatus:
    def _common(self, link_overrides=None):
        link = _link(**(link_overrides or {}))
        return link, datetime(2026, 11, 15, 12, 0, tzinfo=UTC)

    def test_disabled_link(self):
        link, now = self._common({"enabled": False})
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home")),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "disabled"

    def test_broken_reference_source(self):
        link, now = self._common()
        state = _state(
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["cloud-ds"], now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "broken_reference"

    def test_broken_reference_target(self):
        link, now = self._common()
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home")),
        )
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store"], now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "broken_reference"

    def test_paused_source_vanished(self):
        link, now = self._common()
        state = _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home",
                vanished_at="2026-11-01T00:00:00+00:00",
            )),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "paused_source_unavailable"

    def test_paused_target_vanished(self):
        link, now = self._common()
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home")),
            ("cloud-ds", _ds_state(
                "cloud-ds", "remote_backups", "default",
                vanished_at="2026-11-01T00:00:00+00:00",
            )),
        )
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "paused_target_unavailable"

    def test_paused_source_not_polled(self):
        link, now = self._common()
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home")),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["cloud-ds"], now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "paused_source_unavailable"

    def test_paused_target_not_polled(self):
        link, now = self._common()
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home")),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store"], now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "paused_target_unavailable"


# ── evaluate_sync_links: core snapshot flows ───────────────────────────────

class TestSnapshotEvaluation:
    def _build_state(self, source_groups=None, target_groups=None):
        return _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home", groups=source_groups or [],
            )),
            ("cloud-ds", _ds_state(
                "cloud-ds", "remote_backups", "default", groups=target_groups or [],
            )),
        )

    def _fetched(self):
        return ["pbs:home:store", "cloud-ds"]

    def test_synced_snapshot_no_alert(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        # Snapshot at 2026-11-15 00:30 UTC = 01:30 CET → ready 01:50 → push
        # 04:00 CET = 03:00 UTC → due 04:30 UTC.
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        target = [_group("", "vm", "100", [snap_time])]
        state = self._build_state(source, target)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "ok"
        target_key = next(iter(states["l1"]["groups"]))
        assert states["l1"]["groups"][target_key]["status"] == "synced"

    def test_pending_push_before_due(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")  # push 03:00 UTC, due 04:30 UTC
        source = [_group("", "vm", "100", [snap_time])]
        target = [_group("", "vm", "100", [])]  # group exists on target but no snapshots yet
        state = self._build_state(source, target)
        now = datetime(2026, 11, 15, 4, 0, tzinfo=UTC)  # between push and due
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "pending"
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "pending_push"
        assert group["pending_backup_times"] == [snap_time]
        assert group["missing_backup_times"] == []

    def test_missed_after_due_raises_alert(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        target = [_group("", "vm", "100", [])]
        state = self._build_state(source, target)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)  # well past 04:30 due
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert len(alerts) == 1
        alert = alerts[0]
        assert alert.title == "Push Sync Missed"
        assert alert.priority == 4
        assert alert.scope == "group"
        assert alert.datastore_id == "cloud-ds"
        assert alert.source_id == "default"
        assert alert.key.startswith("sync:l1:missed:")
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "behind"
        assert group["missing_backup_times"] == [snap_time]
        assert states["l1"]["status"] == "behind"

    def test_missing_group_on_target(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        state = self._build_state(source, target_groups=[])
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert len(alerts) == 1
        assert alerts[0].title == "Push Group Missing"
        assert alerts[0].key.startswith("sync:l1:missing_group:")
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "missing_group"

    def test_missing_group_suppressed_by_flag(self):
        link = _link(
            created_at="2026-11-01T00:00:00+00:00",
            alert_on_missing_group=False,
        )
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        state = self._build_state(source, target_groups=[])
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        # State still records the missing_group status for the WebUI.
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "missing_group"

    def test_source_settle_defers_push_to_next_slot(self):
        link = _link(
            created_at="2026-11-01T00:00:00+00:00",
            source_settle_minutes=30,
        )
        # Snapshot at 2026-11-15 02:50 UTC = 03:50 CET. Ready = 04:20 CET. The
        # 04:00 slot already passed, so push happens the next day at 04:00 CET.
        snap_time = _ts("2026-11-15T02:50:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        target = [_group("", "vm", "100", [])]
        state = self._build_state(source, target)
        # Still before the following day's 04:00 CET push → pending, no alert.
        now = datetime(2026, 11, 15, 23, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "pending_push"
        pending_push_utc = datetime.fromisoformat(group["next_push_at"]).astimezone(UTC)
        # Next push: 2026-11-16 04:00 CET = 2026-11-16 03:00 UTC.
        assert pending_push_utc == datetime(2026, 11, 16, 3, 0, tzinfo=UTC)

    def test_sync_mode_latest_ignores_older_snapshots(self):
        link = _link(
            created_at="2026-11-01T00:00:00+00:00",
            sync_mode="latest",
            transfer_last=1,
        )
        old_time = _ts("2026-11-14T00:30:00+00:00")
        new_time = _ts("2026-11-15T00:30:00+00:00")
        # Source has two snapshots, target has only the latest — older one
        # should NOT trigger an alert because "latest" only requires the
        # newest push-ready row.
        source = [_group("", "vm", "100", [old_time, new_time])]
        target = [_group("", "vm", "100", [new_time])]
        state = self._build_state(source, target)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "synced"

    def test_sync_mode_latest_misses_newest(self):
        link = _link(
            created_at="2026-11-01T00:00:00+00:00",
            sync_mode="latest",
            transfer_last=1,
        )
        new_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [new_time])]
        target = [_group("", "vm", "100", [])]
        state = self._build_state(source, target)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)  # past due
        alerts, _ = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert len(alerts) == 1
        assert alerts[0].title == "Push Sync Missed"

    def test_baseline_from_created_at_skips_old_snapshots(self):
        # created_at is in the future relative to the snapshot → the snapshot
        # is older than the baseline and must not produce any alert.
        link = _link(created_at="2026-12-01T00:00:00+00:00")
        old_snap = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [old_snap])]
        target = [_group("", "vm", "100", [])]
        state = self._build_state(source, target)
        now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "synced"
        assert group["pending_backup_times"] == []
        assert group["missing_backup_times"] == []

    def test_prune_before_push_does_not_alert(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        # Snapshot was observed historically but is no longer in
        # current_snapshots (pruned on the source). It never reached the
        # target. In sync_mode=all this must not trigger an alert.
        source = [_group("", "vm", "100", [snap_time], current_times=[])]
        target = [_group("", "vm", "100", [])]
        state = self._build_state(source, target)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        group = next(iter(states["l1"]["groups"].values()))
        assert group["status"] == "synced"

    def test_persisted_baseline_wins_over_created_at(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        target = [_group("", "vm", "100", [])]
        # Prior baseline is after the snapshot → snapshot is excluded.
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home", groups=source)),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default", groups=target)),
            sync_link_states={
                "l1": {"baseline_at": "2026-12-01T00:00:00+00:00"},
            },
        )
        now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["baseline_at"] == "2026-12-01T00:00:00+00:00"

    def test_cap_warning_emitted_when_count_exceeds_cap(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source_group = _group("", "vm", "100", [snap_time])
        source_group["current_snapshot_count"] = 100  # well above the cap below
        target_group = _group("", "vm", "100", [snap_time])
        state = self._build_state([source_group], [target_group])
        config = {"schedule_learning": {"snapshot_retention_count": 10}}
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        _, states = evaluate_sync_links(
            [link], state, config, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert states["l1"]["cap_warnings"], "cap warning should be reported"
        assert states["l1"]["cap_warnings"][0]["backup_count"] == 100
        assert states["l1"]["cap_warnings"][0]["retention_cap"] == 10

    def test_dst_boundary_snapshot(self):
        # Snapshot at 2026-10-25 00:30 UTC = 02:30 CEST (the second 02:30 in
        # Berlin that morning). Push slot 04:00 CET = 03:00 UTC. Due = 04:30
        # UTC. By 10:00 UTC the push window is well past and the sync must
        # work correctly across the DST boundary.
        link = _link(created_at="2026-10-01T00:00:00+00:00")
        snap_time = _ts("2026-10-25T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        target = [_group("", "vm", "100", [snap_time])]
        state = self._build_state(source, target)
        now = datetime(2026, 10, 25, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=self._fetched(), now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["status"] == "ok"


# ── Filtering: group_filter + exclude_namespaces + ignored_groups ──────────

class TestFilteringBehavior:
    def _state(self, source_groups, target_groups=None):
        return _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home", groups=source_groups,
            )),
            ("cloud-ds", _ds_state(
                "cloud-ds", "remote_backups", "default", groups=target_groups or [],
            )),
        )

    def test_group_filter_blocks_group(self):
        # group_filter rejects the single vm group → the evaluator produces no
        # group record at all (and therefore no alert, even though the group
        # is missing on the target).
        link = _link(
            created_at="2026-11-01T00:00:00+00:00",
            group_filter={"include": ["type:ct"], "exclude": []},
        )
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        state = self._state(source)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["groups"] == {}

    def test_exclude_namespace_blocks_group(self):
        link = _link(
            created_at="2026-11-01T00:00:00+00:00",
            exclude_namespaces=["local-only"],
        )
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("local-only", "vm", "100", [snap_time])]
        state = self._state(source)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["groups"] == {}

    def test_exclude_sub_namespace_blocks_group(self):
        link = _link(
            created_at="2026-11-01T00:00:00+00:00",
            exclude_namespaces=["local-only"],
        )
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("local-only/vault", "vm", "100", [snap_time])]
        state = self._state(source)
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, {}, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["groups"] == {}

    def test_ignored_group_on_source_skipped(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        state = self._state(source, target_groups=[])
        config = {
            "ignored_groups": [{
                "datastore_id": "pbs:home:store",
                "namespace": "",
                "backup_type": "vm",
                "backup_id": "100",
            }],
        }
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, config, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["groups"] == {}

    def test_ignored_group_on_target_skipped(self):
        link = _link(created_at="2026-11-01T00:00:00+00:00")
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        source = [_group("", "vm", "100", [snap_time])]
        state = self._state(source, target_groups=[])
        config = {
            "ignored_groups": [{
                "datastore_id": "cloud-ds",
                "namespace": "",
                "backup_type": "vm",
                "backup_id": "100",
            }],
        }
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link], state, config, fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        assert states["l1"]["groups"] == {}

    def test_is_group_ignored_respects_expired_entries(self):
        now = datetime(2026, 11, 15, 12, 0, tzinfo=UTC)
        config = {
            "ignored_groups": [{
                "datastore_id": "cloud-ds",
                "namespace": "",
                "backup_type": "vm",
                "backup_id": "100",
                "expires_at": "2020-01-01T00:00:00+00:00",  # long expired
            }],
        }
        assert _is_group_ignored(config, "cloud-ds", "", "vm", "100", now) is False


# ── collect_managed_target_groups ─────────────────────────────────────────

class TestCollectManagedTargetGroups:
    def test_enumerates_managed_pairs(self):
        link = _link()
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        state = _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home",
                groups=[
                    _group("", "vm", "100", [snap_time]),
                    _group("", "ct", "200", [snap_time]),
                ],
            )),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        managed = collect_managed_target_groups([link], state, {})
        assert ("cloud-ds", '["","vm","100"]') in managed
        assert ("cloud-ds", '["","ct","200"]') in managed
        assert len(managed) == 2

    def test_respects_group_filter(self):
        link = _link(group_filter={"include": ["type:vm"], "exclude": []})
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        state = _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home",
                groups=[
                    _group("", "vm", "100", [snap_time]),
                    _group("", "ct", "200", [snap_time]),
                ],
            )),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        managed = collect_managed_target_groups([link], state, {})
        assert managed == {("cloud-ds", '["","vm","100"]')}

    def test_respects_exclude_namespaces(self):
        link = _link(exclude_namespaces=["local-only"])
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        state = _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home",
                groups=[
                    _group("local-only", "vm", "100", [snap_time]),
                    _group("", "vm", "200", [snap_time]),
                ],
            )),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        managed = collect_managed_target_groups([link], state, {})
        assert managed == {("cloud-ds", '["","vm","200"]')}

    def test_disabled_link_omitted(self):
        link = _link(enabled=False)
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        state = _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home",
                groups=[_group("", "vm", "100", [snap_time])],
            )),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        assert collect_managed_target_groups([link], state, {}) == set()


# ── Multi-link chain ───────────────────────────────────────────────────────

class TestMultiLinkChain:
    def test_chain_abc_evaluates_both_links(self):
        snap_time = _ts("2026-11-15T00:30:00+00:00")
        link_ab = _link(
            id="ab", source_datastore_id="A", target_datastore_id="B",
            created_at="2026-11-01T00:00:00+00:00",
        )
        link_bc = _link(
            id="bc", source_datastore_id="B", target_datastore_id="C",
            created_at="2026-11-01T00:00:00+00:00",
        )
        state = _state(
            ("A", _ds_state("A", "pbs", "a", groups=[_group("", "vm", "100", [snap_time])])),
            ("B", _ds_state("B", "pbs", "b", groups=[_group("", "vm", "100", [snap_time])])),
            ("C", _ds_state("C", "remote_backups", "default",
                            groups=[_group("", "vm", "100", [snap_time])])),
        )
        now = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
        alerts, states = evaluate_sync_links(
            [link_bc, link_ab], state, {},
            fetched_datastore_ids=["A", "B", "C"], now_utc=now,
        )
        assert alerts == []
        # Both links produce a state record and finish "ok".
        assert set(states.keys()) == {"ab", "bc"}
        assert states["ab"]["status"] == "ok"
        assert states["bc"]["status"] == "ok"


# ── is_snapshot_removal_explained_by_sync_link ─────────────────────────────

class TestRemovalExplanation:
    def test_returns_false_without_remove_vanished(self):
        link = _link(remove_vanished=False)
        group_record = {"namespace": "", "backup_type": "vm", "backup_id": "100"}
        assert is_snapshot_removal_explained_by_sync_link(
            "cloud-ds", group_record, [123], [link], {},
        ) is False

    def test_returns_true_when_removal_mirrored_on_source(self):
        link = _link(remove_vanished=True)
        state = _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home",
                groups=[_group("", "vm", "100", [], current_times=[])],
            )),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        group_record = {"namespace": "", "backup_type": "vm", "backup_id": "100"}
        assert is_snapshot_removal_explained_by_sync_link(
            "cloud-ds", group_record, [123, 456], [link], state,
        ) is True

    def test_returns_false_when_source_still_holds_snapshot(self):
        link = _link(remove_vanished=True)
        state = _state(
            ("pbs:home:store", _ds_state(
                "pbs:home:store", "pbs", "home",
                groups=[_group("", "vm", "100", [123], current_times=[123])],
            )),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        group_record = {"namespace": "", "backup_type": "vm", "backup_id": "100"}
        assert is_snapshot_removal_explained_by_sync_link(
            "cloud-ds", group_record, [123, 456], [link], state,
        ) is False


class TestTimezoneInheritance:
    def test_local_timezone_inherits_schedule_learning_timezone(self):
        # Link uses timezone="local" with interval 120m anchored at 00:55
        # (minute 55). Global config sets schedule_learning.timezone="Europe/Berlin".
        # At 19:18 CET (= 18:18 UTC), slots in Berlin are 00:55, 02:55, ...,
        # 18:55, 20:55 CET, so next_push_at must be 20:55 CET (= 19:55 UTC),
        # NOT 18:55 UTC (19:55 CET).
        link = _link(
            created_at="2026-12-01T00:00:00+00:00",
            schedule={
                "kind": "interval",
                "timezone": "local",
                "interval_minutes": 120,
                "interval_anchor_minute": 55,
            },
        )
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home")),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        config = {"schedule_learning": {"timezone": "Europe/Berlin"}}
        now = datetime(2026, 12, 7, 18, 18, tzinfo=UTC)  # 19:18 CET
        alerts, states = evaluate_sync_links(
            [link], state, config,
            fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        assert alerts == []
        next_push = datetime.fromisoformat(states["l1"]["next_push_at"])
        assert next_push.astimezone(BERLIN) == datetime(2026, 12, 7, 20, 55, tzinfo=BERLIN)
        assert next_push.astimezone(UTC) == datetime(2026, 12, 7, 19, 55, tzinfo=UTC)

    def test_explicit_timezone_overrides_schedule_learning_timezone(self):
        link = _link(
            created_at="2026-12-01T00:00:00+00:00",
            schedule={
                "kind": "interval",
                "timezone": "UTC",
                "interval_minutes": 120,
                "interval_anchor_minute": 55,
            },
        )
        state = _state(
            ("pbs:home:store", _ds_state("pbs:home:store", "pbs", "home")),
            ("cloud-ds", _ds_state("cloud-ds", "remote_backups", "default")),
        )
        config = {"schedule_learning": {"timezone": "Europe/Berlin"}}
        now = datetime(2026, 12, 7, 18, 18, tzinfo=UTC)
        _, states = evaluate_sync_links(
            [link], state, config,
            fetched_datastore_ids=["pbs:home:store", "cloud-ds"],
            now_utc=now,
        )
        next_push = datetime.fromisoformat(states["l1"]["next_push_at"])
        assert next_push.astimezone(UTC) == datetime(2026, 12, 7, 18, 55, tzinfo=UTC)
