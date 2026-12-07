"""Tests for Phase 1 of the push-sync-links plan:

- ``normalize_sync_link`` / ``normalize_sync_links`` in ``alerting/normalization.py``
- ``sync_links`` default in ``alerting.monitor.DEFAULT_CONFIG`` and the
  ``load_config()`` path
- ``sync_links: {}`` default in persisted state + migration round-trip
- Strict ``_validate_sync_links_payload`` in ``webui/validators.py``
- Config-save round-trip through ``POST /api/alerting/config``, including
  automatic ``created_at`` stamping for newly-added entries and preservation
  of previously stored timestamps
"""

import json

import pytest

import webui.app as webapp
from alerting import monitor as alert_monitor
from alerting.normalization import (
    default_state,
    migrate_state,
    normalize_sync_link,
    normalize_sync_links,
)
from tests.conftest import TEST_PASSWORD, do_login, read_config, write_config
from webui.validators import _validate_sync_links_payload


def _minimal_link(**overrides):
    base = {
        "id": "home-to-cloud",
        "name": "Home PBS → Cloud",
        "source_datastore_id": "pbs:home:backup",
        "target_datastore_id": "cloud-ds",
        "schedule": {
            "kind": "daily",
            "timezone": "Europe/Berlin",
            "daily_slots": [{"minute_of_day": 240}],
        },
    }
    base.update(overrides)
    return base


# ── normalize_sync_link ──────────────────────────────────────────────────────

class TestNormalizeSyncLink:
    def test_returns_none_for_non_dict(self):
        assert normalize_sync_link(None) is None
        assert normalize_sync_link("x") is None
        assert normalize_sync_link([]) is None

    def test_returns_none_without_id(self):
        assert normalize_sync_link({"source_datastore_id": "a", "target_datastore_id": "b"}) is None

    def test_returns_none_with_invalid_id_pattern(self):
        assert normalize_sync_link(_minimal_link(id="BadID")) is None
        assert normalize_sync_link(_minimal_link(id="-leading-dash")) is None
        assert normalize_sync_link(_minimal_link(id="has space")) is None
        assert normalize_sync_link(_minimal_link(id="a" * 65)) is None

    def test_returns_none_without_endpoints(self):
        assert normalize_sync_link(_minimal_link(source_datastore_id="")) is None
        assert normalize_sync_link(_minimal_link(target_datastore_id="  ")) is None
        assert normalize_sync_link({"id": "x"}) is None

    def test_fills_defaults(self):
        link = normalize_sync_link(_minimal_link())
        assert link is not None
        assert link["enabled"] is True
        assert link["source_namespace"] == ""
        assert link["target_namespace"] == ""
        assert link["exclude_namespaces"] == []
        assert link["max_depth"] is None
        assert link["sync_mode"] == "all"
        assert link["transfer_last"] is None
        assert link["source_settle_minutes"] == 0
        assert link["push_grace_minutes"] == 90
        assert link["group_filter"] == {"include": [], "exclude": []}
        assert link["alert_on_missing_group"] is True
        assert link["remove_vanished"] is False
        assert link["pbs_sync_job_id"] is None
        assert link["created_at"] is None

    def test_normalizes_namespaces_strip_slashes(self):
        link = normalize_sync_link(_minimal_link(
            source_namespace=" /foo/ ",
            target_namespace="/bar",
            exclude_namespaces=["/local-only/", "", "other", "other"],
        ))
        assert link["source_namespace"] == "foo"
        assert link["target_namespace"] == "bar"
        assert link["exclude_namespaces"] == ["local-only", "other"]

    def test_invalid_sync_mode_falls_back_to_all(self):
        link = normalize_sync_link(_minimal_link(sync_mode="weird"))
        assert link["sync_mode"] == "all"

    def test_invalid_transfer_last_clamped_to_none(self):
        link = normalize_sync_link(_minimal_link(transfer_last=0))
        assert link["transfer_last"] is None
        link = normalize_sync_link(_minimal_link(transfer_last=-3))
        assert link["transfer_last"] is None
        link = normalize_sync_link(_minimal_link(transfer_last=5))
        assert link["transfer_last"] == 5

    def test_invalid_max_depth_clamped_to_none(self):
        link = normalize_sync_link(_minimal_link(max_depth=-1))
        assert link["max_depth"] is None
        link = normalize_sync_link(_minimal_link(max_depth=99))
        assert link["max_depth"] is None
        link = normalize_sync_link(_minimal_link(max_depth=3))
        assert link["max_depth"] == 3

    def test_negative_push_grace_falls_back_to_default(self):
        link = normalize_sync_link(_minimal_link(push_grace_minutes=0))
        assert link["push_grace_minutes"] == 90

    def test_schedule_kind_defaults_to_daily_when_unknown(self):
        link = normalize_sync_link(_minimal_link(schedule={"kind": "weird"}))
        assert link["schedule"]["kind"] == "daily"

    def test_schedule_timezone_fallback_local(self):
        link = normalize_sync_link(_minimal_link(schedule={"kind": "daily", "timezone": ""}))
        assert link["schedule"]["timezone"] == "local"

    def test_group_filter_drops_malformed(self):
        link = normalize_sync_link(_minimal_link(group_filter={
            "include": ["type:vm", "garbage", "regex:^vm/.*", 42],
            "exclude": ["group:ct/105"],
        }))
        assert link["group_filter"] == {
            "include": ["type:vm", "regex:^vm/.*"],
            "exclude": ["group:ct/105"],
        }


class TestNormalizeSyncLinks:
    def test_drops_malformed_entries(self):
        result = normalize_sync_links([
            _minimal_link(id="good-1"),
            None,
            {"id": "BadID"},
            _minimal_link(id="good-2"),
        ])
        assert [link["id"] for link in result] == ["good-1", "good-2"]

    def test_dedupes_ids(self):
        result = normalize_sync_links([
            _minimal_link(id="dupe"),
            _minimal_link(id="dupe", name="shadowed"),
        ])
        assert len(result) == 1
        assert result[0]["name"] == "Home PBS → Cloud"

    def test_returns_empty_for_non_list(self):
        assert normalize_sync_links(None) == []
        assert normalize_sync_links({}) == []


# ── default_state / migrate_state ────────────────────────────────────────────

class TestStateMigration:
    def test_default_state_includes_sync_links(self):
        assert default_state()["sync_links"] == {}

    def test_migrate_state_adds_sync_links_when_missing(self):
        migrated = migrate_state({"version": 2, "datastores": {}})
        assert migrated["sync_links"] == {}

    def test_migrate_state_preserves_existing_sync_links(self):
        raw = {
            "version": 2,
            "datastores": {},
            "sync_links": {
                "home-to-cloud": {
                    "status": "ok",
                    "groups": {},
                },
            },
        }
        migrated = migrate_state(raw)
        assert "home-to-cloud" in migrated["sync_links"]
        assert migrated["sync_links"]["home-to-cloud"]["status"] == "ok"

    def test_migrate_state_drops_non_dict_sync_link_entries(self):
        raw = {
            "version": 2,
            "datastores": {},
            "sync_links": {"a": "nope", "b": {"status": "ok"}},
        }
        migrated = migrate_state(raw)
        assert set(migrated["sync_links"]) == {"b"}


# ── load_config / DEFAULT_CONFIG ─────────────────────────────────────────────

class TestLoadConfig:
    def test_default_config_has_empty_sync_links(self):
        assert alert_monitor.DEFAULT_CONFIG["sync_links"] == []

    def test_load_config_normalizes_sync_links(self, tmp_path, monkeypatch):
        monkeypatch.setattr(alert_monitor, "CONFIG_PATH", tmp_path / "config.json")
        (tmp_path / "config.json").write_text(json.dumps({
            "sync_links": [
                _minimal_link(id="home-to-cloud"),
                {"id": "BadID"},
                None,
            ],
        }))
        cfg = alert_monitor.load_config()
        assert [link["id"] for link in cfg["sync_links"]] == ["home-to-cloud"]
        assert cfg["sync_links"][0]["enabled"] is True


# ── _validate_sync_links_payload (strict) ────────────────────────────────────

class TestValidateSyncLinksPayload:
    def _coerce_int(self, v):
        return alert_monitor.coerce_int(v)

    def test_empty_list_returns_empty(self):
        assert _validate_sync_links_payload([], self._coerce_int) == []

    def test_none_returns_empty(self):
        assert _validate_sync_links_payload(None, self._coerce_int) == []

    def test_non_list_raises(self):
        with pytest.raises(ValueError, match="must be a list"):
            _validate_sync_links_payload("x", self._coerce_int)

    def test_non_dict_entry_raises(self):
        with pytest.raises(ValueError, match=r"sync_links\[0\] must be an object"):
            _validate_sync_links_payload(["bad"], self._coerce_int)

    def test_bad_id_pattern_raises(self):
        with pytest.raises(ValueError, match="id must match"):
            _validate_sync_links_payload(
                [_minimal_link(id="BadID")], self._coerce_int,
            )

    def test_empty_id_raises(self):
        with pytest.raises(ValueError, match="id must be a non-empty string"):
            _validate_sync_links_payload([_minimal_link(id="   ")], self._coerce_int)

    def test_id_too_long_raises(self):
        with pytest.raises(ValueError, match="id must not exceed 64"):
            _validate_sync_links_payload(
                [_minimal_link(id="a" * 65)], self._coerce_int,
            )

    def test_duplicate_id_raises(self):
        with pytest.raises(ValueError, match="duplicates an earlier entry"):
            _validate_sync_links_payload(
                [_minimal_link(id="x"), _minimal_link(id="x")],
                self._coerce_int,
            )

    def test_missing_source_datastore_id_raises(self):
        with pytest.raises(ValueError, match="source_datastore_id must be a non-empty"):
            _validate_sync_links_payload(
                [_minimal_link(source_datastore_id="")], self._coerce_int,
            )

    def test_self_loop_same_datastore_same_namespace_raises(self):
        with pytest.raises(ValueError, match="same datastore \\+ namespace"):
            _validate_sync_links_payload(
                [_minimal_link(
                    source_datastore_id="same",
                    target_datastore_id="same",
                    source_namespace="",
                    target_namespace="",
                )],
                self._coerce_int,
            )

    def test_self_loop_disjoint_namespaces_allowed(self):
        result = _validate_sync_links_payload(
            [_minimal_link(
                source_datastore_id="same",
                target_datastore_id="same",
                source_namespace="hot",
                target_namespace="cold",
            )],
            self._coerce_int,
        )
        assert len(result) == 1

    def test_cycle_at_datastore_level_raises(self):
        with pytest.raises(ValueError, match="form a cycle"):
            _validate_sync_links_payload(
                [
                    _minimal_link(
                        id="a-b",
                        source_datastore_id="a",
                        target_datastore_id="b",
                    ),
                    _minimal_link(
                        id="b-a",
                        source_datastore_id="b",
                        target_datastore_id="a",
                    ),
                ],
                self._coerce_int,
            )

    def test_long_chain_no_cycle(self):
        result = _validate_sync_links_payload(
            [
                _minimal_link(id="a-b", source_datastore_id="a", target_datastore_id="b"),
                _minimal_link(id="b-c", source_datastore_id="b", target_datastore_id="c"),
                _minimal_link(id="c-d", source_datastore_id="c", target_datastore_id="d"),
            ],
            self._coerce_int,
        )
        assert [link["id"] for link in result] == ["a-b", "b-c", "c-d"]

    def test_three_node_cycle_raises(self):
        with pytest.raises(ValueError, match="form a cycle"):
            _validate_sync_links_payload(
                [
                    _minimal_link(id="a-b", source_datastore_id="a", target_datastore_id="b"),
                    _minimal_link(id="b-c", source_datastore_id="b", target_datastore_id="c"),
                    _minimal_link(id="c-a", source_datastore_id="c", target_datastore_id="a"),
                ],
                self._coerce_int,
            )

    def test_namespace_leading_slash_raises(self):
        with pytest.raises(ValueError, match="must not start or end with '/'"):
            _validate_sync_links_payload(
                [_minimal_link(source_namespace="/foo")], self._coerce_int,
            )

    def test_exclude_namespaces_not_list_raises(self):
        with pytest.raises(ValueError, match="exclude_namespaces must be a list"):
            _validate_sync_links_payload(
                [_minimal_link(exclude_namespaces="foo")], self._coerce_int,
            )

    def test_exclude_namespace_with_slash_raises(self):
        with pytest.raises(ValueError, match=r"exclude_namespaces\[0\] must not start"):
            _validate_sync_links_payload(
                [_minimal_link(exclude_namespaces=["/bad"])], self._coerce_int,
            )

    def test_max_depth_out_of_range_raises(self):
        with pytest.raises(ValueError, match="max_depth"):
            _validate_sync_links_payload(
                [_minimal_link(max_depth=99)], self._coerce_int,
            )
        with pytest.raises(ValueError, match="max_depth"):
            _validate_sync_links_payload(
                [_minimal_link(max_depth=-1)], self._coerce_int,
            )

    def test_max_depth_none_allowed(self):
        result = _validate_sync_links_payload(
            [_minimal_link(max_depth=None)], self._coerce_int,
        )
        assert result[0]["max_depth"] is None

    def test_invalid_sync_mode_raises(self):
        with pytest.raises(ValueError, match="sync_mode must be one of"):
            _validate_sync_links_payload(
                [_minimal_link(sync_mode="weird")], self._coerce_int,
            )

    def test_transfer_last_zero_raises(self):
        with pytest.raises(ValueError, match="transfer_last"):
            _validate_sync_links_payload(
                [_minimal_link(transfer_last=0)], self._coerce_int,
            )

    def test_negative_source_settle_minutes_raises(self):
        with pytest.raises(ValueError, match="source_settle_minutes"):
            _validate_sync_links_payload(
                [_minimal_link(source_settle_minutes=-5)], self._coerce_int,
            )

    def test_zero_push_grace_minutes_raises(self):
        with pytest.raises(ValueError, match="push_grace_minutes"):
            _validate_sync_links_payload(
                [_minimal_link(push_grace_minutes=0)], self._coerce_int,
            )

    def test_schedule_not_object_raises(self):
        with pytest.raises(ValueError, match="schedule must be an object"):
            _validate_sync_links_payload(
                [_minimal_link(schedule="daily")], self._coerce_int,
            )

    def test_schedule_unknown_kind_raises(self):
        with pytest.raises(ValueError, match="schedule.kind must be one of"):
            _validate_sync_links_payload(
                [_minimal_link(schedule={"kind": "nope", "timezone": "UTC"})],
                self._coerce_int,
            )

    def test_schedule_daily_requires_slots(self):
        with pytest.raises(ValueError, match="daily_slots must be a non-empty list"):
            _validate_sync_links_payload(
                [_minimal_link(schedule={
                    "kind": "daily", "timezone": "UTC", "daily_slots": [],
                })],
                self._coerce_int,
            )

    def test_schedule_weekly_requires_slots(self):
        with pytest.raises(ValueError, match="weekly_slots must be a non-empty list"):
            _validate_sync_links_payload(
                [_minimal_link(schedule={
                    "kind": "weekly", "timezone": "UTC", "weekly_slots": [],
                })],
                self._coerce_int,
            )

    def test_schedule_weekly_slot_out_of_range_raises(self):
        with pytest.raises(ValueError, match="weekday"):
            _validate_sync_links_payload(
                [_minimal_link(schedule={
                    "kind": "weekly", "timezone": "UTC",
                    "weekly_slots": [{"weekday": 9, "minute_of_day": 120}],
                })],
                self._coerce_int,
            )

    def test_schedule_interval_requires_minutes(self):
        with pytest.raises(ValueError, match="interval_minutes"):
            _validate_sync_links_payload(
                [_minimal_link(schedule={"kind": "interval", "timezone": "UTC"})],
                self._coerce_int,
            )

    def test_schedule_interval_anchor_out_of_range_raises(self):
        with pytest.raises(ValueError, match="interval_anchor_minute"):
            _validate_sync_links_payload(
                [_minimal_link(schedule={
                    "kind": "interval", "timezone": "UTC",
                    "interval_minutes": 60, "interval_anchor_minute": 9999,
                })],
                self._coerce_int,
            )

    def test_schedule_invalid_timezone_raises(self):
        with pytest.raises(ValueError, match="is not a valid IANA zone"):
            _validate_sync_links_payload(
                [_minimal_link(schedule={
                    "kind": "daily", "timezone": "Europe/NotAZone",
                    "daily_slots": [{"minute_of_day": 60}],
                })],
                self._coerce_int,
            )

    def test_schedule_local_timezone_allowed(self):
        result = _validate_sync_links_payload(
            [_minimal_link(schedule={
                "kind": "daily", "timezone": "local",
                "daily_slots": [{"minute_of_day": 60}],
            })],
            self._coerce_int,
        )
        assert result[0]["schedule"]["timezone"] == "local"

    def test_group_filter_invalid_prefix_raises(self):
        with pytest.raises(ValueError, match="must start with 'type:'"):
            _validate_sync_links_payload(
                [_minimal_link(group_filter={"include": ["garbage"], "exclude": []})],
                self._coerce_int,
            )

    def test_group_filter_type_unknown_raises(self):
        with pytest.raises(ValueError, match="'type:' entries must be one of"):
            _validate_sync_links_payload(
                [_minimal_link(group_filter={"include": ["type:weird"], "exclude": []})],
                self._coerce_int,
            )

    def test_group_filter_invalid_regex_raises(self):
        with pytest.raises(ValueError, match="invalid regex"):
            _validate_sync_links_payload(
                [_minimal_link(group_filter={
                    "include": ["regex:[unterminated"], "exclude": [],
                })],
                self._coerce_int,
            )

    def test_group_filter_valid_regex_allowed(self):
        result = _validate_sync_links_payload(
            [_minimal_link(group_filter={
                "include": ["regex:^vm/9.*", "type:vm", "group:ct/105"],
                "exclude": ["regex:^host/.+"],
            })],
            self._coerce_int,
        )
        assert result[0]["group_filter"]["include"] == [
            "regex:^vm/9.*", "type:vm", "group:ct/105",
        ]

    def test_bool_fields_non_bool_raises(self):
        with pytest.raises(ValueError, match="alert_on_missing_group must be a boolean"):
            _validate_sync_links_payload(
                [_minimal_link(alert_on_missing_group="yes")], self._coerce_int,
            )

    def test_preserves_created_at(self):
        result = _validate_sync_links_payload(
            [_minimal_link(created_at="2026-12-06T20:00:00+00:00")],
            self._coerce_int,
        )
        assert result[0]["created_at"] == "2026-12-06T20:00:00+00:00"


# ── Config-save round-trip through POST /api/alerting/config ─────────────────

class TestConfigSaveRoundTrip:
    def _post(self, client, csrf, payload, tmp_path, monkeypatch):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        return client.post(
            "/api/alerting/config",
            json=payload,
            headers={"X-CSRF-Token": csrf},
        )

    def test_save_new_sync_link_stamps_created_at(self, monkeypatch, client_auth, tmp_path):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        write_config(tmp_path, {})
        csrf = do_login(client_auth, TEST_PASSWORD)

        link_payload = _minimal_link(id="home-to-cloud")
        rv = self._post(
            client_auth, csrf, {"sync_links": [link_payload]}, tmp_path, monkeypatch,
        )
        assert rv.status_code == 200, rv.get_json()
        stored = read_config(tmp_path)["sync_links"]
        assert len(stored) == 1
        assert stored[0]["id"] == "home-to-cloud"
        assert stored[0]["created_at"]  # auto-stamped

    def test_save_preserves_existing_created_at(self, monkeypatch, client_auth, tmp_path):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        existing = _minimal_link(id="home-to-cloud")
        existing["created_at"] = "2026-01-01T00:00:00+00:00"
        write_config(tmp_path, {"sync_links": [existing]})
        csrf = do_login(client_auth, TEST_PASSWORD)

        # Re-save the same entry without created_at in the payload.
        new_payload = _minimal_link(id="home-to-cloud", name="Updated Name")
        rv = self._post(
            client_auth, csrf, {"sync_links": [new_payload]}, tmp_path, monkeypatch,
        )
        assert rv.status_code == 200, rv.get_json()
        stored = read_config(tmp_path)["sync_links"]
        assert stored[0]["name"] == "Updated Name"
        assert stored[0]["created_at"] == "2026-01-01T00:00:00+00:00"

    def test_save_rejects_invalid_sync_links_with_400(self, monkeypatch, client_auth, tmp_path):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        write_config(tmp_path, {})
        csrf = do_login(client_auth, TEST_PASSWORD)

        rv = self._post(
            client_auth, csrf,
            {"sync_links": [_minimal_link(id="BadID")]},
            tmp_path, monkeypatch,
        )
        assert rv.status_code == 400
        assert "id must match" in rv.get_json()["error"]
        # config.json must be unchanged.
        assert "sync_links" not in read_config(tmp_path)

    def test_save_rejects_cycle_with_400(self, monkeypatch, client_auth, tmp_path):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        write_config(tmp_path, {})
        csrf = do_login(client_auth, TEST_PASSWORD)

        rv = self._post(
            client_auth, csrf,
            {"sync_links": [
                _minimal_link(id="a-b", source_datastore_id="a", target_datastore_id="b"),
                _minimal_link(id="b-a", source_datastore_id="b", target_datastore_id="a"),
            ]},
            tmp_path, monkeypatch,
        )
        assert rv.status_code == 400
        assert "cycle" in rv.get_json()["error"]

    def test_save_rejects_invalid_regex_with_400(self, monkeypatch, client_auth, tmp_path):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        write_config(tmp_path, {})
        csrf = do_login(client_auth, TEST_PASSWORD)

        rv = self._post(
            client_auth, csrf,
            {"sync_links": [_minimal_link(
                group_filter={"include": ["regex:[unterm"], "exclude": []},
            )]},
            tmp_path, monkeypatch,
        )
        assert rv.status_code == 400
        assert "invalid regex" in rv.get_json()["error"]

    def test_save_rejects_negative_push_grace_minutes_with_400(
        self, monkeypatch, client_auth, tmp_path,
    ):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        write_config(tmp_path, {})
        csrf = do_login(client_auth, TEST_PASSWORD)

        rv = self._post(
            client_auth, csrf,
            {"sync_links": [_minimal_link(push_grace_minutes=0)]},
            tmp_path, monkeypatch,
        )
        assert rv.status_code == 400
        assert "push_grace_minutes" in rv.get_json()["error"]

    def test_save_rejects_missing_daily_slots_with_400(
        self, monkeypatch, client_auth, tmp_path,
    ):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        write_config(tmp_path, {})
        csrf = do_login(client_auth, TEST_PASSWORD)

        rv = self._post(
            client_auth, csrf,
            {"sync_links": [_minimal_link(schedule={
                "kind": "daily", "timezone": "UTC", "daily_slots": [],
            })]},
            tmp_path, monkeypatch,
        )
        assert rv.status_code == 400
        assert "daily_slots" in rv.get_json()["error"]

    def test_save_empty_list_persists_empty_sync_links(
        self, monkeypatch, client_auth, tmp_path,
    ):
        monkeypatch.setattr(webapp, "ALERTING_CONFIG_PATH", tmp_path / "config.json")
        write_config(tmp_path, {})
        csrf = do_login(client_auth, TEST_PASSWORD)

        rv = self._post(
            client_auth, csrf, {"sync_links": []}, tmp_path, monkeypatch,
        )
        assert rv.status_code == 200
        assert read_config(tmp_path)["sync_links"] == []
