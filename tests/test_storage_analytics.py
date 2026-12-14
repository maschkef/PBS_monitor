"""Tests for alerting.storage_analytics and the Web UI autoscaling/forecast APIs."""

import json
import math
from unittest.mock import MagicMock

import pytest

from alerting.storage_analytics import (
    AUTOSCALE_MAX_GB,
    AUTOSCALE_MIN_GB,
    BYTES_PER_GB,
    SECONDS_PER_DAY,
    compute_autoscaling_info,
    compute_storage_forecast,
    resample_uniform_buckets,
)


def _sample(ts, used_gb, total_gb=1400.0):
    used_b = used_gb * BYTES_PER_GB
    avail_b = max(0.0, total_gb * BYTES_PER_GB - used_b)
    pct = round((used_b / (total_gb * BYTES_PER_GB)) * 100.0, 2) if total_gb > 0 else 0.0
    return {
        "ts": int(ts),
        "used_bytes": used_b,
        "available_bytes": avail_b,
        "used_percent": pct,
        "source": "polled",
    }


def _write_state(tmp_path, datastores):
    (tmp_path / "state.json").write_text(
        json.dumps({"version": 1, "datastores": datastores})
    )


# ── compute_autoscaling_info ─────────────────────────────────────────────────


def test_autoscaling_info_returns_none_when_disabled_or_invalid():
    assert compute_autoscaling_info(500, 200 * BYTES_PER_GB, None) is None
    assert compute_autoscaling_info(500, 200 * BYTES_PER_GB, {"enabled": False}) is None
    assert compute_autoscaling_info(
        0, 200 * BYTES_PER_GB, {"enabled": True, "upper_threshold_percent": 80}
    ) is None


def test_autoscaling_info_standard_1400gb_datastore():
    info = compute_autoscaling_info(
        1400,
        1140 * BYTES_PER_GB,
        {
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 90,
        },
    )
    assert info is not None
    assert info["current_size_gb"] == 1400.0
    assert info["current_used_gb"] == 1140.0
    assert info["current_used_percent"] == pytest.approx(81.43, abs=0.01)

    up = info["scale_up"]
    assert up["possible"] is True
    assert up["triggered"] is False
    assert up["trigger_gb"] == 1260.0
    assert up["delta_gb"] == 120.0
    assert up["next_size_gb"] == 1500.0
    assert up["post_scale_percent"] == 84.0
    assert up["next_scale_up_gb"] == 1350.0
    assert up["next_scale_up_headroom_gb"] == 90.0
    assert up["scale_back_down_gb"] == 1050.0
    assert up["hysteresis_warning"] is False

    down = info["scale_down"]
    assert down["possible"] is True
    assert down["triggered"] is False
    assert down["trigger_gb"] == 980.0
    assert down["delta_gb"] == 160.0
    assert down["next_size_gb"] == 1300.0
    assert down["post_scale_percent"] == pytest.approx(75.38, abs=0.01)
    assert down["next_scale_down_gb"] == 910.0
    assert down["scale_back_up_gb"] == 1170.0
    assert down["hysteresis_warning"] is False


def test_autoscaling_info_scale_up_only():
    info = compute_autoscaling_info(
        500,
        350 * BYTES_PER_GB,
        {
            "enabled": True,
            "scale_up_only": True,
            "lower_threshold_percent": 60,
            "upper_threshold_percent": 80,
        },
    )
    assert info["scale_down"] == {"possible": False, "reason": "scale_up_only"}
    assert info["scale_up"]["scale_back_down_gb"] is None
    assert info["scale_up"]["hysteresis_warning"] is False


def test_autoscaling_info_min_and_max_limits():
    min_info = compute_autoscaling_info(
        AUTOSCALE_MIN_GB,
        40 * BYTES_PER_GB,
        {
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 60,
            "upper_threshold_percent": 80,
        },
    )
    assert min_info["scale_down"]["possible"] is False
    assert min_info["scale_down"]["reason"] == "min_reached"
    assert min_info["scale_up"]["possible"] is True

    max_info = compute_autoscaling_info(
        AUTOSCALE_MAX_GB,
        19_000 * BYTES_PER_GB,
        {
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 90,
        },
    )
    assert max_info["scale_up"]["possible"] is False
    assert max_info["scale_up"]["reason"] == "max_reached"
    assert max_info["scale_down"]["possible"] is True


def test_autoscaling_info_detects_hysteresis_oscillation():
    # 500 GB with 75%-85% band: trigger at 425 GB -> 600 GB => 70.83% <= 75%
    info = compute_autoscaling_info(
        500,
        400 * BYTES_PER_GB,
        {
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 75,
            "upper_threshold_percent": 85,
        },
    )
    assert info["scale_up"]["post_scale_percent"] == pytest.approx(70.83, abs=0.01)
    assert info["scale_up"]["hysteresis_warning"] is True
    # Scale down: 375 GB -> 400 GB => 93.75% >= 85%
    assert info["scale_down"]["post_scale_percent"] == 93.75
    assert info["scale_down"]["hysteresis_warning"] is True


def test_autoscaling_info_already_triggered():
    info = compute_autoscaling_info(
        1000,
        920 * BYTES_PER_GB,
        {
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 90,
        },
    )
    assert info["scale_up"]["triggered"] is True
    assert info["scale_up"]["delta_gb"] == -20.0
    # Uses effective_used = max(920, 900) = 920 -> 920 / 1100 = 83.64%
    assert info["scale_up"]["post_scale_percent"] == pytest.approx(83.64, abs=0.01)


# ── compute_storage_forecast ─────────────────────────────────────────────────


def test_forecast_insufficient_data():
    out = compute_storage_forecast({"raw": [], "hourly": [], "sixhour": [], "daily": []})
    assert out["status"] == "insufficient_data"

    t0 = 1_700_000_000
    out_one = compute_storage_forecast({"raw": [_sample(t0, 500)], "hourly": [], "sixhour": [], "daily": []})
    assert out_one["status"] == "insufficient_data"


def test_forecast_custom_basis_excludes_initial_fill_spike():
    base_ts = 1_700_000_000
    daily = []
    # Days 0..9: huge initial fill (+50 GB/day)
    for d in range(10):
        daily.append(_sample(base_ts + d * SECONDS_PER_DAY, 100 + d * 50, total_gb=1500))
    # Days 10..40: steady +2 GB/day growth (from 600 GB to 660 GB)
    for d in range(10, 41):
        daily.append(_sample(base_ts + d * SECONDS_PER_DAY, 600 + (d - 10) * 2, total_gb=1500))

    history = {"raw": [], "hourly": [], "sixhour": [], "daily": daily}

    full_fc = compute_storage_forecast(history, horizon_days=30)
    clean_fc = compute_storage_forecast(
        history,
        fit_from=base_ts + 10 * SECONDS_PER_DAY,
        fit_to=base_ts + 40 * SECONDS_PER_DAY,
        horizon_days=30,
        warn_percent=80,
        crit_percent=90,
    )
    assert full_fc["status"] == "ok"
    assert clean_fc["status"] == "ok"
    # Full range is heavily skewed by the initial fill (~9.8 GB/day vs 2.0 GB/day)
    assert full_fc["regression"]["slope_gb_per_day"] > 8.0
    # Clean basis recovers exact +2 GB/day with R^2 == 1.0
    assert clean_fc["regression"]["slope_gb_per_day"] == pytest.approx(2.0, abs=0.05)
    assert clean_fc["regression"]["r_squared"] == pytest.approx(1.0, abs=0.001)
    assert clean_fc["regression"]["trend"] == "growing"
    # Anchored at day 40 (660 GB), +30d * 2 GB/day = 720 GB
    assert clean_fc["projected_end"]["used_bytes"] == pytest.approx(720 * BYTES_PER_GB, rel=0.01)


def test_forecast_uniform_resampling_neutralizes_raw_tier_density():
    # Days 0..25 in daily tier (+4 GB/day), days 26..29 in high-density raw tier
    # (every 30 min = 48 pts/day), aligned to UTC midnight so each day maps to 1 bucket.
    base_ts = (1_700_000_000 // SECONDS_PER_DAY) * SECONDS_PER_DAY
    daily = [_sample(base_ts + d * SECONDS_PER_DAY, 500 + d * 4) for d in range(26)]
    raw = []
    for d in range(26, 30):
        for slot in range(48):
            ts = base_ts + d * SECONDS_PER_DAY + slot * 1800
            used = 500 + (d + slot / 48.0) * 4
            raw.append(_sample(ts, used))
    history = {"raw": raw, "hourly": [], "sixhour": [], "daily": daily}
    points = daily + raw
    buckets, bucket_s = resample_uniform_buckets(points)
    assert bucket_s == SECONDS_PER_DAY
    assert len(buckets) == 30

    fc = compute_storage_forecast(history, horizon_days=30)
    assert fc["status"] == "ok"
    assert fc["regression"]["slope_gb_per_day"] == pytest.approx(4.0, abs=0.1)


def test_forecast_simulates_future_stepped_autoscaling_up():
    base_ts = 1_700_000_000
    # 20 days growing at +10 GB/day: day 0 = 800 GB, day 20 = 1000 GB on 1200 GB store
    daily = [_sample(base_ts + d * SECONDS_PER_DAY, 800 + d * 10, total_gb=1200) for d in range(21)]
    history = {"raw": [], "hourly": [], "sixhour": [], "daily": daily}

    fc = compute_storage_forecast(
        history,
        horizon_days=45,
        current_size_gb=1200,
        autoscaling={
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 90,
        },
        warn_percent=80,
        crit_percent=90,
    )
    assert fc["status"] == "ok"
    sim = fc["autoscaling_simulation"]
    assert sim is not None and sim["enabled"] is True
    # Current 1000 GB, +10 GB/day:
    # 1200 -> 1300 triggers at 1080 GB (+8 days)
    # 1300 -> 1400 triggers at 1170 GB (+17 days)
    # 1400 -> 1500 triggers at 1260 GB (+26 days)
    # 1500 -> 1600 triggers at 1350 GB (+35 days)
    # 1600 -> 1700 triggers at 1440 GB (+44 days)
    events = sim["events"]
    assert len(events) == 5
    assert events[0]["from_gb"] == 1200.0
    assert events[0]["to_gb"] == 1300.0
    assert events[0]["days_from_now"] == pytest.approx(8.0, abs=0.5)
    assert events[0]["direction"] == "up"
    assert sim["end_size_gb"] == 1700.0
    # Series contains step boundary pairs so SVG renders sharp capacity steps
    step_pts = [p for p in fc["series"] if p["step_boundary"]]
    assert len(step_pts) == len(events) * 2


def test_forecast_simulates_future_autoscaling_down_and_respects_scale_up_only():
    base_ts = 1_700_000_000
    # Shrinking -10 GB/day: day 0 = 1000 GB -> day 20 = 800 GB on 1000 GB store
    daily = [_sample(base_ts + d * SECONDS_PER_DAY, 1000 - d * 10, total_gb=1000) for d in range(21)]
    history = {"raw": [], "hourly": [], "sixhour": [], "daily": daily}

    fc_down = compute_storage_forecast(
        history,
        horizon_days=30,
        current_size_gb=1000,
        autoscaling={
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 90,
        },
    )
    assert fc_down["regression"]["trend"] == "shrinking"
    sim_down = fc_down["autoscaling_simulation"]
    assert len(sim_down["events"]) >= 2
    assert all(e["direction"] == "down" for e in sim_down["events"])
    assert sim_down["end_size_gb"] < 1000.0

    # With scale_up_only=True, no downscale events are simulated
    fc_up_only = compute_storage_forecast(
        history,
        horizon_days=30,
        current_size_gb=1000,
        autoscaling={
            "enabled": True,
            "scale_up_only": True,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 90,
        },
    )
    assert fc_up_only["autoscaling_simulation"]["events"] == []
    assert fc_up_only["autoscaling_simulation"]["end_size_gb"] == 1000.0


def test_forecast_flat_usage_and_guardrail_warnings():
    base_ts = 1_700_000_000
    # Only 3 days of flat data -> short_basis_window & few_samples warnings
    daily = [_sample(base_ts + d * SECONDS_PER_DAY, 500.0, total_gb=1000) for d in range(4)]
    history = {"raw": [], "hourly": [], "sixhour": [], "daily": daily}
    fc = compute_storage_forecast(history, horizon_days=30, warn_percent=80, crit_percent=90)
    assert fc["status"] == "ok"
    assert fc["regression"]["trend"] == "flat"
    assert fc["milestones"]["warn"]["status"] == "not_applicable"
    assert "short_basis_window" in fc["warnings"]
    assert "few_samples" in fc["warnings"]


# ── Flask route integration tests ────────────────────────────────────────────


def test_forecast_route_requires_auth(client_auth):
    resp = client_auth.get("/api/datastores/ds-1/storage-history/forecast")
    assert resp.status_code == 401


def test_forecast_route_validates_query_params(client_logged_in, tmp_path):
    client, _csrf = client_logged_in
    _write_state(tmp_path, {})

    assert client.get("/api/datastores/ds-1/storage-history/forecast?fit_from=1000").status_code == 400
    assert client.get("/api/datastores/ds-1/storage-history/forecast?fit_from=2000&fit_to=1000").status_code == 400
    assert client.get("/api/datastores/ds-1/storage-history/forecast?horizon_days=0").status_code == 400
    assert client.get("/api/datastores/ds-1/storage-history/forecast?horizon_days=99999").status_code == 400
    assert client.get("/api/datastores/ds-1/storage-history/forecast?size_gb=nan").status_code == 400
    assert client.get("/api/datastores/ds-1/storage-history/forecast?autoscale_enabled=maybe").status_code == 400
    assert client.get("/api/datastores/ds-1/storage-history/forecast?autoscale_upper=150").status_code == 400


def test_forecast_route_returns_forecast_and_works_read_only(monkeypatch, client_logged_in, tmp_path):
    import webui.app as webapp

    monkeypatch.setattr(webapp, "WEBUI_READ_ONLY", True)
    client, _csrf = client_logged_in

    base_ts = 1_700_000_000
    daily = [_sample(base_ts + d * SECONDS_PER_DAY, 1000 + d * 10, total_gb=1400) for d in range(15)]
    _write_state(tmp_path, {
        "ds-cloud": {
            "name": "Cloud",
            "storage_history": {"raw": [], "hourly": [], "sixhour": [], "daily": daily},
        }
    })

    url = (
        f"/api/datastores/ds-cloud/storage-history/forecast"
        f"?fit_from={base_ts}&fit_to={base_ts + 14 * SECONDS_PER_DAY}"
        f"&horizon_days=30&autoscale_enabled=1&autoscale_up_only=0"
        f"&autoscale_lower=70&autoscale_upper=90&size_gb=1400"
    )
    resp = client.get(url)
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["status"] == "ok"
    assert body["datastore_id"] == "ds-cloud"
    assert body["regression"]["slope_gb_per_day"] == pytest.approx(10.0, abs=0.1)
    assert body["autoscaling_simulation"]["enabled"] is True
    assert len(body["autoscaling_simulation"]["events"]) >= 1
    assert math.isfinite(body["projected_end"]["used_percent"])


def test_datastores_endpoints_include_autoscaling_projection(monkeypatch, client_logged_in, tmp_path):
    import webui.app as webapp

    client, _csrf = client_logged_in
    _write_state(tmp_path, {})

    cloud_detail = {
        "id": "ds-cloud-1",
        "name": "Cloud Store",
        "size_gb": 1400,
        "created_at": "2026-01-01T00:00:00Z",
        "metrics": {
            "used_bytes": 1_140_000_000_000,
            "available_bytes": 260_000_000_000,
            "used_percent": 81.43,
            "backup_count": 201,
        },
        "gc": {"status": "ok", "last_run": None, "next_scheduled": None},
        "verification": {"status": "ok", "last_run": None, "next_scheduled": None},
        "prune": {},
        "autoscaling": {
            "enabled": True,
            "scale_up_only": False,
            "lower_threshold_percent": 70,
            "upper_threshold_percent": 90,
        },
        "immutable_backup": {"enabled": False, "disable_requested": False},
        "replication": {"enabled": False, "factor": 0, "interval_minutes": 0},
    }
    mock_adapter = MagicMock()
    mock_adapter.fetch_datastores.return_value = [cloud_detail]
    mock_adapter.fetch_rescale_log.return_value = []
    mock_adapter.fetch_backup_inventory.return_value = {"summary": {}, "groups": []}

    monkeypatch.setattr(webapp, "_build_adapters", lambda cfg: ({"default": mock_adapter}, {}))
    monkeypatch.setattr(webapp, "_source_meta", lambda cfg, sid: ("remote_backups", {}))

    for path in ("/api/datastores", "/api/datastores/metrics"):
        resp = client.get(path)
        assert resp.status_code == 200, f"{path}: {resp.get_data(as_text=True)}"
        items = resp.get_json()
        assert len(items) == 1
        proj = items[0]["autoscaling"]["projection"]
        assert proj is not None
        assert proj["scale_up"]["trigger_gb"] == 1260.0
        assert proj["scale_down"]["trigger_gb"] == 980.0
        assert items[0]["size_gb"] == 1400
