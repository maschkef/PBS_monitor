"""Pure storage analytics: remote-backups.com autoscaling projections and
storage-usage forecasting.

Stateless and standard-library-only so both the Web UI (webui/app.py) and,
optionally in the future, the alerting daemon (alerting/monitor.py) can share
the exact same calculations without external dependencies.
"""

from __future__ import annotations

import math
from statistics import median

BYTES_PER_GB = 1_000_000_000  # SI decimal GB, matching remote-backups.com and format_bytes()
SECONDS_PER_DAY = 86_400

# remote-backups.com documented autoscaling constraints
AUTOSCALE_STEP_GB = 100
AUTOSCALE_MIN_GB = 100
AUTOSCALE_MAX_GB = 20_000

FORECAST_MIN_HORIZON_DAYS = 1
FORECAST_MAX_HORIZON_DAYS = 1825  # 5 years
FORECAST_MAX_ETA_DAYS = 1825  # cap ETA milestones at 5 years
FORECAST_FLAT_THRESHOLD_BYTES_PER_DAY = 50_000_000  # 0.05 GB/day

# Coarsest -> finest so finer tiers win when deduplicating identical timestamps.
_HISTORY_TIERS_COARSE_TO_FINE = ("daily", "sixhour", "hourly", "raw")


def _to_float(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def compute_autoscaling_info(
    size_gb,
    used_bytes,
    autoscaling: dict | None,
    *,
    step_gb: int = AUTOSCALE_STEP_GB,
    min_gb: int = AUTOSCALE_MIN_GB,
    max_gb: int = AUTOSCALE_MAX_GB,
) -> dict | None:
    """Calculate scale-up/scale-down triggers and post-step simulation details.

    Returns ``None`` when autoscaling is disabled or inputs are incomplete.
    All GB figures use SI decimal gigabytes (1 GB = 10^9 bytes), matching the
    remote-backups.com Monitoring API.
    """
    if not isinstance(autoscaling, dict) or not autoscaling.get("enabled"):
        return None

    size = _to_float(size_gb)
    if size is None or size <= 0:
        return None

    used_b = _to_float(used_bytes)
    if used_b is None or used_b < 0:
        used_b = 0.0
    used_gb = used_b / BYTES_PER_GB

    upper_pct = _to_float(
        autoscaling.get(
            "upper_threshold_percent",
            autoscaling.get("upper_threshold"),
        )
    )
    lower_pct = _to_float(
        autoscaling.get(
            "lower_threshold_percent",
            autoscaling.get("lower_threshold"),
        )
    )
    if upper_pct is None or not (0 < upper_pct <= 100):
        return None
    if lower_pct is None or not (0 <= lower_pct < 100):
        lower_pct = 0.0

    scale_up_only = bool(autoscaling.get("scale_up_only", False))
    current_used_pct = round((used_gb / size) * 100.0, 2)

    # ── Scale-up scenario ────────────────────────────────────────────────────
    if size >= max_gb:
        scale_up: dict = {
            "possible": False,
            "reason": "max_reached",
            "max_gb": max_gb,
        }
    else:
        trigger_gb = round(size * (upper_pct / 100.0), 2)
        trigger_bytes = round(trigger_gb * BYTES_PER_GB)
        delta_gb = round(trigger_gb - used_gb, 2)
        triggered = used_gb >= trigger_gb
        next_size_gb = min(float(max_gb), size + step_gb)
        effective_used_gb = max(used_gb, trigger_gb)
        post_scale_percent = round((effective_used_gb / next_size_gb) * 100.0, 2)
        next_scale_up_gb = (
            round(next_size_gb * (upper_pct / 100.0), 2)
            if next_size_gb < max_gb
            else None
        )
        next_scale_up_headroom_gb = (
            round(next_scale_up_gb - effective_used_gb, 2)
            if next_scale_up_gb is not None
            else None
        )
        scale_back_down_gb = (
            round(next_size_gb * (lower_pct / 100.0), 2)
            if (not scale_up_only and lower_pct > 0 and next_size_gb > min_gb)
            else None
        )
        hysteresis_warning = bool(
            not scale_up_only and lower_pct > 0 and post_scale_percent <= lower_pct
        )
        scale_up = {
            "possible": True,
            "threshold_percent": upper_pct,
            "trigger_gb": trigger_gb,
            "trigger_bytes": trigger_bytes,
            "delta_gb": delta_gb,
            "delta_bytes": round(delta_gb * BYTES_PER_GB),
            "triggered": triggered,
            "next_size_gb": next_size_gb,
            "post_scale_percent": post_scale_percent,
            "next_scale_up_gb": next_scale_up_gb,
            "next_scale_up_headroom_gb": next_scale_up_headroom_gb,
            "scale_back_down_gb": scale_back_down_gb,
            "hysteresis_warning": hysteresis_warning,
        }

    # ── Scale-down scenario ──────────────────────────────────────────────────
    if scale_up_only:
        scale_down: dict = {
            "possible": False,
            "reason": "scale_up_only",
        }
    elif lower_pct <= 0:
        scale_down = {
            "possible": False,
            "reason": "no_lower_threshold",
        }
    elif size <= min_gb:
        scale_down = {
            "possible": False,
            "reason": "min_reached",
            "min_gb": min_gb,
        }
    else:
        trigger_gb = round(size * (lower_pct / 100.0), 2)
        trigger_bytes = round(trigger_gb * BYTES_PER_GB)
        delta_gb = round(used_gb - trigger_gb, 2)
        triggered = used_gb <= trigger_gb
        next_size_gb = max(float(min_gb), size - step_gb)
        effective_used_gb = min(used_gb, trigger_gb)
        post_scale_percent = round((effective_used_gb / next_size_gb) * 100.0, 2)
        next_scale_down_gb = (
            round(next_size_gb * (lower_pct / 100.0), 2)
            if next_size_gb > min_gb
            else None
        )
        scale_back_up_gb = (
            round(next_size_gb * (upper_pct / 100.0), 2)
            if next_size_gb < max_gb
            else None
        )
        hysteresis_warning = bool(post_scale_percent >= upper_pct)
        scale_down = {
            "possible": True,
            "threshold_percent": lower_pct,
            "trigger_gb": trigger_gb,
            "trigger_bytes": trigger_bytes,
            "delta_gb": delta_gb,
            "delta_bytes": round(delta_gb * BYTES_PER_GB),
            "triggered": triggered,
            "next_size_gb": next_size_gb,
            "post_scale_percent": post_scale_percent,
            "next_scale_down_gb": next_scale_down_gb,
            "scale_back_up_gb": scale_back_up_gb,
            "hysteresis_warning": hysteresis_warning,
        }

    return {
        "step_gb": step_gb,
        "min_gb": min_gb,
        "max_gb": max_gb,
        "current_size_gb": size,
        "current_used_gb": round(used_gb, 2),
        "current_used_percent": current_used_pct,
        "upper_threshold": upper_pct,
        "lower_threshold": lower_pct,
        "scale_up_only": scale_up_only,
        "scale_up": scale_up,
        "scale_down": scale_down,
    }


def collect_history_points(
    history: dict | None,
    *,
    start_ts: int | None = None,
    end_ts: int | None = None,
) -> list[dict]:
    """Merge all four storage-history tiers into an ascending timestamp list.

    Finer tiers overwrite coarser tiers on identical timestamps. Points without
    a valid integer timestamp or finite ``used_bytes`` are skipped.
    """
    if not isinstance(history, dict):
        return []
    deduped: dict[int, dict] = {}
    for tier in _HISTORY_TIERS_COARSE_TO_FINE:
        entries = history.get(tier)
        if not isinstance(entries, list):
            continue
        for point in entries:
            if not isinstance(point, dict):
                continue
            ts = point.get("ts")
            if not isinstance(ts, int) or isinstance(ts, bool) or ts <= 0:
                continue
            if start_ts is not None and ts < start_ts:
                continue
            if end_ts is not None and ts > end_ts:
                continue
            used_b = _to_float(point.get("used_bytes"))
            if used_b is None or used_b < 0:
                continue
            avail_b = _to_float(point.get("available_bytes"))
            used_pct = _to_float(point.get("used_percent"))
            deduped[ts] = {
                "ts": ts,
                "used_bytes": used_b,
                "available_bytes": avail_b if (avail_b is not None and avail_b >= 0) else None,
                "used_percent": used_pct,
            }
    return [deduped[k] for k in sorted(deduped)]


def resample_uniform_buckets(points: list[dict]) -> tuple[list[tuple[float, float]], int]:
    """Aggregate irregular multi-tier samples into uniform time-bucket medians.

    This prevents the high-density ``raw`` tier (48 pts/day) from dominating
    longer basis windows that also include ``hourly``/``sixhour``/``daily``
    tiers, while smoothing transient backup/GC spikes.
    """
    if len(points) < 2:
        return [(float(p["ts"]), float(p["used_bytes"])) for p in points], 0

    span_s = points[-1]["ts"] - points[0]["ts"]
    candidates: list[int] = []
    if span_s >= 14 * SECONDS_PER_DAY:
        candidates = [SECONDS_PER_DAY, 6 * 3600, 3600, 0]
    elif span_s >= 3 * SECONDS_PER_DAY:
        candidates = [6 * 3600, 3600, 0]
    elif span_s >= 6 * 3600:
        candidates = [3600, 0]
    else:
        candidates = [0]

    for bucket_s in candidates:
        if bucket_s == 0:
            return [(float(p["ts"]), float(p["used_bytes"])) for p in points], 0
        buckets: dict[int, list[tuple[float, float]]] = {}
        for p in points:
            b_idx = p["ts"] // bucket_s
            buckets.setdefault(b_idx, []).append((float(p["ts"]), float(p["used_bytes"])))
        aggregated = [
            (
                float(median(t for t, _ in items)),
                float(median(y for _, y in items)),
            )
            for _, items in sorted(buckets.items())
        ]
        if len(aggregated) >= 3 or len(points) < 3:
            return aggregated, bucket_s

    return [(float(p["ts"]), float(p["used_bytes"])) for p in points], 0


def _ordinary_least_squares(samples: list[tuple[float, float]]) -> tuple[float, float, float | None]:
    """Fit ``y = y0 + slope * (t - t0)`` via OLS.

    Returns ``(slope_per_second, y0_at_t0, r_squared)``.
    """
    n = len(samples)
    if n < 2:
        y0 = samples[0][1] if n == 1 else 0.0
        return 0.0, y0, None

    t0 = samples[0][0]
    xs = [t - t0 for t, _ in samples]
    ys = [y for _, y in samples]
    x_mean = sum(xs) / n
    y_mean = sum(ys) / n

    sxx = sum((x - x_mean) ** 2 for x in xs)
    if sxx <= 0:
        return 0.0, y_mean, None

    sxy = sum((x - x_mean) * (y - y_mean) for x, y in zip(xs, ys))
    slope = sxy / sxx
    y0 = y_mean - slope * x_mean

    ss_tot = sum((y - y_mean) ** 2 for y in ys)
    if ss_tot <= 0:
        r_squared: float | None = 1.0 if abs(slope) == 0 else None
    else:
        ss_res = sum((y - (y0 + slope * x)) ** 2 for x, y in zip(xs, ys))
        r_squared = max(0.0, min(1.0, 1.0 - (ss_res / ss_tot)))
    return slope, y0, r_squared


def simulate_autoscaling_forecast(
    anchor_ts: int,
    anchor_used_bytes: float,
    slope_bps: float,
    horizon_end_ts: int,
    size_gb: float,
    autoscaling: dict,
    *,
    step_gb: int = AUTOSCALE_STEP_GB,
    min_gb: int = AUTOSCALE_MIN_GB,
    max_gb: int = AUTOSCALE_MAX_GB,
    max_eta_days: int = FORECAST_MAX_ETA_DAYS,
) -> dict:
    """Simulate future stepped capacity and sawtooth usage % for autoscaling datastores.

    Steps ``size_gb`` by ``±step_gb`` analytically whenever the projected linear
    ``used_bytes(t)`` trajectory crosses the configured upper/lower thresholds.
    """
    upper_pct = _to_float(
        autoscaling.get("upper_threshold_percent", autoscaling.get("upper_threshold"))
    ) or 80.0
    lower_pct = _to_float(
        autoscaling.get("lower_threshold_percent", autoscaling.get("lower_threshold"))
    ) or 0.0
    scale_up_only = bool(autoscaling.get("scale_up_only", False))

    cur_size = float(size_gb)
    events: list[dict] = []
    next_event_beyond: dict | None = None
    max_eta_ts = anchor_ts + max_eta_days * SECONDS_PER_DAY
    flat_bps = FORECAST_FLAT_THRESHOLD_BYTES_PER_DAY / SECONDS_PER_DAY

    def _used_at(t: float) -> float:
        return max(0.0, anchor_used_bytes + slope_bps * (t - anchor_ts))

    if slope_bps > flat_bps:
        steps = 0
        while cur_size < max_gb and steps < 250:
            steps += 1
            trigger_bytes = cur_size * (upper_pct / 100.0) * BYTES_PER_GB
            if anchor_used_bytes >= trigger_bytes and steps == 1:
                t_hit = float(anchor_ts)
            else:
                t_hit = anchor_ts + (trigger_bytes - anchor_used_bytes) / slope_bps
            t_ev = max(anchor_ts, round(t_hit))
            next_size = min(float(max_gb), cur_size + step_gb)
            used_at_ev = max(_used_at(t_ev), trigger_bytes)
            post_pct = round((used_at_ev / (next_size * BYTES_PER_GB)) * 100.0, 2)
            ev = {
                "ts": t_ev,
                "days_from_now": round((t_ev - anchor_ts) / SECONDS_PER_DAY, 1),
                "from_gb": round(cur_size, 2),
                "to_gb": round(next_size, 2),
                "direction": "up",
                "used_bytes": round(used_at_ev),
                "post_percent": post_pct,
                "hysteresis_warning": bool(
                    not scale_up_only and lower_pct > 0 and post_pct <= lower_pct
                ),
            }
            if t_ev > horizon_end_ts:
                if t_ev <= max_eta_ts and next_event_beyond is None:
                    next_event_beyond = ev
                break
            events.append(ev)
            cur_size = next_size
    elif slope_bps < -flat_bps and not scale_up_only and lower_pct > 0:
        steps = 0
        while cur_size > min_gb and steps < 250:
            steps += 1
            trigger_bytes = cur_size * (lower_pct / 100.0) * BYTES_PER_GB
            if anchor_used_bytes <= trigger_bytes and steps == 1:
                t_hit = float(anchor_ts)
            else:
                t_hit = anchor_ts + (trigger_bytes - anchor_used_bytes) / slope_bps
            t_ev = max(anchor_ts, round(t_hit))
            next_size = max(float(min_gb), cur_size - step_gb)
            used_at_ev = max(0.0, min(_used_at(t_ev), trigger_bytes))
            post_pct = round((used_at_ev / (next_size * BYTES_PER_GB)) * 100.0, 2)
            ev = {
                "ts": t_ev,
                "days_from_now": round((t_ev - anchor_ts) / SECONDS_PER_DAY, 1),
                "from_gb": round(cur_size, 2),
                "to_gb": round(next_size, 2),
                "direction": "down",
                "used_bytes": round(used_at_ev),
                "post_percent": post_pct,
                "hysteresis_warning": bool(post_pct >= upper_pct),
            }
            if t_ev > horizon_end_ts:
                if t_ev <= max_eta_ts and next_event_beyond is None:
                    next_event_beyond = ev
                break
            events.append(ev)
            cur_size = next_size
            if used_at_ev <= 0:
                break

    # Build chart-ready piecewise series with crisp step vertices at each rescale event.
    span = max(1, horizon_end_ts - anchor_ts)
    sample_count = 32
    grid_ts = sorted(
        {
            anchor_ts,
            horizon_end_ts,
            *(
                anchor_ts + round(span * i / sample_count)
                for i in range(1, sample_count)
            ),
        }
    )

    events_by_ts: dict[int, list[dict]] = {}
    for ev in events:
        events_by_ts.setdefault(ev["ts"], []).append(ev)

    all_ts = sorted(set(grid_ts) | set(events_by_ts.keys()))
    active_size_gb = float(size_gb)
    series: list[dict] = []

    def _point(ts_val: int, cap_gb: float, is_step: bool = False) -> dict:
        used_b = _used_at(ts_val)
        cap_b = cap_gb * BYTES_PER_GB
        pct = round((used_b / cap_b) * 100.0, 2) if cap_b > 0 else 0.0
        return {
            "ts": ts_val,
            "used_bytes": round(used_b),
            "total_bytes": round(cap_b),
            "used_percent": pct,
            "step_boundary": is_step,
        }

    for ts_val in all_ts:
        ev_list = events_by_ts.get(ts_val)
        if ev_list:
            # Vertex immediately before the step (previous capacity)
            series.append(_point(ts_val, active_size_gb, is_step=True))
            active_size_gb = float(ev_list[-1]["to_gb"])
            # Vertex immediately after the step (new capacity)
            series.append(_point(ts_val, active_size_gb, is_step=True))
        else:
            series.append(_point(ts_val, active_size_gb, is_step=False))

    next_event = events[0] if events else next_event_beyond
    return {
        "enabled": True,
        "events": events,
        "next_event": next_event,
        "end_size_gb": round(active_size_gb, 2),
        "series": series,
    }


def _compute_threshold_milestone(
    anchor_ts: int,
    anchor_used_bytes: float,
    slope_bps: float,
    total_bytes: float,
    threshold_percent: float | None,
    *,
    max_eta_days: int = FORECAST_MAX_ETA_DAYS,
) -> dict | None:
    if threshold_percent is None or threshold_percent <= 0 or total_bytes <= 0:
        return None
    target_bytes = total_bytes * (threshold_percent / 100.0)
    flat_bps = FORECAST_FLAT_THRESHOLD_BYTES_PER_DAY / SECONDS_PER_DAY
    base = {
        "threshold_percent": threshold_percent,
        "threshold_bytes": round(target_bytes),
    }
    if anchor_used_bytes >= target_bytes:
        return {**base, "status": "reached", "eta_ts": anchor_ts, "eta_days": 0.0}
    if slope_bps <= flat_bps:
        return {**base, "status": "not_applicable", "eta_ts": None, "eta_days": None}

    eta_seconds = (target_bytes - anchor_used_bytes) / slope_bps
    eta_days = eta_seconds / SECONDS_PER_DAY
    if eta_days > max_eta_days:
        return {**base, "status": "beyond_cap", "eta_ts": None, "eta_days": None}

    return {
        **base,
        "status": "projected",
        "eta_ts": round(anchor_ts + eta_seconds),
        "eta_days": round(eta_days, 1),
    }


def compute_storage_forecast(
    history: dict | None,
    *,
    fit_from: int | None = None,
    fit_to: int | None = None,
    horizon_days: int = 30,
    current_total_bytes: float | None = None,
    current_size_gb: float | None = None,
    autoscaling: dict | None = None,
    warn_percent: float | None = None,
    crit_percent: float | None = None,
) -> dict:
    """Compute a linear storage-usage forecast from a selectable basis window.

    Uses ``used_bytes`` (not ``used_percent``) for regression so capacity
    rescales do not distort the growth trend, aggregates multi-tier history into
    uniform time-bucket medians, anchors the projection at the latest observed
    sample, and simulates future stepped autoscaling when enabled.
    """
    all_points = collect_history_points(history)
    if len(all_points) < 2:
        return {
            "status": "insufficient_data",
            "reason": "need_at_least_two_points",
            "message": "At least 2 storage history samples are required to compute a forecast.",
            "horizon_days": horizon_days,
            "available_oldest_ts": all_points[0]["ts"] if all_points else None,
            "available_newest_ts": all_points[-1]["ts"] if all_points else None,
        }

    avail_oldest = all_points[0]["ts"]
    avail_newest = all_points[-1]["ts"]

    eff_fit_from = fit_from if fit_from is not None else avail_oldest
    eff_fit_to = fit_to if fit_to is not None else avail_newest
    fit_points = [p for p in all_points if eff_fit_from <= p["ts"] <= eff_fit_to]

    if len(fit_points) < 2:
        return {
            "status": "insufficient_data",
            "reason": "too_few_points_in_basis",
            "message": "Select a wider basis range — at least 2 samples are required in the chosen window.",
            "horizon_days": horizon_days,
            "basis": {
                "requested_from": eff_fit_from,
                "requested_to": eff_fit_to,
                "raw_point_count": len(fit_points),
            },
            "available_oldest_ts": avail_oldest,
            "available_newest_ts": avail_newest,
        }

    basis_span_s = fit_points[-1]["ts"] - fit_points[0]["ts"]
    if basis_span_s <= 0:
        return {
            "status": "insufficient_data",
            "reason": "zero_span",
            "message": "The selected basis range has zero time span.",
            "horizon_days": horizon_days,
            "available_oldest_ts": avail_oldest,
            "available_newest_ts": avail_newest,
        }

    samples, bucket_seconds = resample_uniform_buckets(fit_points)
    slope_bps, y0, r_squared = _ordinary_least_squares(samples)
    slope_bytes_per_day = slope_bps * SECONDS_PER_DAY

    if slope_bytes_per_day > FORECAST_FLAT_THRESHOLD_BYTES_PER_DAY:
        trend = "growing"
    elif slope_bytes_per_day < -FORECAST_FLAT_THRESHOLD_BYTES_PER_DAY:
        trend = "shrinking"
    else:
        trend = "flat"

    # Regression line across the chosen basis window for visual fit verification.
    t0 = samples[0][0]
    fit_start_ts = int(fit_points[0]["ts"])
    fit_end_ts = int(fit_points[-1]["ts"])
    fit_line = [
        {
            "ts": fit_start_ts,
            "used_bytes": round(max(0.0, y0 + slope_bps * (fit_start_ts - t0))),
        },
        {
            "ts": fit_end_ts,
            "used_bytes": round(max(0.0, y0 + slope_bps * (fit_end_ts - t0))),
        },
    ]

    latest = all_points[-1]
    anchor_ts = int(latest["ts"])
    anchor_used_bytes = float(latest["used_bytes"])
    horizon_end_ts = anchor_ts + int(horizon_days) * SECONDS_PER_DAY

    # Determine effective capacity (prefer explicit live total/size_gb, fallback to latest sample).
    latest_total = None
    if latest.get("available_bytes") is not None:
        latest_total = float(latest["used_bytes"]) + float(latest["available_bytes"])

    eff_size_gb = _to_float(current_size_gb)
    eff_total_bytes = _to_float(current_total_bytes)
    if eff_total_bytes is None or eff_total_bytes <= 0:
        if eff_size_gb is not None and eff_size_gb > 0:
            eff_total_bytes = eff_size_gb * BYTES_PER_GB
        elif latest_total is not None and latest_total > 0:
            eff_total_bytes = latest_total
        else:
            eff_total_bytes = 0.0
    if (eff_size_gb is None or eff_size_gb <= 0) and eff_total_bytes > 0:
        eff_size_gb = eff_total_bytes / BYTES_PER_GB

    autoscale_active = bool(
        isinstance(autoscaling, dict)
        and autoscaling.get("enabled")
        and eff_size_gb is not None
        and eff_size_gb > 0
    )

    if autoscale_active:
        sim = simulate_autoscaling_forecast(
            anchor_ts,
            anchor_used_bytes,
            slope_bps,
            horizon_end_ts,
            eff_size_gb,
            autoscaling,
        )
        forecast_series = sim["series"]
        autoscaling_sim: dict | None = {
            "enabled": True,
            "start_size_gb": round(eff_size_gb, 2),
            "end_size_gb": sim["end_size_gb"],
            "step_gb": AUTOSCALE_STEP_GB,
            "events": sim["events"],
            "next_event": sim["next_event"],
        }
    else:
        autoscaling_sim = None
        span = max(1, horizon_end_ts - anchor_ts)
        sample_count = 24
        forecast_series = []
        for i in range(sample_count + 1):
            ts_val = anchor_ts + round(span * i / sample_count)
            used_b = max(0.0, anchor_used_bytes + slope_bps * (ts_val - anchor_ts))
            pct = round((used_b / eff_total_bytes) * 100.0, 2) if eff_total_bytes > 0 else 0.0
            forecast_series.append({
                "ts": ts_val,
                "used_bytes": round(used_b),
                "total_bytes": round(eff_total_bytes),
                "used_percent": pct,
                "step_boundary": False,
            })

    end_point = forecast_series[-1]

    milestones = {
        "warn": _compute_threshold_milestone(
            anchor_ts, anchor_used_bytes, slope_bps, eff_total_bytes, _to_float(warn_percent)
        ),
        "crit": _compute_threshold_milestone(
            anchor_ts, anchor_used_bytes, slope_bps, eff_total_bytes, _to_float(crit_percent)
        ),
        "full": _compute_threshold_milestone(
            anchor_ts, anchor_used_bytes, slope_bps, eff_total_bytes, 100.0
        ),
    }

    # Guardrail warnings so users know when a forecast is noisy or short-lived.
    warnings: list[str] = []
    basis_days = basis_span_s / SECONDS_PER_DAY
    if basis_days < 7.0:
        warnings.append("short_basis_window")
    if len(samples) < 5:
        warnings.append("few_samples")
    if r_squared is not None and r_squared < 0.5 and trend != "flat":
        warnings.append("low_r_squared")

    return {
        "status": "ok",
        "horizon_days": int(horizon_days),
        "anchor_ts": anchor_ts,
        "anchor_used_bytes": round(anchor_used_bytes),
        "horizon_end_ts": horizon_end_ts,
        "available_oldest_ts": avail_oldest,
        "available_newest_ts": avail_newest,
        "basis": {
            "from_ts": fit_start_ts,
            "to_ts": fit_end_ts,
            "span_days": round(basis_days, 1),
            "raw_point_count": len(fit_points),
            "bucket_point_count": len(samples),
            "bucket_seconds": bucket_seconds,
        },
        "regression": {
            "trend": trend,
            "slope_bytes_per_day": round(slope_bytes_per_day, 2),
            "slope_gb_per_day": round(slope_bytes_per_day / BYTES_PER_GB, 3),
            "slope_gb_per_month": round((slope_bytes_per_day * 30.0) / BYTES_PER_GB, 2),
            "r_squared": round(r_squared, 4) if r_squared is not None else None,
        },
        "fit_line": fit_line,
        "series": forecast_series,
        "projected_end": {
            "ts": end_point["ts"],
            "used_bytes": end_point["used_bytes"],
            "total_bytes": end_point["total_bytes"],
            "used_percent": end_point["used_percent"],
        },
        "milestones": milestones,
        "autoscaling_simulation": autoscaling_sim,
        "warnings": warnings,
    }
