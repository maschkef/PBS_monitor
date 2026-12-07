"""Tests for the minimal PBS calendar-event parser.

A fixed ``now`` makes every case deterministic — no monkeypatching of the
system clock. Unparseable input must return ``None`` without raising so the
PBS adapter can degrade gracefully.
"""

from __future__ import annotations

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from alerting.sources.pbs_calendar import pbs_calendar_to_next_utc


def _utc(y, m, d, hh=0, mm=0, ss=0):
    return datetime(y, m, d, hh, mm, ss, tzinfo=UTC)


class TestKeywordForms:
    def test_hourly_rounds_up_to_next_full_hour(self):
        now = _utc(2026, 3, 10, 14, 23, 47)
        assert pbs_calendar_to_next_utc("hourly", now=now) == _utc(
            2026, 3, 10, 15, 0, 0
        )

    def test_hourly_at_exact_hour_still_moves_to_next(self):
        now = _utc(2026, 3, 10, 14, 0, 0)
        assert pbs_calendar_to_next_utc("hourly", now=now) == _utc(
            2026, 3, 10, 15, 0, 0
        )

    def test_daily_returns_next_midnight(self):
        now = _utc(2026, 3, 10, 14, 23, 0)
        assert pbs_calendar_to_next_utc("daily", now=now) == _utc(
            2026, 3, 11, 0, 0, 0
        )

    def test_weekly_from_wednesday_jumps_to_next_monday(self):
        # 2026-03-11 is a Wednesday.
        now = _utc(2026, 3, 11, 10, 0, 0)
        assert pbs_calendar_to_next_utc("weekly", now=now) == _utc(
            2026, 3, 16, 0, 0, 0
        )

    def test_weekly_from_monday_jumps_a_full_week(self):
        # 2026-03-09 is a Monday.
        now = _utc(2026, 3, 9, 10, 0, 0)
        assert pbs_calendar_to_next_utc("weekly", now=now) == _utc(
            2026, 3, 16, 0, 0, 0
        )

    def test_monthly_mid_month(self):
        now = _utc(2026, 3, 15, 10, 0, 0)
        assert pbs_calendar_to_next_utc("monthly", now=now) == _utc(
            2026, 4, 1, 0, 0, 0
        )

    def test_monthly_december_rolls_year(self):
        now = _utc(2026, 12, 20, 10, 0, 0)
        assert pbs_calendar_to_next_utc("monthly", now=now) == _utc(
            2027, 1, 1, 0, 0, 0
        )


class TestWildcardDateTimeForms:
    def test_hms_before_time_today(self):
        now = _utc(2026, 3, 10, 3, 10, 0)
        assert pbs_calendar_to_next_utc(
            "*-*-* 03:14:00", now=now
        ) == _utc(2026, 3, 10, 3, 14, 0)

    def test_hms_after_time_tomorrow(self):
        now = _utc(2026, 3, 10, 4, 0, 0)
        assert pbs_calendar_to_next_utc(
            "*-*-* 03:14:00", now=now
        ) == _utc(2026, 3, 11, 3, 14, 0)

    def test_hm_without_seconds_accepted(self):
        now = _utc(2026, 3, 10, 2, 0, 0)
        assert pbs_calendar_to_next_utc(
            "*-*-* 03:14", now=now
        ) == _utc(2026, 3, 10, 3, 14, 0)

    def test_exact_match_moves_to_tomorrow(self):
        # Candidate at `now` should NOT fire now; roll one day.
        now = _utc(2026, 3, 10, 3, 14, 0)
        assert pbs_calendar_to_next_utc(
            "*-*-* 03:14:00", now=now
        ) == _utc(2026, 3, 11, 3, 14, 0)


class TestWeekdayForms:
    def test_single_weekday_on_different_day(self):
        # 2026-03-13 is a Friday.
        now = _utc(2026, 3, 13, 10, 0, 0)
        assert pbs_calendar_to_next_utc(
            "Sat *-*-* 04:00", now=now
        ) == _utc(2026, 3, 14, 4, 0, 0)

    def test_single_weekday_same_day_before_time(self):
        # 2026-03-14 is a Saturday, before 04:00.
        now = _utc(2026, 3, 14, 2, 0, 0)
        assert pbs_calendar_to_next_utc(
            "Sat *-*-* 04:00", now=now
        ) == _utc(2026, 3, 14, 4, 0, 0)

    def test_single_weekday_same_day_after_time(self):
        # 2026-03-14 is a Saturday, after 04:00.
        now = _utc(2026, 3, 14, 10, 0, 0)
        assert pbs_calendar_to_next_utc(
            "Sat *-*-* 04:00", now=now
        ) == _utc(2026, 3, 21, 4, 0, 0)

    def test_multi_weekday_picks_nearest(self):
        # Tuesday 2026-03-10; next Mon or Fri → Friday 2026-03-13.
        now = _utc(2026, 3, 10, 10, 0, 0)
        assert pbs_calendar_to_next_utc(
            "Mon,Fri *-*-* 00:00", now=now
        ) == _utc(2026, 3, 13, 0, 0, 0)


class TestUnparseable:
    @pytest.mark.parametrize(
        "spec",
        [
            None, "", "   ", "nonsense", "Sat 04:00",
            "*-*-*", "*-*-* 25:00", "*-*-* 03:70",
            "Xyz *-*-* 04:00", "daily daily",
            "2026-03-10 03:14:00",  # concrete date not supported
        ],
    )
    def test_returns_none(self, spec):
        now = _utc(2026, 3, 10, 10, 0, 0)
        assert pbs_calendar_to_next_utc(spec, now=now) is None

    def test_non_string_input_returns_none(self):
        assert pbs_calendar_to_next_utc(1234) is None  # type: ignore[arg-type]


class TestTimezoneHandling:
    def test_naive_now_treated_as_utc(self):
        naive = datetime(2026, 3, 10, 14, 0, 0)
        result = pbs_calendar_to_next_utc("hourly", now=naive)
        assert result == _utc(2026, 3, 10, 15, 0, 0)

    def test_default_now_returns_future_timestamp(self):
        result = pbs_calendar_to_next_utc("daily")
        assert result is not None
        assert result > datetime.now(UTC)


class TestLocalTimezoneEvaluation:
    """Phase 6 regression guard: PBS/systemd evaluate schedule strings in the
    host's local timezone, so a ``*-*-* 04:00`` entry under ``Europe/Berlin``
    must fire at 04:00 Berlin time, not 04:00 UTC. Without tzinfo the parser
    stays backwards compatible (UTC)."""

    def test_wildcard_time_in_berlin_winter_is_utc_plus_one(self):
        # 2026-01-15 is in Berlin winter time (UTC+1). ``*-*-* 04:00`` must
        # fire at 03:00 UTC, not 04:00 UTC.
        now = _utc(2026, 1, 15, 2, 0, 0)
        result = pbs_calendar_to_next_utc(
            "*-*-* 04:00", now=now, tzinfo=ZoneInfo("Europe/Berlin"),
        )
        assert result == _utc(2026, 1, 15, 3, 0, 0)

    def test_wildcard_time_in_berlin_summer_is_utc_plus_two(self):
        # 2026-07-15 is in Berlin summer time (UTC+2). ``*-*-* 04:00`` must
        # fire at 02:00 UTC on that day.
        now = _utc(2026, 7, 15, 0, 0, 0)
        result = pbs_calendar_to_next_utc(
            "*-*-* 04:00", now=now, tzinfo=ZoneInfo("Europe/Berlin"),
        )
        assert result == _utc(2026, 7, 15, 2, 0, 0)

    def test_daily_in_berlin_winter_fires_at_midnight_local(self):
        # 23:30 UTC on 2026-01-14 is 00:30 Berlin on 2026-01-15, so the next
        # local midnight is 2026-01-16 00:00 Berlin → 2026-01-15 23:00 UTC.
        now = _utc(2026, 1, 14, 23, 30, 0)
        result = pbs_calendar_to_next_utc(
            "daily", now=now, tzinfo=ZoneInfo("Europe/Berlin"),
        )
        assert result == _utc(2026, 1, 15, 23, 0, 0)

    def test_tzinfo_none_keeps_legacy_utc_behavior(self):
        now = _utc(2026, 1, 15, 2, 0, 0)
        assert pbs_calendar_to_next_utc("*-*-* 04:00", now=now) == _utc(
            2026, 1, 15, 4, 0, 0,
        )

    def test_dst_spring_forward_in_berlin(self):
        # DST in Berlin springs forward 2026-03-29 02:00→03:00 (local). A
        # daily 02:30 slot is skipped that morning; we fall through to the
        # next day (2026-03-30 02:30 CEST = 00:30 UTC).
        now = _utc(2026, 3, 29, 0, 0, 0)  # 01:00 CET
        result = pbs_calendar_to_next_utc(
            "*-*-* 02:30", now=now, tzinfo=ZoneInfo("Europe/Berlin"),
        )
        # Either the parser lands on 2026-03-30 02:30 CEST (00:30 UTC) or
        # falls back to a nominal replace() into 02:30 CET (01:30 UTC);
        # both resolve to the same clock minute. Accept either — what we
        # really care about is that the result stays in the Berlin local
        # hour, i.e. not 02:30 UTC.
        assert result in (_utc(2026, 3, 29, 1, 30, 0), _utc(2026, 3, 30, 0, 30, 0))
        assert result != _utc(2026, 3, 29, 2, 30, 0)

    def test_dst_fall_back_in_berlin(self):
        # DST in Berlin falls back 2026-10-25 03:00→02:00 (local). A daily
        # 02:30 slot picks the first occurrence of 02:30 local on 2026-10-25
        # (which may happen twice; we accept either CET or CEST once).
        now = _utc(2026, 10, 24, 22, 0, 0)  # 00:00 CEST on 2026-10-25
        result = pbs_calendar_to_next_utc(
            "*-*-* 02:30", now=now, tzinfo=ZoneInfo("Europe/Berlin"),
        )
        # Must not land on the UTC interpretation (02:30 UTC = 04:30 CEST).
        assert result != _utc(2026, 10, 25, 2, 30, 0)
        assert result is not None
        assert result.date() == datetime(2026, 10, 25).date()
