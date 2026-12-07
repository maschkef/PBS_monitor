"""Minimal parser for Proxmox Backup Server calendar-event schedule strings.

PBS reuses systemd's calendar-event syntax, but the Monitor only needs to
project a "next run" timestamp for the common formats that appear in PBS
config fields (`gc-schedule`, verify-job `schedule`, prune-job `schedule`,
`sync` job schedules).

Full systemd-timer compatibility is out of scope — anything we can't parse
returns `None` so callers can degrade gracefully instead of crashing.

Supported forms (evaluated in ``tzinfo`` when provided — PBS/systemd evaluate
them in the local host timezone; when ``tzinfo`` is ``None`` the schedule is
interpreted in UTC for backwards compatibility):

- ``"hourly"``                 → next full hour
- ``"daily"``                  → next 00:00 local
- ``"weekly"``                 → next Monday 00:00 local
- ``"monthly"``                → first day of next month, 00:00 local
- ``"*-*-* HH:MM:SS"``         → next matching local time, today or tomorrow
- ``"*-*-* HH:MM"``            → same, seconds = 0
- ``"<Weekdays> *-*-* HH:MM[:SS]"`` → next matching weekday + time, e.g.
  ``"Sat *-*-* 04:00"`` or ``"Mon,Fri *-*-* 00:00"``

Phase 6 fix: Previously the parser hard-coded UTC which drifted 1–2 h vs
PBS's local-time evaluation (e.g. ``Europe/Berlin``). The optional
``tzinfo`` parameter lets the PBS adapter interpret schedules in the host's
configured timezone; the return value is always normalized to UTC so
downstream code and ISO storage keep working unchanged.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from datetime import tzinfo as _tzinfo

_WEEKDAY_MAP = {
    "mon": 0, "tue": 1, "wed": 2, "thu": 3,
    "fri": 4, "sat": 5, "sun": 6,
}

_TIME_RE = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$")
_WILDCARD_DATE = "*-*-*"


def pbs_calendar_to_next_utc(
    spec: str | None, *, now: datetime | None = None,
    tzinfo: _tzinfo | None = None,
) -> datetime | None:
    """Return the next UTC datetime matching ``spec``, or ``None``.

    ``tzinfo`` (optional) is used for local-time evaluation of the schedule
    string; the returned datetime is always tz-aware in UTC. When ``tzinfo``
    is ``None`` the schedule is evaluated in UTC (legacy behaviour).
    """

    if not spec or not isinstance(spec, str):
        return None
    text = spec.strip()
    if not text:
        return None

    tz = tzinfo or UTC
    if now is None:
        now_local = datetime.now(UTC).astimezone(tz)
    elif now.tzinfo is None:
        now_local = now.replace(tzinfo=UTC).astimezone(tz)
    else:
        now_local = now.astimezone(tz)

    result_local: datetime | None = None
    lowered = text.lower()
    if lowered == "hourly":
        base = now_local.replace(minute=0, second=0, microsecond=0)
        result_local = base + timedelta(hours=1)
    elif lowered == "daily":
        base = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
        result_local = base + timedelta(days=1)
    elif lowered == "weekly":
        base = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
        days_ahead = (0 - base.weekday()) % 7
        if days_ahead == 0:
            days_ahead = 7
        result_local = base + timedelta(days=days_ahead)
    elif lowered == "monthly":
        year = now_local.year + (1 if now_local.month == 12 else 0)
        month = 1 if now_local.month == 12 else now_local.month + 1
        result_local = datetime(year, month, 1, 0, 0, 0, tzinfo=tz)
    else:
        tokens = text.split()
        if not tokens:
            return None

        weekdays: set[int] | None = None
        date_part: str | None = None
        time_part: str | None = None

        if len(tokens) == 2 and tokens[0] == _WILDCARD_DATE:
            date_part, time_part = tokens
        elif len(tokens) == 3 and tokens[1] == _WILDCARD_DATE:
            weekdays = _parse_weekday_list(tokens[0])
            if weekdays is None:
                return None
            date_part, time_part = tokens[1], tokens[2]
        else:
            return None

        if date_part != _WILDCARD_DATE:
            return None

        hms = _parse_hms(time_part)
        if hms is None:
            return None
        hour, minute, second = hms

        candidate = now_local.replace(
            hour=hour, minute=minute, second=second, microsecond=0,
        )
        if candidate <= now_local:
            candidate += timedelta(days=1)

        if weekdays is not None:
            matched = None
            for _ in range(7):
                if candidate.weekday() in weekdays:
                    matched = candidate
                    break
                candidate += timedelta(days=1)
            if matched is None:
                return None
            result_local = matched
        else:
            result_local = candidate

    if result_local is None:
        return None
    return result_local.astimezone(UTC)


def _parse_hms(token: str) -> tuple[int, int, int] | None:
    match = _TIME_RE.match(token)
    if not match:
        return None
    hour = int(match.group(1))
    minute = int(match.group(2))
    second = int(match.group(3)) if match.group(3) else 0
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None
    return hour, minute, second


def _parse_weekday_list(token: str) -> set[int] | None:
    result: set[int] = set()
    for name in token.split(","):
        key = name.strip().lower()[:3]
        if key not in _WEEKDAY_MAP:
            return None
        result.add(_WEEKDAY_MAP[key])
    return result or None
