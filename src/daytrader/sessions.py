from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")
SESSION_OPEN = time(18, 0)
SESSION_CLOSE = time(17, 0)


@dataclass(frozen=True)
class SessionStatus:
    is_open: bool
    trade_date: date | None
    reason: str


def regular_globex_session(timestamp: datetime) -> SessionStatus:
    """Return the unmodified CME equity-index weekly schedule.

    Regular hours reference: https://www.cmegroup.com/markets/equities/sp-500-and-nasdaq-100-futures.html
    Special schedules must come from https://www.cmegroup.com/trading-hours.html.
    """
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("session timestamps must be timezone-aware")
    local = timestamp.astimezone(EASTERN)
    weekday = local.weekday()
    current_time = local.time()

    if weekday == 5:
        return SessionStatus(False, None, "Saturday close")
    if weekday == 6:
        if current_time < SESSION_OPEN:
            return SessionStatus(False, None, "weekend close")
        return SessionStatus(True, local.date() + timedelta(days=1), "regular Globex session")
    if weekday == 4 and current_time >= SESSION_CLOSE:
        return SessionStatus(False, None, "weekend close")
    if weekday < 4 and SESSION_CLOSE <= current_time < SESSION_OPEN:
        return SessionStatus(False, None, "daily maintenance break")

    trade_date = local.date() + timedelta(days=1) if current_time >= SESSION_OPEN else local.date()
    return SessionStatus(True, trade_date, "regular Globex session")


@dataclass(frozen=True)
class SessionOverride:
    """A reviewed open or closed interval; start is inclusive and end is exclusive."""

    start: datetime
    end: datetime
    is_open: bool
    trade_date: date | None
    reason: str

    def __post_init__(self) -> None:
        for timestamp in (self.start, self.end):
            if timestamp.tzinfo is None or timestamp.utcoffset() is None:
                raise ValueError("session override timestamps must be timezone-aware")
        if self.start.astimezone(UTC) >= self.end.astimezone(UTC):
            raise ValueError("session override start must precede its end")
        if self.is_open and self.trade_date is None:
            raise ValueError("open overrides require a trade_date")

    def contains(self, timestamp: datetime) -> bool:
        utc = timestamp.astimezone(UTC)
        return self.start.astimezone(UTC) <= utc < self.end.astimezone(UTC)

    def status(self) -> SessionStatus:
        return SessionStatus(self.is_open, self.trade_date if self.is_open else None, self.reason)


@dataclass(frozen=True)
class SessionCalendar:
    version: str
    overrides: tuple[SessionOverride, ...] = ()

    def __post_init__(self) -> None:
        if not self.version.strip():
            raise ValueError("calendar version is required")
        ordered = sorted(self.overrides, key=lambda item: item.start.astimezone(UTC))
        for previous, current in zip(ordered, ordered[1:], strict=False):
            if previous.end.astimezone(UTC) > current.start.astimezone(UTC):
                raise ValueError("session overrides cannot overlap")

    def status(self, timestamp: datetime) -> SessionStatus:
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("session timestamps must be timezone-aware")
        for override in self.overrides:
            if override.contains(timestamp):
                return override.status()
        return regular_globex_session(timestamp)


def _et(year: int, month: int, day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=EASTERN)


# CME publishes these times in Central Time. They are stored here in Eastern Time:
# - Wednesday 25 Nov at 18:00 ET opens trade date Friday 27 Nov.
# - Thursday 26 Nov halts at 13:00 ET and resumes at 18:00 ET for that same trade date.
# - Friday 27 Nov closes early at 13:15 ET.
# Source: https://www.cmegroup.com/trading-hours.html (Equities, 25-27 Nov 2026).
THANKSGIVING_2026_EQUITY_OVERRIDES = (
    SessionOverride(
        start=_et(2026, 11, 25, 18),
        end=_et(2026, 11, 26, 13),
        is_open=True,
        trade_date=date(2026, 11, 27),
        reason="CME Thanksgiving session",
    ),
    SessionOverride(
        start=_et(2026, 11, 26, 13),
        end=_et(2026, 11, 26, 18),
        is_open=False,
        trade_date=None,
        reason="CME Thanksgiving halt",
    ),
    SessionOverride(
        start=_et(2026, 11, 26, 18),
        end=_et(2026, 11, 27, 13, 15),
        is_open=True,
        trade_date=date(2026, 11, 27),
        reason="CME Thanksgiving session",
    ),
    SessionOverride(
        start=_et(2026, 11, 27, 13, 15),
        end=_et(2026, 11, 29, 18),
        is_open=False,
        trade_date=None,
        reason="CME Thanksgiving early close/weekend",
    ),
)

CME_EQUITY_INDEX_CALENDAR = SessionCalendar(
    version="cme-equity-index-2026-11-23",
    overrides=THANKSGIVING_2026_EQUITY_OVERRIDES,
)
