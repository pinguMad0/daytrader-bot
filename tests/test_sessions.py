from datetime import UTC, date, datetime, timedelta

import pytest

from daytrader.sessions import (
    CME_EQUITY_INDEX_CALENDAR,
    EASTERN,
    SessionCalendar,
    SessionOverride,
    regular_globex_session,
)


def test_sunday_evening_opens_monday_trade_date() -> None:
    closed = regular_globex_session(datetime(2026, 11, 22, 17, 59, tzinfo=EASTERN))
    opened = regular_globex_session(datetime(2026, 11, 22, 18, 0, tzinfo=EASTERN))

    assert closed.is_open is False
    assert opened.is_open is True
    assert opened.trade_date == date(2026, 11, 23)


def test_weekday_maintenance_break_and_evening_trade_date() -> None:
    before_break = regular_globex_session(datetime(2026, 11, 23, 16, 59, tzinfo=EASTERN))
    break_start = regular_globex_session(datetime(2026, 11, 23, 17, 0, tzinfo=EASTERN))
    break_end = regular_globex_session(datetime(2026, 11, 23, 17, 59, tzinfo=EASTERN))
    reopened = regular_globex_session(datetime(2026, 11, 23, 18, 0, tzinfo=EASTERN))

    assert before_break.is_open is True
    assert before_break.trade_date == date(2026, 11, 23)
    assert break_start.is_open is False
    assert break_end.is_open is False
    assert reopened.is_open is True
    assert reopened.trade_date == date(2026, 11, 24)


def test_friday_close_and_saturday_are_closed() -> None:
    open_friday = regular_globex_session(datetime(2026, 11, 20, 16, 59, tzinfo=EASTERN))
    closed_friday = regular_globex_session(datetime(2026, 11, 20, 17, 0, tzinfo=EASTERN))
    saturday = regular_globex_session(datetime(2026, 11, 21, 12, 0, tzinfo=EASTERN))

    assert open_friday.is_open is True
    assert open_friday.trade_date == date(2026, 11, 20)
    assert closed_friday.is_open is False
    assert saturday.is_open is False


def test_utc_input_is_converted_to_eastern() -> None:
    status = regular_globex_session(datetime(2026, 11, 23, 20, 0, tzinfo=UTC))
    assert status.is_open is True
    assert status.trade_date == date(2026, 11, 23)


def test_thanksgiving_wednesday_evening_opens_friday_trade_date() -> None:
    before = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 25, 17, 59, tzinfo=EASTERN))
    opened = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 25, 18, 0, tzinfo=EASTERN))

    assert before.is_open is False
    assert opened.is_open is True
    assert opened.trade_date == date(2026, 11, 27)


def test_thanksgiving_halt_and_reopen_keep_friday_trade_date() -> None:
    before_halt = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 26, 12, 59, tzinfo=EASTERN))
    halt = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 26, 13, 0, tzinfo=EASTERN))
    before_reopen = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 26, 17, 59, tzinfo=EASTERN))
    reopened = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 26, 18, 0, tzinfo=EASTERN))

    assert before_halt.is_open is True
    assert before_halt.trade_date == date(2026, 11, 27)
    assert halt.is_open is False
    assert before_reopen.is_open is False
    assert reopened.is_open is True
    assert reopened.trade_date == date(2026, 11, 27)


def test_thanksgiving_friday_early_close_and_sunday_reopen() -> None:
    before_close = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 27, 13, 14, tzinfo=EASTERN))
    closed = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 27, 13, 15, tzinfo=EASTERN))
    sunday_before = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 29, 17, 59, tzinfo=EASTERN))
    sunday_open = CME_EQUITY_INDEX_CALENDAR.status(datetime(2026, 11, 29, 18, 0, tzinfo=EASTERN))

    assert before_close.is_open is True
    assert closed.is_open is False
    assert sunday_before.is_open is False
    assert sunday_open.is_open is True
    assert sunday_open.trade_date == date(2026, 11, 30)


def test_overlapping_session_overrides_are_rejected() -> None:
    first = SessionOverride(
        start=datetime(2026, 11, 25, 18, tzinfo=EASTERN),
        end=datetime(2026, 11, 26, 13, tzinfo=EASTERN),
        is_open=True,
        trade_date=date(2026, 11, 27),
        reason="first",
    )
    overlapping = SessionOverride(
        start=datetime(2026, 11, 26, 12, tzinfo=EASTERN),
        end=datetime(2026, 11, 26, 14, tzinfo=EASTERN),
        is_open=False,
        trade_date=None,
        reason="overlap",
    )

    with pytest.raises(ValueError, match="overlap"):
        SessionCalendar(version="invalid", overrides=(first, overlapping))


def test_open_override_requires_trade_date() -> None:
    with pytest.raises(ValueError, match="trade_date"):
        SessionOverride(
            start=datetime(2026, 11, 25, 18, tzinfo=EASTERN),
            end=datetime(2026, 11, 26, 13, tzinfo=EASTERN),
            is_open=True,
            trade_date=None,
            reason="invalid",
        )


def test_calendar_handles_dst_transition() -> None:
    before_dt = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    after_dt = datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
    before_fallback = CME_EQUITY_INDEX_CALENDAR.status(before_dt)
    after_fallback = CME_EQUITY_INDEX_CALENDAR.status(after_dt)

    assert before_dt.astimezone(EASTERN).utcoffset() == timedelta(hours=-4)
    assert after_dt.astimezone(EASTERN).utcoffset() == timedelta(hours=-5)
    assert before_fallback.is_open is False
    assert after_fallback.is_open is False
