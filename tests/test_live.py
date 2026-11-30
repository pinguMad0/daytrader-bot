from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from daytrader.live import LivePaperSession
from daytrader.models import BracketOrder, Quote, Side
from daytrader.paper import PaperEngine

NOW = datetime(2026, 11, 23, 20, 0, tzinfo=UTC)


def quote(bid: str = "5000.00", ask: str = "5000.25", *, seconds: int = 0) -> Quote:
    event = NOW + timedelta(seconds=seconds)
    return Quote(
        symbol="MNQ",
        bid=Decimal(bid),
        ask=Decimal(ask),
        event_time=event,
        received_time=event + timedelta(milliseconds=100),
        sequence=seconds + 1,
    )


def bracket(target: str = "5010.00") -> BracketOrder:
    return BracketOrder(
        client_order_id="live-paper-test",
        symbol="MNQ",
        side=Side.BUY,
        quantity=1,
        stop_price=Decimal("4990.00"),
        target_price=Decimal(target),
    )


def session(tmp_path: Path, order: BracketOrder | None = None) -> LivePaperSession:
    return LivePaperSession(PaperEngine(tmp_path / "paper.jsonl"), order)


def test_no_bracket_keeps_the_feed_read_only(tmp_path: Path) -> None:
    paper = session(tmp_path)

    result = paper.on_quote(quote())

    assert result.order_attempted is False
    assert result.entry is None
    assert paper.engine.fills == []


def test_explicit_bracket_enters_once_and_exits_at_target(tmp_path: Path) -> None:
    paper = session(tmp_path, bracket())

    entry = paper.on_quote(quote())
    assert entry.order_attempted is True
    assert entry.entry is not None
    assert paper.pending_order is None

    second = paper.on_quote(quote(seconds=1))
    assert second.order_attempted is False

    exit_result = paper.on_quote(quote("5010.25", "5010.50", seconds=2))
    assert exit_result.exit is not None
    assert exit_result.exit.reason == "take_profit"
    assert paper.engine.realized_pnl == Decimal("18.00")


def test_rejected_bracket_does_not_retry_on_every_quote(tmp_path: Path) -> None:
    paper = session(tmp_path, bracket(target="5010.10"))

    rejected = paper.on_quote(quote())
    assert rejected.order_attempted is True
    assert rejected.entry is None
    assert paper.engine.trades_today == 0

    later = paper.on_quote(quote(seconds=1))
    assert later.order_attempted is False
    assert paper.engine.trades_today == 0


def test_closed_session_defers_the_single_bracket_attempt(tmp_path: Path) -> None:
    paper = session(tmp_path, bracket())

    closed = paper.on_quote(quote(), session_open=False)
    assert closed.order_attempted is False
    assert paper.pending_order is not None

    opened = paper.on_quote(quote(seconds=1), session_open=True)
    assert opened.order_attempted is True
    assert opened.entry is not None
