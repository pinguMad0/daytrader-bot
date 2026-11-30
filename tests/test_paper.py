from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from daytrader.models import BracketOrder, Quote, RiskLimits, Side
from daytrader.paper import PaperEngine

NOW = datetime(2026, 11, 12, 9, 36, tzinfo=UTC)


def quote(
    bid: str = "5000.00",
    ask: str = "5000.25",
    *,
    seconds: int = 0,
    transport_ms: int = 100,
) -> Quote:
    event = NOW + timedelta(seconds=seconds)
    return Quote(
        symbol="MNQ",
        bid=Decimal(bid),
        ask=Decimal(ask),
        event_time=event,
        received_time=event + timedelta(milliseconds=transport_ms),
        sequence=seconds + 1,
    )


def order(
    side: Side = Side.BUY,
    *,
    order_id: str = "order-1",
    quantity: int = 1,
    stop: str = "4990.00",
    target: str = "5010.00",
) -> BracketOrder:
    return BracketOrder(
        client_order_id=order_id,
        symbol="MNQ",
        side=side,
        quantity=quantity,
        stop_price=Decimal(stop),
        target_price=Decimal(target),
    )


def engine(tmp_path: Path, **kwargs) -> PaperEngine:
    return PaperEngine(journal_path=tmp_path / "journal.jsonl", **kwargs)


def test_long_entry_uses_ask_plus_slippage_and_charges_commission(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    fill = paper.submit_entry(order(), quote())

    assert fill is not None
    assert fill.price == Decimal("5000.50")
    assert fill.commission == Decimal("0.50")
    assert paper.cash == Decimal("4999.50")
    assert paper.position is not None
    assert paper.trades_today == 1


def test_short_entry_uses_bid_minus_slippage(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    short = order(Side.SELL, stop="5010.00", target="4990.00")
    fill = paper.submit_entry(short, quote())

    assert fill is not None
    assert fill.price == Decimal("4999.75")
    assert paper.position is not None
    assert paper.position.side is Side.SELL


def test_stale_quote_is_rejected(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    fill = paper.submit_entry(order(), quote(transport_ms=6_000))

    assert fill is None
    assert paper.position is None
    assert paper.fills == []


def test_long_target_fills_at_limit_without_slippage(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    paper.submit_entry(order(), quote())
    exit_fill = paper.on_quote(quote("5010.25", "5010.50", seconds=1))

    assert exit_fill is not None
    assert exit_fill.reason == "take_profit"
    assert exit_fill.price == Decimal("5010.00")
    assert paper.realized_pnl == Decimal("18.00")
    assert paper.position is None


def test_gap_through_long_stop_fills_worse_than_stop(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    paper.submit_entry(order(), quote())
    exit_fill = paper.on_quote(quote("4985.00", "4985.25", seconds=1))

    assert exit_fill is not None
    assert exit_fill.reason == "stop_loss"
    assert exit_fill.price == Decimal("4984.75")
    assert paper.realized_pnl == Decimal("-32.50")


def test_stop_is_checked_before_target_when_both_trade_in_one_quote(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    paper.submit_entry(order(), quote())
    exit_fill = paper.on_quote(quote("4985.00", "5010.25", seconds=1))

    assert exit_fill is not None
    assert exit_fill.reason == "stop_loss"
    assert len(paper.fills) == 2
    assert paper.on_quote(quote("5010.25", "5010.50", seconds=2)) is None
    assert len(paper.fills) == 2


def test_short_target_uses_target_price(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    paper.submit_entry(order(Side.SELL, stop="5010.00", target="4990.00"), quote())
    exit_fill = paper.on_quote(quote("4989.50", "4989.75", seconds=1))

    assert exit_fill is not None
    assert exit_fill.reason == "take_profit"
    assert paper.realized_pnl == Decimal("18.50")


def test_duplicate_entry_does_not_pyramid_or_reuse_order_id(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    assert paper.submit_entry(order(), quote()) is not None
    assert paper.submit_entry(order(order_id="order-2"), quote(seconds=1)) is None
    assert paper.trades_today == 1

    paper.on_quote(quote("5010.25", "5010.50", seconds=2))
    assert paper.submit_entry(order(), quote(seconds=3)) is None
    assert paper.trades_today == 1


def test_daily_loss_lock_blocks_new_entries_but_not_flatten(tmp_path: Path) -> None:
    limits = RiskLimits(max_daily_loss=Decimal("30"))
    paper = engine(tmp_path, risk_limits=limits)
    paper.submit_entry(order(), quote())
    paper.on_quote(quote("4985.00", "4985.25", seconds=1))

    assert paper.locked is True
    assert paper.submit_entry(order(order_id="order-2"), quote(seconds=2)) is None

    another = engine(tmp_path)
    another.submit_entry(order(order_id="order-3"), quote(seconds=2))
    another.locked = True
    assert another.flatten(quote("5001.00", "5001.25", seconds=3)) is not None


def test_excessive_initial_risk_is_rejected(tmp_path: Path) -> None:
    limits = RiskLimits(max_loss_per_trade=Decimal("10"))
    paper = engine(tmp_path, risk_limits=limits)

    assert paper.submit_entry(order(), quote()) is None
    assert paper.position is None


def test_off_grid_target_is_rejected(tmp_path: Path) -> None:
    paper = engine(tmp_path)

    assert paper.submit_entry(order(target="5010.10"), quote()) is None
    assert paper.fills == []


def test_open_position_mark_to_market_uses_liquidation_side(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    paper.submit_entry(order(), quote())
    marked = quote("5005.00", "5005.25", seconds=1)

    summary = paper.summary(marked)

    assert summary["unrealized_pnl"] == Decimal("9.00")
    assert summary["equity"] == Decimal("5008.50")


def test_external_feed_health_blocks_entries_until_a_fresh_healthy_quote(tmp_path: Path) -> None:
    paper = engine(tmp_path)
    paper.set_feed_health(False)

    assert paper.submit_entry(order(), quote()) is None
    assert paper.data_healthy is False

    paper.set_feed_health(True)
    assert paper.data_healthy is False
    paper.on_quote(quote(seconds=1))
    assert paper.data_healthy is True
    assert paper.submit_entry(order(order_id="order-2"), quote(seconds=2)) is not None
