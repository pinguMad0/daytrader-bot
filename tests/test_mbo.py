from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from daytrader.mbo import MboAction, MboEvent, MboSide, OrderBook, replay_mbo, stream_mbo_events

PRICE_SENTINEL = 9_223_372_036_854_775_807


def mbo_schema() -> pa.Schema:
    return pa.schema(
        [
            ("ts_recv", pa.uint64()),
            ("ts_event", pa.uint64()),
            ("instrument_id", pa.uint32()),
            ("action", pa.string()),
            ("side", pa.string()),
            ("price", pa.int64()),
            ("size", pa.uint32()),
            ("channel_id", pa.uint8()),
            ("order_id", pa.uint64()),
            ("flags", pa.uint8()),
            ("ts_in_delta", pa.int32()),
            ("sequence", pa.uint32()),
            ("symbol", pa.string()),
        ]
    )


def write_events(path: Path, rows: list[dict[str, object]]) -> None:
    columns = {name: [row[name] for row in rows] for name in mbo_schema().names}
    pq.write_table(pa.Table.from_pydict(columns, schema=mbo_schema()), path, row_group_size=2)


def sample_rows() -> list[dict[str, object]]:
    return [
        {
            "ts_recv": 1_743_937_511_458_834_081,
            "ts_event": 1_743_937_511_299_763_541,
            "instrument_id": 42,
            "action": "R",
            "side": "N",
            "price": PRICE_SENTINEL,
            "size": 0,
            "channel_id": 8,
            "order_id": 0,
            "flags": 8,
            "ts_in_delta": 0,
            "sequence": 0,
            "symbol": "MNQM5",
        },
        {
            "ts_recv": 1_743_937_511_471_419_960,
            "ts_event": 1_743_937_511_299_763_541,
            "instrument_id": 42,
            "action": "A",
            "side": "B",
            "price": 17_485_500_000_000,
            "size": 3,
            "channel_id": 8,
            "order_id": 100,
            "flags": 130,
            "ts_in_delta": 12_345,
            "sequence": 1,
            "symbol": "MNQM5",
        },
        {
            "ts_recv": 1_743_937_511_513_140_139,
            "ts_event": 1_743_937_511_399_000_000,
            "instrument_id": 43,
            "action": "A",
            "side": "A",
            "price": 18_000_000_000_000,
            "size": 1,
            "channel_id": 8,
            "order_id": 101,
            "flags": 130,
            "ts_in_delta": 12_346,
            "sequence": 2,
            "symbol": "MNQU5",
        },
    ]


def test_stream_filters_symbol_and_preserves_raw_event_evidence(tmp_path: Path) -> None:
    path = tmp_path / "sample.parquet"
    write_events(path, sample_rows())

    events = list(stream_mbo_events(path, symbol="MNQM5", batch_size=2))

    assert len(events) == 2
    reset, add = events
    assert reset.action is MboAction.RESET
    assert reset.side is MboSide.NONE
    assert reset.price is None
    assert reset.ts_recv_ns == 1_743_937_511_458_834_081
    assert reset.ts_event_ns == 1_743_937_511_299_763_541
    assert add.action is MboAction.ADD
    assert add.side is MboSide.BID
    assert add.price == Decimal("17485.5")
    assert add.size == 3
    assert add.order_id == 100
    assert add.sequence == 1
    assert add.symbol == "MNQM5"


def event(
    action: str,
    *,
    order_id: int = 0,
    side: str = "N",
    price: str | None = None,
    size: int = 0,
    ts_recv_ns: int = 1,
    sequence: int = 1,
) -> MboEvent:
    raw_price = PRICE_SENTINEL if price is None else int(Decimal(price) * 1_000_000_000)
    return MboEvent.from_row(
        {
            "ts_recv": ts_recv_ns,
            "ts_event": ts_recv_ns - 1,
            "instrument_id": 42,
            "action": action,
            "side": side,
            "price": raw_price,
            "size": size,
            "channel_id": 8,
            "order_id": order_id,
            "flags": 0,
            "ts_in_delta": 0,
            "sequence": sequence,
            "symbol": "MNQM5",
        }
    )


def test_book_projects_best_prices_quantities_and_queue_priority() -> None:
    book = OrderBook("MNQM5")
    book.apply(event("R"))
    book.apply(event("A", order_id=1, side="B", price="17485.50", size=2, ts_recv_ns=2))
    book.apply(event("A", order_id=2, side="B", price="17485.50", size=3, ts_recv_ns=3))
    book.apply(event("A", order_id=3, side="A", price="17485.75", size=4, ts_recv_ns=4))
    book.apply(event("T", order_id=4, side="B", price="17485.50", size=1, ts_recv_ns=5))

    snapshot = book.snapshot()
    assert snapshot.bid == Decimal("17485.50")
    assert snapshot.ask == Decimal("17485.75")
    assert snapshot.bid_size == 5
    assert snapshot.ask_size == 4
    assert snapshot.working_orders == 3
    assert book.level_order_ids(MboSide.BID, Decimal("17485.50")) == (1, 2)
    assert book.queue_ahead(2) == 2


def test_book_modify_moves_priority_only_when_required() -> None:
    book = OrderBook("MNQM5")
    book.apply(event("A", order_id=1, side="B", price="17485.50", size=2))
    book.apply(event("A", order_id=2, side="B", price="17485.50", size=3, ts_recv_ns=2))
    book.apply(event("M", order_id=1, side="B", price="17485.50", size=1, ts_recv_ns=3))
    assert book.level_order_ids(MboSide.BID, Decimal("17485.50")) == (1, 2)

    book.apply(event("M", order_id=1, side="B", price="17485.50", size=4, ts_recv_ns=4))
    assert book.level_order_ids(MboSide.BID, Decimal("17485.50")) == (2, 1)
    book.apply(event("M", order_id=2, side="B", price="17485.25", size=3, ts_recv_ns=5))
    assert book.level_order_ids(MboSide.BID, Decimal("17485.25")) == (2,)
    assert book.level_order_ids(MboSide.BID, Decimal("17485.50")) == (1,)


def test_book_fill_is_informational_and_cancel_updates_quantity() -> None:
    book = OrderBook("MNQM5")
    book.apply(event("A", order_id=1, side="B", price="17485.50", size=3))
    book.apply(event("F", order_id=1, side="B", price="17485.50", size=1, ts_recv_ns=2))
    assert book.snapshot().bid_size == 3
    book.apply(event("F", order_id=1, side="B", price="17485.50", size=2, ts_recv_ns=3))
    assert book.snapshot().bid_size == 3

    book.apply(event("C", order_id=1, side="B", price="17485.50", size=1, ts_recv_ns=4))
    assert book.snapshot().bid_size == 2
    book.apply(event("C", order_id=1, side="B", price="17485.50", size=2, ts_recv_ns=5))
    assert book.snapshot().bid is None
    assert book.snapshot().working_orders == 0
    with pytest.raises(ValueError, match="unknown order"):
        book.apply(event("C", order_id=1, side="B", price="17485.50", size=1, ts_recv_ns=6))


def test_book_fill_is_non_mutating_even_with_unknown_side_or_order() -> None:
    book = OrderBook("MNQM5")
    book.apply(event("A", order_id=1, side="B", price="17485.50", size=2))
    book.apply(event("F", order_id=1, side="N", price="17485.25", size=1, ts_recv_ns=2))
    book.apply(event("F", order_id=999, side="N", price="17485.25", size=1, ts_recv_ns=3))

    assert book.snapshot().bid_size == 2
    assert book.queue_ahead(1) == 0


def test_book_rejects_duplicate_overcancel_and_time_regression() -> None:
    book = OrderBook("MNQM5")
    book.apply(event("A", order_id=1, side="B", price="17485.50", size=1))
    with pytest.raises(ValueError, match="duplicate order"):
        book.apply(event("A", order_id=1, side="B", price="17485.50", size=1, ts_recv_ns=2))
    with pytest.raises(ValueError, match="over-cancel"):
        book.apply(event("C", order_id=1, side="B", price="17485.50", size=2, ts_recv_ns=3))
    book.apply(event("A", order_id=2, side="A", price="17485.75", size=1, ts_recv_ns=4))
    with pytest.raises(ValueError, match="ts_recv"):
        book.apply(event("R", ts_recv_ns=3, sequence=0))


def test_book_reset_clears_all_orders() -> None:
    book = OrderBook("MNQM5")
    book.apply(event("A", order_id=1, side="B", price="17485.50", size=1))
    book.apply(event("A", order_id=2, side="A", price="17485.75", size=1, ts_recv_ns=2))
    book.apply(event("R", ts_recv_ns=3, sequence=0))

    snapshot = book.snapshot()
    assert snapshot.bid is None
    assert snapshot.ask is None
    assert snapshot.working_orders == 0
    assert book.reset_count == 1


def test_replay_reports_bounded_event_counts_and_final_book(tmp_path: Path) -> None:
    path = tmp_path / "sample.parquet"
    write_events(path, sample_rows())

    report = replay_mbo(path, symbol="MNQM5", batch_size=2, max_events=1)

    assert report.events == 1
    assert report.action_counts == {"R": 1}
    assert report.first_ts_recv_ns == 1_743_937_511_458_834_081
    assert report.last_ts_recv_ns == 1_743_937_511_458_834_081
    assert report.book.bid is None
    assert report.book.working_orders == 0
    assert report.book.packet_complete is False
    assert report.to_dict()["events"] == 1
