from __future__ import annotations

import argparse
import time
from collections import Counter, OrderedDict
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from daytrader.execution import canonical_json

MBO_PRICE_SENTINEL = 9_223_372_036_854_775_807
MBO_FLAG_LAST = 128
MBO_PRICE_SCALE = Decimal("1000000000")
MNQ_OUTRIGHT_TICK_RAW = 250_000_000
MNQ_SPREAD_TICK_RAW = 50_000_000

MBO_FIELD_TYPES = {
    "ts_recv": "uint64",
    "ts_event": "uint64",
    "instrument_id": "uint32",
    "action": "string",
    "side": "string",
    "price": "int64",
    "size": "uint32",
    "channel_id": "uint8",
    "order_id": "uint64",
    "flags": "uint8",
    "ts_in_delta": "int32",
    "sequence": "uint32",
    "symbol": "string",
}


class MboAction(StrEnum):
    ADD = "A"
    CANCEL = "C"
    MODIFY = "M"
    RESET = "R"
    TRADE = "T"
    FILL = "F"
    NONE = "N"


class MboSide(StrEnum):
    BID = "B"
    ASK = "A"
    NONE = "N"


@dataclass(frozen=True)
class MboEvent:
    ts_recv_ns: int
    ts_event_ns: int
    instrument_id: int
    action: MboAction
    side: MboSide
    price: Decimal | None
    size: int
    channel_id: int
    order_id: int
    flags: int
    ts_in_delta: int
    sequence: int
    symbol: str

    @staticmethod
    def from_row(row: dict[str, Any]) -> MboEvent:
        integer_fields = (
            "ts_recv",
            "ts_event",
            "instrument_id",
            "size",
            "channel_id",
            "order_id",
            "flags",
            "ts_in_delta",
            "sequence",
            "price",
        )
        for field in integer_fields:
            if isinstance(row[field], bool) or not isinstance(row[field], int):
                raise ValueError(f"MBO {field} must be an integer")
        for field in ("ts_recv", "ts_event", "size", "order_id", "sequence"):
            if row[field] < 0:
                raise ValueError(f"MBO {field} cannot be negative")
        if row["instrument_id"] <= 0 or row["channel_id"] <= 0:
            raise ValueError("MBO instrument and channel identities must be positive")

        action = MboAction(row["action"])
        side = MboSide(row["side"])
        symbol = str(row["symbol"])
        raw_price = row["price"]
        if raw_price == MBO_PRICE_SENTINEL:
            price = None
        else:
            is_spread = "-" in symbol
            tick_raw = MNQ_SPREAD_TICK_RAW if is_spread else MNQ_OUTRIGHT_TICK_RAW
            if raw_price % tick_raw != 0:
                raise ValueError(f"MBO price is outside the {symbol} tick grid")
            if not is_spread and raw_price <= 0:
                raise ValueError("outright MBO prices must be positive")
            price = Decimal(raw_price) / MBO_PRICE_SCALE
        return MboEvent(
            ts_recv_ns=row["ts_recv"],
            ts_event_ns=row["ts_event"],
            instrument_id=row["instrument_id"],
            action=action,
            side=side,
            price=price,
            size=row["size"],
            channel_id=row["channel_id"],
            order_id=row["order_id"],
            flags=row["flags"],
            ts_in_delta=row["ts_in_delta"],
            sequence=row["sequence"],
            symbol=symbol,
        )


def _validate_mbo_schema(schema: pa.Schema) -> None:
    if schema.names != list(MBO_FIELD_TYPES):
        raise ValueError("MBO parquet columns do not match the required ordered schema")
    for name, arrow_type in MBO_FIELD_TYPES.items():
        if schema.field(name).type != pa.type_for_alias(arrow_type):
            raise ValueError(f"MBO column {name} must have type {arrow_type}")


def stream_mbo_events(
    path: Path | str,
    *,
    symbol: str,
    batch_size: int = 100_000,
) -> Iterator[MboEvent]:
    if not symbol.strip():
        raise ValueError("MBO symbol is required")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    parquet = pq.ParquetFile(path)
    _validate_mbo_schema(parquet.schema_arrow)
    for batch in parquet.iter_batches(batch_size=batch_size, columns=list(MBO_FIELD_TYPES)):
        filtered = batch.filter(pc.equal(batch["symbol"], symbol))
        if filtered.num_rows == 0:
            continue
        for offset in range(0, filtered.num_rows, 10_000):
            for row in filtered.slice(offset, 10_000).to_pylist():
                yield MboEvent.from_row(row)


@dataclass
class _WorkingOrder:
    order_id: int
    side: MboSide
    price: Decimal
    size: int


@dataclass(frozen=True)
class BookSnapshot:
    symbol: str
    ts_recv_ns: int
    bid: Decimal | None
    ask: Decimal | None
    bid_size: int
    ask_size: int
    working_orders: int
    packet_complete: bool


class OrderBook:
    def __init__(self, symbol: str) -> None:
        if not symbol.strip():
            raise ValueError("order-book symbol is required")
        self.symbol = symbol
        self._orders: dict[int, _WorkingOrder] = {}
        self._bids: dict[Decimal, OrderedDict[int, None]] = {}
        self._asks: dict[Decimal, OrderedDict[int, None]] = {}
        self._last_ts_recv_ns = 0
        self._last_flags = 0
        self.applied_events = 0
        self.reset_count = 0

    def _queues(self, side: MboSide) -> dict[Decimal, OrderedDict[int, None]]:
        if side is MboSide.BID:
            return self._bids
        if side is MboSide.ASK:
            return self._asks
        raise ValueError("book operations require an explicit bid or ask side")

    def _require_order(self, order_id: int, side: MboSide) -> _WorkingOrder:
        order = self._orders.get(order_id)
        if order is None:
            raise ValueError(f"unknown order ID: {order_id}")
        if order.side != side:
            raise ValueError("order event side does not match the resting order")
        return order

    def _remove_from_queue(self, order: _WorkingOrder) -> None:
        queues = self._queues(order.side)
        level = queues.get(order.price)
        if level is None or order.order_id not in level:
            raise ValueError("resting order is missing from its price-level queue")
        del level[order.order_id]
        if not level:
            del queues[order.price]

    def _remove_order(self, order: _WorkingOrder) -> None:
        self._remove_from_queue(order)
        del self._orders[order.order_id]

    def _apply_add(self, event: MboEvent) -> None:
        if event.order_id == 0 or event.size <= 0 or event.price is None:
            raise ValueError("order addition requires an identity, positive size, and price")
        if event.order_id in self._orders:
            raise ValueError(f"duplicate order ID: {event.order_id}")
        order = _WorkingOrder(event.order_id, event.side, event.price, event.size)
        self._orders[event.order_id] = order
        self._queues(event.side).setdefault(event.price, OrderedDict())[event.order_id] = None

    def _apply_cancel(self, event: MboEvent) -> None:
        order = self._require_order(event.order_id, event.side)
        if event.size > order.size:
            raise ValueError("over-cancel exceeds the resting order quantity")
        order.size -= event.size
        if order.size == 0:
            self._remove_order(order)

    def _apply_modify(self, event: MboEvent) -> None:
        order = self._require_order(event.order_id, event.side)
        if event.price is None or event.size <= 0 or order.size <= 0:
            raise ValueError("modification requires an active order, positive size, and price")
        if event.price == order.price and event.size <= order.size:
            order.size = event.size
            return
        self._remove_from_queue(order)
        order.price = event.price
        order.size = event.size
        self._queues(order.side).setdefault(order.price, OrderedDict())[order.order_id] = None

    def apply(self, event: MboEvent) -> None:
        if event.symbol != self.symbol:
            raise ValueError("event symbol does not match the order book")
        if event.ts_recv_ns < self._last_ts_recv_ns:
            raise ValueError("event ts_recv moved backward")
        if event.action is MboAction.RESET:
            self._orders.clear()
            self._bids.clear()
            self._asks.clear()
            self.reset_count += 1
        elif event.action is MboAction.ADD:
            self._apply_add(event)
        elif event.action is MboAction.CANCEL:
            self._apply_cancel(event)
        elif event.action is MboAction.MODIFY:
            self._apply_modify(event)
        self._last_ts_recv_ns = event.ts_recv_ns
        self._last_flags = event.flags
        self.applied_events += 1

    def level_order_ids(self, side: MboSide, price: Decimal) -> tuple[int, ...]:
        return tuple(self._queues(side).get(price, {}))

    def queue_ahead(self, order_id: int) -> int:
        order = self._orders.get(order_id)
        if order is None:
            raise ValueError(f"unknown order ID: {order_id}")
        level = self._queues(order.side).get(order.price)
        if level is None:
            raise ValueError("resting order is missing from its price-level queue")
        ahead = 0
        for candidate in level:
            if candidate == order_id:
                return ahead
            ahead += self._orders[candidate].size
        raise ValueError("resting order is missing from its price-level queue")

    def _level_size(self, side: MboSide, price: Decimal) -> int:
        return sum(self._orders[order_id].size for order_id in self._queues(side).get(price, {}))

    def _best(self, side: MboSide) -> tuple[Decimal | None, int]:
        prices = [price for price in self._queues(side) if self._level_size(side, price) > 0]
        if not prices:
            return None, 0
        best = max(prices) if side is MboSide.BID else min(prices)
        return best, self._level_size(side, best)

    def snapshot(self) -> BookSnapshot:
        bid, bid_size = self._best(MboSide.BID)
        ask, ask_size = self._best(MboSide.ASK)
        return BookSnapshot(
            symbol=self.symbol,
            ts_recv_ns=self._last_ts_recv_ns,
            bid=bid,
            ask=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            working_orders=sum(order.size > 0 for order in self._orders.values()),
            packet_complete=bool(self._last_flags & MBO_FLAG_LAST),
        )


@dataclass(frozen=True)
class MboReplayReport:
    events: int
    action_counts: dict[str, int]
    first_ts_recv_ns: int | None
    last_ts_recv_ns: int | None
    elapsed_seconds: float
    book: BookSnapshot

    def to_dict(self) -> dict[str, object]:
        return {
            "events": self.events,
            "action_counts": self.action_counts,
            "first_ts_recv_ns": self.first_ts_recv_ns,
            "last_ts_recv_ns": self.last_ts_recv_ns,
            "elapsed_seconds": self.elapsed_seconds,
            "events_per_second": self.events / self.elapsed_seconds if self.elapsed_seconds > 0 else None,
            "book": {
                "symbol": self.book.symbol,
                "ts_recv_ns": self.book.ts_recv_ns,
                "bid": self.book.bid,
                "ask": self.book.ask,
                "bid_size": self.book.bid_size,
                "ask_size": self.book.ask_size,
                "working_orders": self.book.working_orders,
                "packet_complete": self.book.packet_complete,
            },
        }


def replay_mbo(
    path: Path | str,
    *,
    symbol: str,
    batch_size: int = 100_000,
    max_events: int | None = None,
) -> MboReplayReport:
    if max_events is not None and max_events <= 0:
        raise ValueError("max_events must be positive")
    book = OrderBook(symbol)
    action_counts: Counter[str] = Counter()
    events = 0
    first_ts_recv_ns = None
    last_ts_recv_ns = None
    started = time.perf_counter()
    for event in stream_mbo_events(path, symbol=symbol, batch_size=batch_size):
        if max_events is not None and events >= max_events:
            break
        book.apply(event)
        action_counts[event.action.value] += 1
        if first_ts_recv_ns is None:
            first_ts_recv_ns = event.ts_recv_ns
        last_ts_recv_ns = event.ts_recv_ns
        events += 1
    elapsed = time.perf_counter() - started
    return MboReplayReport(
        events=events,
        action_counts=dict(sorted(action_counts.items())),
        first_ts_recv_ns=first_ts_recv_ns,
        last_ts_recv_ns=last_ts_recv_ns,
        elapsed_seconds=elapsed,
        book=book.snapshot(),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay one MNQ MBO symbol into a limit order book.")
    parser.add_argument("path", type=Path)
    parser.add_argument("--symbol", default="MNQM5")
    parser.add_argument("--batch-size", type=int, default=100_000)
    parser.add_argument(
        "--max-events", type=int, default=100_000, help="0 replays the complete symbol stream"
    )
    args = parser.parse_args()
    if args.batch_size <= 0 or args.max_events < 0:
        parser.error("--batch-size must be positive and --max-events cannot be negative")
    report = replay_mbo(
        args.path,
        symbol=args.symbol,
        batch_size=args.batch_size,
        max_events=args.max_events or None,
    )
    print(canonical_json(report.to_dict()))


if __name__ == "__main__":
    main()
