from __future__ import annotations

import math
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from daytrader.mbo import MBO_FLAG_LAST, MboAction, MboEvent, MboSide, OrderBook, stream_mbo_events

MBO_FEATURE_ACTIONS = (
    MboAction.ADD,
    MboAction.CANCEL,
    MboAction.MODIFY,
    MboAction.RESET,
    MboAction.TRADE,
    MboAction.FILL,
    MboAction.NONE,
)
MBO_FEATURE_SIDES = (MboSide.BID, MboSide.ASK, MboSide.NONE)
MBO_FEATURE_COUNT = 18


@dataclass(frozen=True)
class MboFeatureRow:
    ts_recv_ns: int
    features: tuple[float, ...]
    midprice: Decimal | None


class MboFeatureBuilder:
    def __init__(self, symbol: str) -> None:
        self._book = OrderBook(symbol)

    def process(self, event: MboEvent) -> MboFeatureRow | None:
        self._book.apply(event)
        if not event.flags & MBO_FLAG_LAST:
            return None
        snapshot = self._book.snapshot()
        midprice = None
        if snapshot.bid is not None and snapshot.ask is not None:
            midprice = (snapshot.bid + snapshot.ask) / 2

        if midprice is None:
            base = [0.0] * 8
        else:
            bid_size = float(snapshot.bid_size)
            ask_size = float(snapshot.ask_size)
            total_size = bid_size + ask_size
            spread_ticks = float((snapshot.ask - snapshot.bid) / Decimal("0.25"))
            event_offset_ticks = 0.0
            if event.price is not None:
                event_offset_ticks = max(
                    -100.0, min(100.0, float((event.price - midprice) / Decimal("0.25")))
                )
            base = [
                spread_ticks,
                math.log1p(bid_size),
                math.log1p(ask_size),
                (bid_size - ask_size) / total_size if total_size > 0 else 0.0,
                math.log1p(snapshot.working_orders),
                math.log1p(event.size),
                math.copysign(math.log1p(event.size), 1 if event.side is MboSide.BID else -1)
                if event.side is not MboSide.NONE
                else 0.0,
                event_offset_ticks,
            ]
        action_features = [float(event.action is action) for action in MBO_FEATURE_ACTIONS]
        side_features = [float(event.side is side) for side in MBO_FEATURE_SIDES]
        features = tuple([*base, *action_features, *side_features])
        if len(features) != MBO_FEATURE_COUNT:
            raise AssertionError("unexpected MBO feature layout")
        return MboFeatureRow(event.ts_recv_ns, features, midprice)


def iter_mbo_feature_rows(
    path: Path | str,
    *,
    symbol: str,
    batch_size: int = 100_000,
    max_events: int | None = None,
) -> Iterator[MboFeatureRow]:
    if max_events is not None and max_events <= 0:
        raise ValueError("max_events must be positive")
    builder = MboFeatureBuilder(symbol)
    for processed, event in enumerate(stream_mbo_events(path, symbol=symbol, batch_size=batch_size), start=1):
        if max_events is not None and processed > max_events:
            break
        row = builder.process(event)
        if row is not None:
            yield row
