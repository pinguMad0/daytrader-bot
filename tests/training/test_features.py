from __future__ import annotations

from decimal import Decimal

import pytest

from daytrader.mbo import MboEvent
from daytrader.training.features import MboFeatureBuilder

PRICE_SENTINEL = 9_223_372_036_854_775_807


def event(
    action: str,
    *,
    order_id: int = 0,
    side: str = "N",
    price: str | None = None,
    size: int = 0,
    ts_recv_ns: int = 1,
    sequence: int = 1,
    flags: int = 128,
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
            "flags": flags,
            "ts_in_delta": 0,
            "sequence": sequence,
            "symbol": "MNQM5",
        }
    )


def test_feature_builder_emits_only_packet_complete_causal_rows() -> None:
    builder = MboFeatureBuilder("MNQM5")
    assert builder.process(event("R", flags=8)) is None
    assert builder.process(event("A", order_id=1, side="B", price="17485.50", size=3, flags=0)) is None

    row = builder.process(
        event("A", order_id=2, side="A", price="17485.75", size=4, ts_recv_ns=2, sequence=2)
    )

    assert row is not None
    assert row.ts_recv_ns == 2
    assert row.midprice == Decimal("17485.625")
    assert len(row.features) == 18
    assert row.features[0] == pytest.approx(1.0)
    assert row.features[1] == pytest.approx(1.3862943611)
    assert row.features[2] == pytest.approx(1.6094379124)
    assert row.features[3] == pytest.approx(-1 / 7)
    assert row.features[4] == pytest.approx(1.0986122887)
    assert row.features[8] == 1.0
    assert row.features[16] == 1.0


def test_feature_builder_tracks_signed_trade_size_and_price_offset() -> None:
    builder = MboFeatureBuilder("MNQM5")
    builder.process(event("A", order_id=1, side="B", price="17485.50", size=3))
    builder.process(event("A", order_id=2, side="A", price="17485.75", size=4, ts_recv_ns=2, sequence=2))

    row = builder.process(
        event("T", order_id=3, side="A", price="17485.75", size=2, ts_recv_ns=3, sequence=3)
    )

    assert row is not None
    assert row.features[5] == pytest.approx(1.0986122887)
    assert row.features[6] == pytest.approx(-1.0986122887)
    assert row.features[7] == pytest.approx(0.5)
    assert row.features[12] == 1.0
    assert row.features[16] == 1.0
