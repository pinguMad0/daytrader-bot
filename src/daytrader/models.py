from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum


class Side(StrEnum):
    BUY = "buy"
    SELL = "sell"

    @property
    def direction(self) -> int:
        return 1 if self is Side.BUY else -1

    @property
    def exit_side(self) -> Side:
        return Side.SELL if self is Side.BUY else Side.BUY


@dataclass(frozen=True)
class Instrument:
    symbol: str
    tick_size: Decimal
    tick_value: Decimal
    point_value: Decimal

    def validate_price(self, price: Decimal) -> None:
        if price <= 0 or price % self.tick_size != 0:
            raise ValueError(f"{price} is not a valid {self.symbol} price on the {self.tick_size} tick grid")


MNQ = Instrument(
    symbol="MNQ",
    tick_size=Decimal("0.25"),
    tick_value=Decimal("0.50"),
    point_value=Decimal("2"),
)


@dataclass(frozen=True)
class Quote:
    symbol: str
    bid: Decimal
    ask: Decimal
    event_time: datetime
    received_time: datetime
    sequence: int

    def __post_init__(self) -> None:
        if self.bid <= 0 or self.ask < self.bid:
            raise ValueError("quote requires positive prices and ask >= bid")
        for value in (self.event_time, self.received_time):
            if value.tzinfo is None or value.utcoffset() is None:
                raise ValueError("quote timestamps must be timezone-aware")
        if self.received_time < self.event_time:
            raise ValueError("received_time cannot precede event_time")


@dataclass(frozen=True)
class BracketOrder:
    client_order_id: str
    symbol: str
    side: Side
    quantity: int
    stop_price: Decimal
    target_price: Decimal

    def __post_init__(self) -> None:
        if not self.client_order_id.strip():
            raise ValueError("client_order_id is required")
        if self.quantity <= 0:
            raise ValueError("quantity must be positive")


@dataclass(frozen=True)
class RiskLimits:
    max_quantity: int = 3
    max_loss_per_trade: Decimal = Decimal("150")
    max_daily_loss: Decimal = Decimal("300")
    max_trades_per_day: int = 3
    max_quote_age: timedelta = timedelta(seconds=5)


@dataclass(frozen=True)
class Position:
    client_order_id: str
    side: Side
    quantity: int
    entry_price: Decimal
    stop_price: Decimal
    target_price: Decimal
    entry_time: datetime


@dataclass(frozen=True)
class Fill:
    client_order_id: str
    side: Side
    quantity: int
    price: Decimal
    time: datetime
    commission: Decimal
    reason: str
