from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from daytrader.models import Side

DECIMAL_QUANTUM = Decimal("0.00000001")


def require_aware(timestamp: datetime) -> None:
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")


def require_positive_quantity(quantity: int) -> None:
    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
        raise ValueError("quantity must be a positive integer")


def require_finite(value: Decimal, *, positive: bool = False) -> None:
    if not value.is_finite() or (positive and value <= 0):
        raise ValueError("decimal value must be finite and positive where required")


def canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, default=str, separators=(",", ":"))


def payload_hash(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def new_client_order_id(leg: str) -> str:
    if leg not in {"entry", "stop", "target"}:
        raise ValueError("unsupported order leg")
    return f"dt1.{uuid.uuid4().hex}.{leg}"


class IntentState(StrEnum):
    RECORDED = "recorded"
    RISK_APPROVED = "risk_approved"
    DISPATCH_PENDING = "dispatch_pending"
    DISPATCHING = "dispatching"


class CommandState(StrEnum):
    PENDING = "pending"
    DISPATCHING = "dispatching"
    ACKNOWLEDGED = "acknowledged"
    UNKNOWN = "unknown"


class OrderState(StrEnum):
    NOT_SENT = "not_sent"
    DISPATCHING = "dispatching"
    WORKING = "working"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCEL_PENDING = "cancel_pending"
    CANCELLED = "cancelled"
    REJECTED = "rejected"
    UNKNOWN = "unknown"


class OrderType(StrEnum):
    LIMIT = "limit"
    STOP_MARKET = "stop_market"


class TimeInForce(StrEnum):
    IOC = "ioc"
    GTC = "gtc"


class ExecutionOperation(StrEnum):
    NEW = "new"
    AMEND = "amend"
    REMOVE = "remove"


@dataclass(frozen=True)
class NativeAtmTemplate:
    stop_distance: Decimal
    target_distance: Decimal

    def __post_init__(self) -> None:
        require_finite(self.stop_distance, positive=True)
        require_finite(self.target_distance, positive=True)

    def to_dict(self) -> dict[str, Decimal]:
        return {
            "stop_distance": self.stop_distance,
            "target_distance": self.target_distance,
        }

    @staticmethod
    def from_dict(raw: dict[str, object]) -> NativeAtmTemplate:
        return NativeAtmTemplate(
            stop_distance=Decimal(str(raw["stop_distance"])),
            target_distance=Decimal(str(raw["target_distance"])),
        )


class SnapshotResult(StrEnum):
    APPLIED = "applied"
    DUPLICATE_CLEAN = "duplicate_clean"
    STALE = "stale"
    REJECTED = "rejected"


@dataclass(frozen=True)
class Order:
    client_order_id: str
    intent_id: str
    leg: str
    account_alias: str
    instrument: str
    side: Side
    order_type: OrderType
    time_in_force: TimeInForce
    quantity: int
    limit_price: Decimal | None
    stop_price: Decimal | None
    oco: str | None

    def __post_init__(self) -> None:
        if not self.client_order_id or len(self.client_order_id) > 50:
            raise ValueError("client_order_id must be non-empty and at most 50 characters")
        if not self.intent_id or not self.account_alias or not self.instrument:
            raise ValueError("intent, account, and instrument identities are required")
        if self.leg not in {"entry", "stop", "target"}:
            raise ValueError("unsupported order leg")
        require_positive_quantity(self.quantity)
        for price in (self.limit_price, self.stop_price):
            if price is not None:
                require_finite(price, positive=True)
        if self.order_type is OrderType.LIMIT and self.limit_price is None:
            raise ValueError("limit orders require a limit price")
        if self.order_type is OrderType.STOP_MARKET and self.stop_price is None:
            raise ValueError("stop-market orders require a stop price")

    def to_dict(self) -> dict[str, object]:
        return {
            "client_order_id": self.client_order_id,
            "intent_id": self.intent_id,
            "leg": self.leg,
            "account_alias": self.account_alias,
            "instrument": self.instrument,
            "side": self.side.value,
            "order_type": self.order_type.value,
            "time_in_force": self.time_in_force.value,
            "quantity": self.quantity,
            "limit_price": self.limit_price,
            "stop_price": self.stop_price,
            "oco": self.oco,
        }

    @staticmethod
    def from_dict(raw: dict[str, object]) -> Order:
        return Order(
            client_order_id=str(raw["client_order_id"]),
            intent_id=str(raw["intent_id"]),
            leg=str(raw["leg"]),
            account_alias=str(raw["account_alias"]),
            instrument=str(raw["instrument"]),
            side=Side(str(raw["side"])),
            order_type=OrderType(str(raw["order_type"])),
            time_in_force=TimeInForce(str(raw["time_in_force"])),
            quantity=int(raw["quantity"]),
            limit_price=Decimal(str(raw["limit_price"])) if raw["limit_price"] is not None else None,
            stop_price=Decimal(str(raw["stop_price"])) if raw["stop_price"] is not None else None,
            oco=str(raw["oco"]) if raw["oco"] is not None else None,
        )


@dataclass(frozen=True)
class BracketIntent:
    intent_id: str
    config_hash: str
    created_time: datetime
    decision_time: datetime
    entry: Order
    stop: Order
    target: Order

    def __post_init__(self) -> None:
        require_aware(self.created_time)
        require_aware(self.decision_time)
        if not self.intent_id or not self.config_hash:
            raise ValueError("intent and config identities are required")
        if len({self.entry.intent_id, self.stop.intent_id, self.target.intent_id}) != 1:
            raise ValueError("all order legs must share the intent")
        if self.entry.intent_id != self.intent_id:
            raise ValueError("order legs must reference their bracket intent")
        if self.stop.oco is None or self.stop.oco != self.target.oco:
            raise ValueError("stop and target require one OCO group")

    def orders(self) -> tuple[Order, Order, Order]:
        return self.entry, self.stop, self.target


@dataclass(frozen=True)
class OrderCommand:
    command_id: str
    intent_id: str
    client_order_id: str
    run_epoch: int
    created_time: datetime
    payload: str
    payload_hash: str

    def __post_init__(self) -> None:
        require_aware(self.created_time)
        if not self.command_id or not self.intent_id or not self.client_order_id:
            raise ValueError("command identities are required")
        if self.run_epoch <= 0:
            raise ValueError("run_epoch must be positive")
        if payload_hash(self.payload) != self.payload_hash:
            raise ValueError("command payload hash does not match its payload")


@dataclass(frozen=True)
class OrderEvent:
    event_id: str
    sequence: int
    client_order_id: str
    state: OrderState
    order_time: datetime
    received_time: datetime
    vendor_order_id: str | None = None

    def __post_init__(self) -> None:
        require_aware(self.order_time)
        require_aware(self.received_time)
        if self.sequence <= 0 or not self.event_id or not self.client_order_id:
            raise ValueError("event sequence, identity, and client order are required")


@dataclass(frozen=True)
class ExecutionEvent:
    event_id: str
    sequence: int
    execution_id: str
    account_alias: str
    client_order_id: str
    side: Side
    quantity: int
    price: Decimal
    commission: Decimal
    event_time: datetime
    received_time: datetime
    operation: ExecutionOperation = ExecutionOperation.NEW
    vendor_order_id: str | None = None

    def __post_init__(self) -> None:
        require_aware(self.event_time)
        require_aware(self.received_time)
        if self.sequence <= 0 or not self.event_id or not self.execution_id:
            raise ValueError("event and execution identities are required")
        if not self.account_alias or not self.client_order_id:
            raise ValueError("execution account and client order are required")
        require_positive_quantity(self.quantity)
        require_finite(self.price, positive=True)
        require_finite(self.commission)
        if self.commission < 0:
            raise ValueError("commission cannot be negative")


@dataclass(frozen=True)
class OrderSnapshot:
    client_order_id: str
    state: OrderState
    filled_quantity: int
    average_fill_price: Decimal | None
    order_time: datetime

    def __post_init__(self) -> None:
        require_aware(self.order_time)
        if self.filled_quantity < 0:
            raise ValueError("filled quantity cannot be negative")
        if self.average_fill_price is not None:
            require_finite(self.average_fill_price, positive=True)


@dataclass(frozen=True)
class Snapshot:
    watermark: int
    account_alias: str
    instrument: str
    signed_position: int
    orders: tuple[OrderSnapshot, ...]

    def __post_init__(self) -> None:
        if self.watermark < 0:
            raise ValueError("snapshot watermark cannot be negative")
        if not self.account_alias or not self.instrument:
            raise ValueError("snapshot account and instrument are required")


def build_bracket_intent(
    *,
    account_alias: str,
    instrument: str,
    side: Side,
    entry_limit_price: Decimal,
    stop_price: Decimal,
    target_price: Decimal,
    config_hash: str,
    created_time: datetime,
    decision_time: datetime,
) -> BracketIntent:
    """Build the constrained quantity-one demo bracket; no submission is performed."""
    if instrument.endswith("1!"):
        raise ValueError("continuous symbols are not executable")
    for price in (entry_limit_price, stop_price, target_price):
        require_finite(price, positive=True)
    if side is Side.BUY and not stop_price < entry_limit_price < target_price:
        raise ValueError("long bracket requires stop < entry limit < target")
    if side is Side.SELL and not target_price < entry_limit_price < stop_price:
        raise ValueError("short bracket requires target < entry limit < stop")

    intent_id = uuid.uuid4().hex
    oco = f"dt1o.{uuid.uuid4().hex}"
    exit_side = side.exit_side
    entry = Order(
        new_client_order_id("entry"),
        intent_id,
        "entry",
        account_alias,
        instrument,
        side,
        OrderType.LIMIT,
        TimeInForce.IOC,
        1,
        entry_limit_price,
        None,
        None,
    )
    stop = Order(
        new_client_order_id("stop"),
        intent_id,
        "stop",
        account_alias,
        instrument,
        exit_side,
        OrderType.STOP_MARKET,
        TimeInForce.GTC,
        1,
        None,
        stop_price,
        oco,
    )
    target = Order(
        new_client_order_id("target"),
        intent_id,
        "target",
        account_alias,
        instrument,
        exit_side,
        OrderType.LIMIT,
        TimeInForce.GTC,
        1,
        target_price,
        None,
        oco,
    )
    return BracketIntent(intent_id, config_hash, created_time, decision_time, entry, stop, target)


def build_order_command(order: Order, *, run_epoch: int, created_time: datetime) -> OrderCommand:
    payload = canonical_json(order.to_dict())
    return OrderCommand(
        command_id=uuid.uuid4().hex,
        intent_id=order.intent_id,
        client_order_id=order.client_order_id,
        run_epoch=run_epoch,
        created_time=created_time,
        payload=payload,
        payload_hash=payload_hash(payload),
    )
