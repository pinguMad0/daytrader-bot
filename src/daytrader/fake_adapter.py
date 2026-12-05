from __future__ import annotations

import json
import os
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path

from daytrader.execution import (
    DECIMAL_QUANTUM,
    ExecutionEvent,
    ExecutionOperation,
    OrderCommand,
    OrderEvent,
    OrderSnapshot,
    OrderState,
    Snapshot,
    canonical_json,
)
from daytrader.models import Side


class AdapterTimeout(RuntimeError):
    pass


@dataclass(frozen=True)
class FakeResponse:
    events: tuple[OrderEvent | ExecutionEvent, ...] = ()
    timeout: bool = False


@dataclass(frozen=True)
class CommandReceipt:
    command_id: str
    payload_hash: str
    run_epoch: int


class DeterministicFakeAdapter:
    """Scriptable adapter with optionally file-backed receipts and stream state."""

    def __init__(self, account_alias: str, instrument: str, path: Path | str | None = None) -> None:
        self.account_alias = account_alias
        self.instrument = instrument
        self.current_epoch = 1
        self._path = Path(path) if path is not None else None
        self._responses: dict[str, FakeResponse] = {}
        self._receipts: dict[str, CommandReceipt] = {}
        self._events: list[OrderEvent | ExecutionEvent] = []
        self._orders: dict[str, OrderSnapshot] = {}
        self._ordered_quantities: dict[str, int] = {}
        self._execution_ids: set[str] = set()
        self._position = 0
        if self._path is not None and self._path.exists():
            self._load()

    def _load(self) -> None:
        assert self._path is not None
        raw = json.loads(self._path.read_text(encoding="utf-8"))
        self.current_epoch = int(raw["current_epoch"])
        self._receipts = {
            item["command_id"]: CommandReceipt(
                item["command_id"], item["payload_hash"], int(item["run_epoch"])
            )
            for item in raw["receipts"]
        }
        self._events = [self._event_from_dict(item) for item in raw["events"]]
        self._orders = {
            item["client_order_id"]: OrderSnapshot(
                client_order_id=item["client_order_id"],
                state=OrderState(item["state"]),
                filled_quantity=int(item["filled_quantity"]),
                average_fill_price=(
                    Decimal(item["average_fill_price"]) if item["average_fill_price"] is not None else None
                ),
                order_time=datetime.fromisoformat(item["order_time"]),
            )
            for item in raw["orders"]
        }
        self._ordered_quantities = {key: int(value) for key, value in raw["ordered_quantities"].items()}
        self._execution_ids = set(raw["execution_ids"])
        self._position = int(raw["position"])

    @staticmethod
    def _event_to_dict(event: OrderEvent | ExecutionEvent) -> dict[str, object]:
        if isinstance(event, OrderEvent):
            return {
                "kind": "order",
                "event_id": event.event_id,
                "sequence": event.sequence,
                "client_order_id": event.client_order_id,
                "state": event.state.value,
                "order_time": event.order_time,
                "received_time": event.received_time,
                "vendor_order_id": event.vendor_order_id,
            }
        return {
            "kind": "execution",
            "event_id": event.event_id,
            "sequence": event.sequence,
            "execution_id": event.execution_id,
            "account_alias": event.account_alias,
            "client_order_id": event.client_order_id,
            "side": event.side.value,
            "quantity": event.quantity,
            "price": event.price,
            "commission": event.commission,
            "event_time": event.event_time,
            "received_time": event.received_time,
            "operation": event.operation.value,
            "vendor_order_id": event.vendor_order_id,
        }

    @staticmethod
    def _event_from_dict(raw: dict[str, object]) -> OrderEvent | ExecutionEvent:
        if raw["kind"] == "order":
            return OrderEvent(
                event_id=str(raw["event_id"]),
                sequence=int(raw["sequence"]),
                client_order_id=str(raw["client_order_id"]),
                state=OrderState(str(raw["state"])),
                order_time=datetime.fromisoformat(str(raw["order_time"])),
                received_time=datetime.fromisoformat(str(raw["received_time"])),
                vendor_order_id=str(raw["vendor_order_id"]) if raw["vendor_order_id"] is not None else None,
            )
        return ExecutionEvent(
            event_id=str(raw["event_id"]),
            sequence=int(raw["sequence"]),
            execution_id=str(raw["execution_id"]),
            account_alias=str(raw["account_alias"]),
            client_order_id=str(raw["client_order_id"]),
            side=Side(str(raw["side"])),
            quantity=int(raw["quantity"]),
            price=Decimal(str(raw["price"])),
            commission=Decimal(str(raw["commission"])),
            event_time=datetime.fromisoformat(str(raw["event_time"])),
            received_time=datetime.fromisoformat(str(raw["received_time"])),
            operation=ExecutionOperation(str(raw["operation"])),
            vendor_order_id=(str(raw["vendor_order_id"]) if raw.get("vendor_order_id") is not None else None),
        )

    def _persist(self) -> None:
        if self._path is None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        payload = canonical_json(
            {
                "current_epoch": self.current_epoch,
                "receipts": [
                    {
                        "command_id": receipt.command_id,
                        "payload_hash": receipt.payload_hash,
                        "run_epoch": receipt.run_epoch,
                    }
                    for receipt in self._receipts.values()
                ],
                "events": [self._event_to_dict(event) for event in self._events],
                "orders": [
                    {
                        "client_order_id": order.client_order_id,
                        "state": order.state.value,
                        "filled_quantity": order.filled_quantity,
                        "average_fill_price": order.average_fill_price,
                        "order_time": order.order_time,
                    }
                    for order in self._orders.values()
                ],
                "ordered_quantities": self._ordered_quantities,
                "execution_ids": sorted(self._execution_ids),
                "position": self._position,
            }
        )
        temporary = self._path.with_suffix(self._path.suffix + ".tmp")
        temporary.write_text(payload, encoding="utf-8")
        os.replace(temporary, self._path)

    def script(self, command_id: str, response: FakeResponse) -> None:
        self._responses[command_id] = response

    def emit(self, event: OrderEvent | ExecutionEvent) -> None:
        sequence = len(self._events) + 1
        emitted = replace(event, sequence=sequence)
        self._events.append(emitted)
        if isinstance(emitted, OrderEvent):
            previous = self._orders.get(emitted.client_order_id)
            self._orders[emitted.client_order_id] = OrderSnapshot(
                client_order_id=emitted.client_order_id,
                state=emitted.state,
                filled_quantity=previous.filled_quantity if previous is not None else 0,
                average_fill_price=previous.average_fill_price if previous is not None else None,
                order_time=emitted.order_time,
            )
            self._persist()
            return

        if emitted.execution_id in self._execution_ids:
            self._persist()
            return
        self._execution_ids.add(emitted.execution_id)

        previous = self._orders.get(emitted.client_order_id)
        previous_quantity = previous.filled_quantity if previous is not None else 0
        previous_average = previous.average_fill_price if previous is not None else None
        new_quantity = previous_quantity + emitted.quantity
        if previous_average is None:
            average = emitted.price
        else:
            average = (
                (previous_average * previous_quantity + emitted.price * emitted.quantity) / new_quantity
            ).quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN)
        ordered_quantity = self._ordered_quantities.get(emitted.client_order_id, 1)
        self._orders[emitted.client_order_id] = OrderSnapshot(
            client_order_id=emitted.client_order_id,
            state=OrderState.FILLED if new_quantity >= ordered_quantity else OrderState.PARTIALLY_FILLED,
            filled_quantity=new_quantity,
            average_fill_price=average,
            order_time=emitted.event_time,
        )
        self._position += emitted.quantity * emitted.side.direction
        self._persist()

    def dispatch(self, command: OrderCommand) -> CommandReceipt:
        if command.run_epoch != self.current_epoch:
            raise RuntimeError("stale run epoch")
        existing = self._receipts.get(command.command_id)
        if existing is not None:
            if existing.payload_hash != command.payload_hash:
                raise ValueError("command ID reused with different payload")
            return existing

        receipt = CommandReceipt(command.command_id, command.payload_hash, self.current_epoch)
        order = json.loads(command.payload)
        self._ordered_quantities[command.client_order_id] = int(order["quantity"])
        self._receipts[command.command_id] = receipt
        self._persist()
        response = self._responses.get(command.command_id, FakeResponse())
        for event in response.events:
            self.emit(event)
        if response.timeout:
            raise AdapterTimeout("simulated timeout after command side effects")
        return receipt

    def probe(self, command_id: str, expected_hash: str, run_epoch: int) -> CommandReceipt | None:
        """Read-only idempotent recovery probe; never emits orders or events."""
        if run_epoch != self.current_epoch:
            raise RuntimeError("stale recovery epoch")
        receipt = self._receipts.get(command_id)
        if receipt is None:
            return None
        if receipt.payload_hash != expected_hash:
            raise ValueError("recovery command hash does not match the durable receipt")
        return receipt

    def restart(self) -> None:
        self.current_epoch += 1
        self._persist()

    def events_since(self, cursor: int) -> tuple[OrderEvent | ExecutionEvent, ...]:
        return tuple(event for event in self._events if event.sequence > cursor)

    def snapshot(
        self,
        *,
        watermark: int | None = None,
        signed_position: int | None = None,
        orders: tuple[OrderSnapshot, ...] | None = None,
    ) -> Snapshot:
        return Snapshot(
            watermark=watermark if watermark is not None else len(self._events),
            account_alias=self.account_alias,
            instrument=self.instrument,
            signed_position=self._position if signed_position is None else signed_position,
            orders=tuple(self._orders.values()) if orders is None else orders,
        )
