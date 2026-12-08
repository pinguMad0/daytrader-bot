from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from daytrader.execution import DECIMAL_QUANTUM, OrderState, canonical_json
from daytrader.execution_store import ExecutionStore

if TYPE_CHECKING:
    from daytrader.ninjatrader_rpc import RpcSnapshot

ACCOUNT_FIRST_PENDING = "account-first reconciliation pending"
ACCOUNT_FIRST_DISCONNECTED = "account-first reconciliation disconnected"
ACCOUNT_FIRST_PROTOCOL_FAILURE = "account-first reconciliation protocol failure"


class AccountObservationStatus(StrEnum):
    CLEAN = "clean"
    MISMATCH = "mismatch"


@dataclass(frozen=True)
class AccountReconciliationReport:
    session: str
    sequence: int
    status: AccountObservationStatus
    reasons: tuple[str, ...]


def _optional_decimal(value: object) -> Decimal | None:
    return None if value is None else Decimal(str(value))


def _same_decimal(left: Decimal | None, right: Decimal | None) -> bool:
    if left is None or right is None:
        return left is right
    return left.quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN) == right.quantize(
        DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN
    )


def native_order_non_oco_terms_match(order: dict[str, Any], vendor: dict[str, Any]) -> bool:
    if order["leg"] == "entry":
        expected_action = "Buy" if order["side"] == "buy" else "SellShort"
    else:
        expected_action = "BuyToCover" if order["side"] == "buy" else "Sell"
    expected_type = {"limit": "Limit", "stop_market": "StopMarket"}.get(str(order["order_type"]))
    expected_tif = {"ioc": "Ioc", "gtc": "Gtc"}.get(str(order["time_in_force"]))
    return (
        vendor["quantity"] == order["quantity"]
        and vendor["action"] == expected_action
        and vendor["order_type"] == expected_type
        and vendor["time_in_force"] == expected_tif
        and _same_decimal(vendor["limit_price"], _optional_decimal(order["limit_price"]))
        and _same_decimal(vendor["stop_price"], _optional_decimal(order["stop_price"]))
    )


def native_order_terms_match(order: dict[str, Any], vendor: dict[str, Any]) -> bool:
    return native_order_non_oco_terms_match(order, vendor) and vendor["oco"] == order["oco"]


class AccountFirstReconciler:
    """Read-only account audit; never mutates execution-derived orders or positions."""

    def __init__(self, store: ExecutionStore) -> None:
        self.store = store
        if self.store.pause_reason is None:
            self.store.pause(ACCOUNT_FIRST_PENDING)

    def block_disconnect(self) -> None:
        if self.store.pause_reason in {None, ACCOUNT_FIRST_PENDING}:
            self.store.pause(ACCOUNT_FIRST_DISCONNECTED)

    def block_protocol_failure(self) -> None:
        if self.store.pause_reason in {None, ACCOUNT_FIRST_PENDING}:
            self.store.pause(ACCOUNT_FIRST_PROTOCOL_FAILURE)

    @staticmethod
    def _observation_payload(snapshot: RpcSnapshot) -> str:
        return canonical_json(
            {
                "session": snapshot.session,
                "run_epoch": snapshot.run_epoch,
                "sequence": snapshot.sequence,
                "account_alias": snapshot.snapshot.account_alias,
                "instrument": snapshot.snapshot.instrument,
                "signed_position": snapshot.snapshot.signed_position,
                "average_price": snapshot.average_price,
                "position_average_ambiguous": snapshot.position_average_ambiguous,
                "order_status": snapshot.order_status,
                "price_status": snapshot.price_status,
                "simulation_reset": snapshot.simulation_reset,
                "atomic": snapshot.is_atomic,
                "foreign_order_count": snapshot.foreign_order_count,
                "foreign_execution_count": snapshot.foreign_execution_count,
                "orders": snapshot.orders,
                "executions": snapshot.executions,
            }
        )

    def _local_state(
        self, snapshot: RpcSnapshot
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        account = snapshot.snapshot.account_alias
        instrument = snapshot.snapshot.instrument
        state = self.store.canonical_state()
        orders: dict[str, dict[str, Any]] = {}
        for row in state["orders"]:
            payload = json.loads(row["payload"])
            if payload["account_alias"] == account and payload["instrument"] == instrument:
                orders[row["client_order_id"]] = {"row": row, "payload": payload}
        executions: dict[str, dict[str, Any]] = {}
        for row in state["executions"]:
            if row["account_alias"] != account:
                continue
            payload = json.loads(row["payload"])
            owner = orders.get(payload["client_order_id"])
            if owner is not None:
                executions[row["execution_id"]] = payload
        return orders, executions

    def _compare_order(
        self,
        local: dict[str, Any],
        vendor: dict[str, Any],
        reasons: set[str],
    ) -> None:
        row = local["row"]
        payload = dict(local["payload"])
        native_oco = self.store.native_atm_oco(str(payload["intent_id"]))
        if native_oco is not None and payload["leg"] in {"stop", "target"}:
            payload["oco"] = native_oco
        if row["state"] != vendor["state"]:
            reasons.add("owned_order_state_mismatch")
        if int(row["filled_quantity"]) != vendor["filled"] or not _same_decimal(
            Decimal(row["average_fill_price"]) if row["average_fill_price"] is not None else None,
            vendor["average_fill_price"],
        ):
            reasons.add("owned_order_fill_mismatch")
        if not native_order_terms_match(payload, vendor):
            reasons.add("owned_order_terms_mismatch")

    def _mismatch_reasons(self, snapshot: RpcSnapshot) -> tuple[str, ...]:
        reasons: set[str] = set()
        account = snapshot.snapshot.account_alias
        instrument = snapshot.snapshot.instrument
        if self.store.get_position(account, instrument) != snapshot.snapshot.signed_position:
            reasons.add("position_mismatch")
        if not _same_decimal(
            self.store.get_position_average_price(account, instrument),
            snapshot.average_price,
        ):
            reasons.add("position_average_mismatch")
        if snapshot.order_status != "Connected":
            reasons.add("order_feed_disconnected")
        if snapshot.price_status != "Connected":
            reasons.add("price_feed_disconnected")
        if snapshot.simulation_reset:
            reasons.add("simulation_reset")
        if snapshot.position_average_ambiguous:
            reasons.add("position_average_ambiguous")
        if snapshot.foreign_order_count:
            reasons.add("foreign_order_activity")
        if snapshot.foreign_execution_count:
            reasons.add("foreign_execution_activity")

        local_orders, local_executions = self._local_state(snapshot)
        vendor_order_names: set[str] = set()
        for vendor in snapshot.orders:
            name = vendor["name"]
            if name and name in vendor_order_names:
                reasons.add("duplicate_order_identity")
                continue
            vendor_order_names.add(name)
            local = local_orders.get(name)
            if not vendor["correlation_valid"] or local is None:
                reasons.add("foreign_order")
                continue
            self._compare_order(local, vendor, reasons)

        active = {
            OrderState.DISPATCHING.value,
            OrderState.WORKING.value,
            OrderState.PARTIALLY_FILLED.value,
            OrderState.CANCEL_PENDING.value,
            OrderState.UNKNOWN.value,
        }
        for name, local in local_orders.items():
            if local["row"]["state"] in active and name not in vendor_order_names:
                reasons.add("owned_order_missing")

        seen_executions: set[str] = set()
        for vendor in snapshot.executions:
            execution_id = vendor["execution_id"]
            if execution_id in seen_executions:
                reasons.add("duplicate_execution_identity")
            seen_executions.add(execution_id)
            name = vendor["name"]
            if not vendor["correlation_valid"] or name not in local_orders:
                reasons.add("foreign_execution")
                continue
            local = local_executions.get(execution_id)
            if local is None:
                reasons.add("unrecorded_owned_execution")
                continue
            if (
                local["client_order_id"] != name
                or local["side"] != vendor["side"]
                or local["quantity"] != vendor["quantity"]
                or not _same_decimal(Decimal(local["price"]), vendor["price"])
                or not _same_decimal(Decimal(local["commission"]), vendor["commission"])
                or datetime.fromisoformat(local["event_time"]).astimezone(UTC)
                != vendor["time"].astimezone(UTC)
            ):
                reasons.add("execution_identity_mismatch")
        return tuple(sorted(reasons))

    def reconcile(self, snapshot: RpcSnapshot, received_time: datetime) -> AccountReconciliationReport:
        reasons = self._mismatch_reasons(snapshot)
        status = AccountObservationStatus.MISMATCH if reasons else AccountObservationStatus.CLEAN
        self.store.record_account_observation(
            account_alias=snapshot.snapshot.account_alias,
            instrument=snapshot.snapshot.instrument,
            session_id=snapshot.session,
            run_epoch=snapshot.run_epoch,
            sequence=snapshot.sequence,
            payload=self._observation_payload(snapshot),
            status=status.value,
            reasons=reasons,
            received_time=received_time,
        )
        if status is AccountObservationStatus.CLEAN and self.store.pause_reason == ACCOUNT_FIRST_PENDING:
            self.store.clear_pause()
        return AccountReconciliationReport(snapshot.session, snapshot.sequence, status, reasons)
