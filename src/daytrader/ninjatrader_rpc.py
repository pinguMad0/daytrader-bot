from __future__ import annotations

import argparse
import contextlib
import json
import sys
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from daytrader.account_reconciliation import (
    AccountFirstReconciler,
    AccountReconciliationReport,
    native_order_non_oco_terms_match,
    native_order_terms_match,
)
from daytrader.execution import (
    ExecutionEvent,
    ExecutionOperation,
    OrderEvent,
    OrderSnapshot,
    OrderState,
    Snapshot,
    SnapshotResult,
    canonical_json,
    payload_hash,
)
from daytrader.execution_store import ExecutionStore
from daytrader.journal import JsonlJournal
from daytrader.locking import SingleWriterLock
from daytrader.models import Side
from daytrader.ninjatrader_service import (
    LifecycleState,
    NativeSnapshotEvidence,
    ReconciliationHealthPolicy,
)
from daytrader.operator_rearm import (
    ACTIVE_ORDER_STATES,
    UNCERTAIN_COMMAND_STATES,
    OperatorRearmCandidate,
    RearmEligibilityError,
    RearmEvidence,
    RearmRequest,
    apply_operator_rearm,
    prepare_operator_rearm,
)

try:
    import pywintypes
    import win32api
    import win32con
    import win32event
    import win32file
    import win32pipe
    import win32security
except ImportError:  # pragma: no cover - exercised only on non-Windows hosts
    pywintypes = None
    win32api = None
    win32con = None
    win32file = None
    win32pipe = None
    win32security = None
    win32event = None

PROTOCOL_VERSION = 1
DEFAULT_PIPE_NAME = "daytrader-reconcile"
DEFAULT_MAX_FRAME_BYTES = 1024 * 1024


class SnapshotValidationError(ValueError):
    pass


def _text(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise SnapshotValidationError(f"{key} must be a non-empty string")
    return value


def _optional_text(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if value is None:
        return ""
    if not isinstance(value, str):
        raise SnapshotValidationError(f"{key} must be a string or null")
    return value


def _integer(payload: dict[str, Any], key: str, *, minimum: int = 0) -> int:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise SnapshotValidationError(f"{key} must be an integer >= {minimum}")
    return value


def _decimal(value: object, *, allow_null: bool = True) -> Decimal | None:
    if value is None and allow_null:
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise SnapshotValidationError("invalid decimal") from exc
    if not result.is_finite():
        raise SnapshotValidationError("decimal must be finite")
    return result


def _time(value: object) -> datetime:
    if not isinstance(value, str):
        raise SnapshotValidationError("timestamp must be a string")
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise SnapshotValidationError("timestamp must be timezone-aware")
        return timestamp.astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise SnapshotValidationError("invalid timestamp") from exc


def _order_state(value: str) -> OrderState:
    mapping = {
        "Initialized": OrderState.DISPATCHING,
        "Submitted": OrderState.DISPATCHING,
        "TriggerPending": OrderState.DISPATCHING,
        "ChangePending": OrderState.WORKING,
        "ChangeSubmitted": OrderState.WORKING,
        "Accepted": OrderState.WORKING,
        "Working": OrderState.WORKING,
        "PartFilled": OrderState.PARTIALLY_FILLED,
        "Filled": OrderState.FILLED,
        "CancelPending": OrderState.CANCEL_PENDING,
        "CancelSubmitted": OrderState.CANCEL_PENDING,
        "Cancelled": OrderState.CANCELLED,
        "Rejected": OrderState.REJECTED,
        "Unknown": OrderState.UNKNOWN,
    }
    try:
        return mapping[value]
    except KeyError as exc:
        raise SnapshotValidationError(f"unsupported order state: {value}") from exc


def _choice(value: str, allowed: set[str], field: str) -> str:
    if value not in allowed:
        raise SnapshotValidationError(f"invalid {field}: {value}")
    return value


@dataclass(frozen=True)
class RpcSnapshot:
    session: str
    run_epoch: int
    sequence: int
    order_status: str
    price_status: str
    simulation_reset: bool
    average_price: Decimal | None
    position_average_ambiguous: bool
    snapshot: Snapshot
    orders: tuple[dict[str, Any], ...]
    executions: tuple[dict[str, Any], ...]
    foreign_order_count: int
    foreign_execution_count: int
    is_atomic: bool = False
    stream_id: str | None = None
    event_high_water: int | None = None


def _canonical_order(raw: object) -> tuple[OrderSnapshot, dict[str, Any]]:
    if not isinstance(raw, dict):
        raise SnapshotValidationError("order entries must be objects")
    name = _optional_text(raw, "name")
    if len(name) > 50:
        raise SnapshotValidationError("order name exceeds 50 characters")
    quantity = _integer(raw, "quantity", minimum=1)
    filled = _integer(raw, "filled")
    average = _decimal(raw.get("average_fill_price"))
    if average is not None and average <= 0:
        raise SnapshotValidationError("average_fill_price must be positive")
    if filled > 0 and average is None:
        raise SnapshotValidationError("filled order requires average_fill_price")
    if filled == 0 and average is not None:
        raise SnapshotValidationError("unfilled order cannot have average_fill_price")
    state = _order_state(_text(raw, "state"))
    order_time = _time(raw.get("time"))
    limit_price = _decimal(raw.get("limit_price"))
    stop_price = _decimal(raw.get("stop_price"))
    if limit_price is not None and limit_price <= 0 or stop_price is not None and stop_price <= 0:
        raise SnapshotValidationError("order prices must be positive")
    oco = raw.get("oco")
    if oco is not None and not isinstance(oco, str):
        raise SnapshotValidationError("oco must be a string or null")
    if oco == "":
        oco = None
    snapshot = OrderSnapshot(name, state, filled, average, order_time)
    canonical = {
        "name": name,
        "order_id": _optional_text(raw, "order_id"),
        "action": _choice(
            _text(raw, "action"),
            {"Buy", "BuyToCover", "Sell", "SellShort"},
            "order action",
        ),
        "order_type": _choice(
            _text(raw, "order_type"),
            {"Market", "Limit", "MIT", "StopMarket", "StopLimit"},
            "order type",
        ),
        "time_in_force": _choice(
            _text(raw, "time_in_force"),
            {"Day", "Gtc", "Gtd", "Ioc", "Opg"},
            "time in force",
        ),
        "state": state.value,
        "quantity": quantity,
        "filled": filled,
        "average_fill_price": average,
        "limit_price": limit_price,
        "stop_price": stop_price,
        "oco": oco,
        "time": order_time,
        "correlation_valid": bool(name),
    }
    return snapshot, canonical


def _canonical_execution(raw: object) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise SnapshotValidationError("execution entries must be objects")
    side = _text(raw, "side")
    if side not in {"buy", "sell"}:
        raise SnapshotValidationError("execution side must be buy or sell")
    quantity = _integer(raw, "quantity", minimum=1)
    price = _decimal(raw.get("price"), allow_null=False)
    commission = _decimal(raw.get("commission"), allow_null=False)
    if price is None or price <= 0 or commission is None or commission < 0:
        raise SnapshotValidationError("invalid execution price or commission")
    name = _optional_text(raw, "name")
    return {
        "execution_id": _text(raw, "execution_id"),
        "name": name,
        "order_id": _optional_text(raw, "order_id"),
        "side": side,
        "quantity": quantity,
        "price": price,
        "commission": commission,
        "time": _time(raw.get("time")),
        "correlation_valid": bool(name),
    }


def validate_snapshot(
    payload: dict[str, Any],
    *,
    expected_account: str,
    expected_instrument: str,
) -> RpcSnapshot:
    if payload.get("type") != "snapshot" or payload.get("version") != PROTOCOL_VERSION:
        raise SnapshotValidationError("invalid snapshot type or protocol version")
    if _text(payload, "account") != expected_account:
        raise SnapshotValidationError("snapshot account does not match the expected account")
    if _text(payload, "instrument") != expected_instrument:
        raise SnapshotValidationError("snapshot instrument does not match the expected instrument")
    if payload.get("atomic") is not False:
        raise SnapshotValidationError("reconciliation snapshots must be explicitly non-atomic")
    session = _text(payload, "session")
    run_epoch = _integer(payload, "run_epoch", minimum=1)
    sequence = _integer(payload, "sequence", minimum=1)
    order_status = _text(payload, "order_status")
    price_status = _text(payload, "price_status")
    reset = payload.get("simulation_reset")
    if not isinstance(reset, bool):
        raise SnapshotValidationError("simulation_reset must be boolean")
    position = payload.get("position")
    if not isinstance(position, dict):
        raise SnapshotValidationError("position must be an object")
    signed_position = _integer(position, "signed_quantity", minimum=-2_147_483_648)
    average_price = _decimal(position.get("average_price"))
    position_average_ambiguous = payload.get("position_average_ambiguous", False)
    if not isinstance(position_average_ambiguous, bool):
        raise SnapshotValidationError("position_average_ambiguous must be boolean")
    if position_average_ambiguous and average_price is not None:
        raise SnapshotValidationError("ambiguous position cannot expose a single average price")
    foreign_order_count = _integer(payload, "foreign_order_count")
    foreign_execution_count = _integer(payload, "foreign_execution_count")

    raw_orders = payload.get("orders")
    raw_executions = payload.get("executions")
    if not isinstance(raw_orders, list) or not isinstance(raw_executions, list):
        raise SnapshotValidationError("orders and executions must be arrays")
    orders: list[OrderSnapshot] = []
    canonical_raw_orders: list[dict[str, Any]] = []
    for raw in raw_orders:
        order, canonical_order = _canonical_order(raw)
        orders.append(order)
        canonical_raw_orders.append(canonical_order)

    canonical_executions = [_canonical_execution(raw) for raw in raw_executions]
    stream_id = payload.get("stream_id")
    high_water = payload.get("event_high_water")
    if (stream_id is None) != (high_water is None):
        raise SnapshotValidationError("stream_id and event_high_water are required together")
    if stream_id is not None:
        stream_id = _text(payload, "stream_id")
        high_water = _integer(payload, "event_high_water")

    snapshot = Snapshot(
        watermark=high_water if high_water is not None else sequence,
        account_alias=expected_account,
        instrument=expected_instrument,
        signed_position=signed_position,
        orders=tuple(orders),
    )
    return RpcSnapshot(
        session=session,
        run_epoch=run_epoch,
        sequence=sequence,
        order_status=order_status,
        price_status=price_status,
        simulation_reset=reset,
        average_price=average_price,
        position_average_ambiguous=position_average_ambiguous,
        snapshot=snapshot,
        orders=tuple(canonical_raw_orders),
        executions=tuple(canonical_executions),
        foreign_order_count=foreign_order_count,
        foreign_execution_count=foreign_execution_count,
        stream_id=stream_id,
        event_high_water=high_water,
    )


@dataclass(frozen=True)
class NativeEventEnvelope:
    kind: str
    stream_id: str
    sequence: int
    event_id: str
    captured_time: datetime
    payload: str
    order: dict[str, Any] | None
    execution: dict[str, Any] | None
    event: OrderEvent | ExecutionEvent | None
    block_reason: str | None


def validate_native_event_envelope(
    payload: dict[str, Any],
    *,
    expected_account: str,
    expected_instrument: str,
    expected_stream_id: str,
) -> NativeEventEnvelope:
    frame_kind = payload.get("type")
    if frame_kind not in {"order_event", "execution_event"} or payload.get("version") != PROTOCOL_VERSION:
        raise SnapshotValidationError("invalid native event type or protocol version")
    if _text(payload, "stream_id") != expected_stream_id:
        raise SnapshotValidationError("native event stream does not match the negotiated stream")
    if _text(payload, "account") != expected_account:
        raise SnapshotValidationError("native event account does not match the expected account")
    if _text(payload, "instrument") != expected_instrument:
        raise SnapshotValidationError("native event instrument does not match the expected instrument")
    sequence = _integer(payload, "sequence", minimum=1)
    event_id = _text(payload, "event_id")
    if event_id != f"{expected_stream_id}.{sequence}":
        raise SnapshotValidationError("event_id does not match its stream and sequence")
    captured_time = _time(payload.get("captured_time"))
    kind = "order" if frame_kind == "order_event" else "execution"
    order: dict[str, Any] | None = None
    execution: dict[str, Any] | None = None
    event: OrderEvent | ExecutionEvent | None = None
    block_reason: str | None = None

    if kind == "order":
        _, order = _canonical_order(payload.get("order"))
        if order["correlation_valid"]:
            event = OrderEvent(
                event_id=event_id,
                sequence=sequence,
                client_order_id=order["name"],
                state=OrderState(order["state"]),
                order_time=order["time"],
                received_time=captured_time,
                vendor_order_id=order["order_id"] or None,
            )
        else:
            block_reason = "foreign_order"
    else:
        raw_execution = payload.get("execution")
        execution = _canonical_execution(raw_execution)
        if not isinstance(raw_execution, dict):
            raise SnapshotValidationError("execution entries must be objects")
        operation_name = _text(raw_execution, "operation")
        operations = {
            "Add": ExecutionOperation.NEW,
            "new": ExecutionOperation.NEW,
            "Update": ExecutionOperation.AMEND,
            "Amend": ExecutionOperation.AMEND,
            "amend": ExecutionOperation.AMEND,
            "Remove": ExecutionOperation.REMOVE,
            "remove": ExecutionOperation.REMOVE,
        }
        try:
            operation = operations[operation_name]
        except KeyError as exc:
            raise SnapshotValidationError(f"unsupported execution operation: {operation_name}") from exc
        if execution["correlation_valid"]:
            event = ExecutionEvent(
                event_id=event_id,
                sequence=sequence,
                execution_id=execution["execution_id"],
                account_alias=expected_account,
                client_order_id=execution["name"],
                side=Side(execution["side"]),
                quantity=execution["quantity"],
                price=execution["price"],
                commission=execution["commission"],
                event_time=execution["time"],
                received_time=captured_time,
                operation=operation,
                vendor_order_id=execution["order_id"] or None,
            )
        else:
            block_reason = "foreign_execution"

    return NativeEventEnvelope(
        kind=kind,
        stream_id=expected_stream_id,
        sequence=sequence,
        event_id=event_id,
        captured_time=captured_time,
        payload=canonical_json(payload),
        order=order,
        execution=execution,
        event=event,
        block_reason=block_reason,
    )


def validate_native_event(
    payload: dict[str, Any],
    *,
    expected_account: str,
    expected_instrument: str,
    expected_stream_id: str,
) -> OrderEvent | ExecutionEvent:
    envelope = validate_native_event_envelope(
        payload,
        expected_account=expected_account,
        expected_instrument=expected_instrument,
        expected_stream_id=expected_stream_id,
    )
    if envelope.event is None:
        raise SnapshotValidationError(f"native {envelope.kind} event has no client order correlation")
    return envelope.event


class SnapshotIngestor:
    def __init__(
        self, journal_directory: Path, account: str, instrument: str, session: str, run_epoch: int
    ) -> None:
        self.session_id = session
        self.run_epoch = run_epoch
        self.last_sequence = 0
        self.last_hash: str | None = None
        self._account = account
        self._instrument = instrument
        self._gap_reason: str | None = None
        self._reset_latched = False
        self._raw = JsonlJournal(journal_directory / "raw.jsonl")
        self._normalized_path = journal_directory / "snapshots.jsonl"
        self._normalized = JsonlJournal(self._normalized_path)
        self._health = JsonlJournal(journal_directory / "health.jsonl")
        self._recover()

    def _recover(self) -> None:
        if not self._normalized_path.exists():
            return
        try:
            lines = self._normalized_path.read_text(encoding="utf-8").splitlines()
        except OSError as exc:
            raise SnapshotValidationError("snapshot journal cannot be read") from exc
        for line_number, line in enumerate(lines, start=1):
            try:
                payload = json.loads(line)
                if not isinstance(payload, dict) or payload.get("type") != "snapshot":
                    raise ValueError("not a snapshot")
            except (json.JSONDecodeError, ValueError) as exc:
                raise SnapshotValidationError(f"corrupt snapshot journal at line {line_number}") from exc
            if (
                payload.get("account") != self._account
                or payload.get("instrument") != self._instrument
                or payload.get("session_id") != self.session_id
                or payload.get("run_epoch") != self.run_epoch
            ):
                continue
            sequence = _integer(payload, "sequence", minimum=1)
            if sequence != self.last_sequence + 1:
                raise SnapshotValidationError(f"corrupt snapshot journal sequence at line {line_number}")
            reset = payload.get("simulation_reset")
            if not isinstance(reset, bool) or self._reset_latched and not reset:
                raise SnapshotValidationError(f"corrupt snapshot journal reset state at line {line_number}")
            digest = payload.get("payload_hash")
            if digest is not None and (
                not isinstance(digest, str)
                or len(digest) != 64
                or any(character not in "0123456789abcdef" for character in digest)
            ):
                raise SnapshotValidationError(f"corrupt snapshot journal hash at line {line_number}")
            self.last_sequence = sequence
            self.last_hash = digest
            self._reset_latched = reset

    def process(self, payload: dict[str, Any], received_time: datetime) -> RpcSnapshot | None:
        snapshot, is_new = self.process_observed(payload, received_time)
        return snapshot if is_new else None

    def process_observed(self, payload: dict[str, Any], received_time: datetime) -> tuple[RpcSnapshot, bool]:
        self._raw.append("ninjatrader_snapshot", received_time=received_time, event=payload)
        if self._gap_reason is not None:
            raise SnapshotValidationError(self._gap_reason)
        try:
            snapshot = validate_snapshot(
                payload,
                expected_account=self._account,
                expected_instrument=self._instrument,
            )
        except SnapshotValidationError as exc:
            self._health.append("snapshot_rejected", reason=str(exc), time=received_time)
            raise
        if snapshot.session != self.session_id:
            raise SnapshotValidationError("snapshot session does not match the negotiated handshake")
        if snapshot.run_epoch != self.run_epoch:
            raise SnapshotValidationError("snapshot run epoch does not match the negotiated handshake")
        digest = payload_hash(canonical_json(payload))
        expected = self.last_sequence + 1
        if snapshot.sequence < expected:
            if snapshot.sequence != self.last_sequence:
                self._gap_reason = "snapshot sequence is older than the last acknowledged snapshot"
            elif digest != self.last_hash:
                self._gap_reason = "snapshot sequence reused with different content"
            else:
                return snapshot, False
            self._health.append("snapshot_duplicate_conflict", reason=self._gap_reason, time=received_time)
            raise SnapshotValidationError(self._gap_reason)
        if snapshot.sequence != expected:
            self._gap_reason = f"snapshot gap: expected {expected}, received {snapshot.sequence}"
            self._health.append(
                "snapshot_gap",
                expected=expected,
                received=snapshot.sequence,
                time=received_time,
            )
            raise SnapshotValidationError(self._gap_reason)
        if self._reset_latched and not snapshot.simulation_reset:
            raise SnapshotValidationError("simulation reset cannot clear without a new handshake/rearm")
        self._reset_latched = self._reset_latched or snapshot.simulation_reset
        self.last_sequence = snapshot.sequence
        self.last_hash = digest
        self._normalized.append(
            "snapshot",
            session_id=snapshot.session,
            run_epoch=snapshot.run_epoch,
            sequence=snapshot.sequence,
            stream_id=snapshot.stream_id,
            event_high_water=snapshot.event_high_water,
            payload_hash=digest,
            account=snapshot.snapshot.account_alias,
            instrument=snapshot.snapshot.instrument,
            signed_position=snapshot.snapshot.signed_position,
            average_price=snapshot.average_price,
            position_average_ambiguous=snapshot.position_average_ambiguous,
            order_status=snapshot.order_status,
            price_status=snapshot.price_status,
            simulation_reset=snapshot.simulation_reset,
            atomic=False,
            foreign_order_count=snapshot.foreign_order_count,
            foreign_execution_count=snapshot.foreign_execution_count,
            orders=snapshot.orders,
            executions=snapshot.executions,
            received_time=received_time,
        )
        return snapshot, True


class _OverlappedOperation:
    def __init__(self, handle: object) -> None:
        if win32event is None or pywintypes is None:
            raise RuntimeError("Windows overlapped I/O is required")
        self._handle = handle
        self._overlapped = pywintypes.OVERLAPPED()
        self._overlapped.hEvent = win32event.CreateEvent(None, True, False, None)
        self._closed = False
        self._cancelled = False
        self._pending = False
        self._done = threading.Event()

    def cancel(self) -> None:
        self._cancelled = True

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        win32file.CloseHandle(self._overlapped.hEvent)
        self._done.set()

    def wait_closed(self, timeout: float) -> bool:
        return self._done.wait(timeout)

    def _is_cancelled(self, cancel_event: threading.Event | None) -> bool:
        return self._cancelled or cancel_event is not None and cancel_event.is_set()

    def _cancel_pending(self) -> None:
        if not self._pending:
            return
        # CancelIo affects I/O issued by the calling thread, so cancellation
        # is performed by the worker waiting on this operation.
        with contextlib.suppress(pywintypes.error):
            win32file.CancelIo(self._handle)

    def _wait(self, cancel_event: threading.Event | None) -> None:
        while True:
            if self._is_cancelled(cancel_event):
                self._cancel_pending()
            result = win32event.WaitForSingleObject(self._overlapped.hEvent, 50)
            if result == win32event.WAIT_OBJECT_0:
                return
            if result != win32event.WAIT_TIMEOUT:
                raise EOFError("named-pipe wait failed")

    def _finish(self, cancel_event: threading.Event | None) -> int:
        try:
            self._wait(cancel_event)
            return win32file.GetOverlappedResult(self._handle, self._overlapped, False)
        except Exception as exc:
            if self._is_cancelled(cancel_event):
                raise EOFError("pipe operation cancelled") from exc
            code = getattr(exc, "winerror", None)
            if code in {109, 232}:
                raise EOFError("named pipe disconnected") from exc
            raise
        finally:
            self._pending = False

    def connect(self, cancel_event: threading.Event | None) -> None:
        if self._is_cancelled(cancel_event):
            raise EOFError("pipe operation cancelled")
        try:
            status = win32pipe.ConnectNamedPipe(self._handle, self._overlapped)
        except Exception as exc:
            status = getattr(exc, "winerror", None)
            if status in {109, 232}:
                raise EOFError("named pipe disconnected") from exc
            if status not in {535, 997}:
                if self._is_cancelled(cancel_event):
                    raise EOFError("pipe operation cancelled") from exc
                raise
        if status != 997:
            return
        self._pending = True
        self._finish(cancel_event)

    def read(self, size: int, cancel_event: threading.Event | None) -> bytes:
        if self._is_cancelled(cancel_event):
            raise EOFError("pipe operation cancelled")
        try:
            status, data = win32file.ReadFile(self._handle, size, self._overlapped)
        except Exception as exc:
            if self._is_cancelled(cancel_event):
                raise EOFError("pipe operation cancelled") from exc
            if getattr(exc, "winerror", None) in {109, 232}:
                raise EOFError("named pipe disconnected") from exc
            raise
        if status == 109:
            raise EOFError("named pipe disconnected")
        if status == 997:
            self._pending = True
            read = self._finish(cancel_event)
        else:
            read = win32file.GetOverlappedResult(self._handle, self._overlapped, False)
        return bytes(data[:read])

    def write(self, data: bytes, cancel_event: threading.Event | None) -> None:
        if self._is_cancelled(cancel_event):
            raise EOFError("pipe operation cancelled")
        try:
            status, written = win32file.WriteFile(self._handle, data, self._overlapped)
        except Exception as exc:
            if self._is_cancelled(cancel_event):
                raise EOFError("pipe operation cancelled") from exc
            if getattr(exc, "winerror", None) in {109, 232}:
                raise EOFError("named pipe disconnected") from exc
            raise
        if status == 997:
            self._pending = True
            written = self._finish(cancel_event)
        else:
            written = win32file.GetOverlappedResult(self._handle, self._overlapped, False)
        if written != len(data):
            raise OSError("partial named-pipe write")


def write_pipe_json(
    handle: object,
    payload: dict[str, Any],
    *,
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    cancel_event: threading.Event | None = None,
) -> None:
    if win32file is None:
        raise RuntimeError("pywin32 is required for named-pipe transport")
    data = (canonical_json(payload) + "\n").encode("utf-8")
    if len(data) > max_frame_bytes:
        raise SnapshotValidationError("pipe frame exceeds configured maximum")
    operation = _OverlappedOperation(handle)
    try:
        operation.write(data, cancel_event)
    finally:
        operation.close()


class PipeJsonReader:
    def __init__(
        self,
        handle: object,
        *,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        cancel_event: threading.Event | None = None,
    ) -> None:
        self._handle = handle
        self._max_frame_bytes = max_frame_bytes
        self._cancel_event = cancel_event
        self._operation: _OverlappedOperation | None = None
        self._buffer = bytearray()

    def cancel(self) -> None:
        if self._operation is not None:
            self._operation.cancel()

    def wait_closed(self, timeout: float) -> bool:
        return self._operation is None or self._operation.wait_closed(timeout)

    def read(self) -> dict[str, Any]:
        if win32file is None:
            raise RuntimeError("pywin32 is required for named-pipe transport")
        while True:
            newline = self._buffer.find(b"\n")
            if newline >= 0:
                frame = bytes(self._buffer[:newline])
                del self._buffer[: newline + 1]
                try:
                    payload = json.loads(frame.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise SnapshotValidationError("invalid pipe JSON") from exc
                if not isinstance(payload, dict):
                    raise SnapshotValidationError("pipe payload must be a JSON object")
                return payload
            if len(self._buffer) > self._max_frame_bytes:
                raise SnapshotValidationError("pipe frame exceeds configured maximum")
            operation = _OverlappedOperation(self._handle)
            self._operation = operation
            try:
                data = operation.read(65536, self._cancel_event)
            finally:
                operation.close()
                self._operation = None
            if not data:
                raise EOFError("named pipe closed without a complete frame")
            self._buffer.extend(data)


def read_pipe_json(handle: object) -> dict[str, Any]:
    return PipeJsonReader(handle).read()


def _pipe_security_attributes() -> object:
    if win32security is None or win32api is None or win32con is None:
        raise RuntimeError("Windows security APIs are required")
    process = win32api.GetCurrentProcess()
    token = win32security.OpenProcessToken(process, win32con.TOKEN_QUERY)
    user_sid = win32security.GetTokenInformation(token, win32security.TokenUser)[0]
    descriptor = win32security.SECURITY_DESCRIPTOR()
    descriptor.SetSecurityDescriptorOwner(user_sid, False)
    dacl = win32security.ACL()
    dacl.AddAccessAllowedAce(
        win32security.ACL_REVISION,
        win32file.GENERIC_READ | win32file.GENERIC_WRITE,
        user_sid,
    )
    descriptor.SetSecurityDescriptorDacl(1, dacl, 0)
    attributes = win32security.SECURITY_ATTRIBUTES()
    attributes.SECURITY_DESCRIPTOR = descriptor
    return attributes


class NamedPipeSnapshotServer:
    def __init__(
        self,
        account: str,
        instrument: str,
        journal_directory: Path,
        pipe_name: str = DEFAULT_PIPE_NAME,
        run_epoch: int = 1,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        observer: Callable[[RpcSnapshot, datetime], None] | None = None,
        event_cursor: int = 0,
        event_observer: Callable[[NativeEventEnvelope], bool | None] | None = None,
        native_observer: Callable[[RpcSnapshot, datetime], None] | None = None,
        receive_started: Callable[[], None] | None = None,
    ) -> None:
        if run_epoch <= 0 or max_frame_bytes <= 0 or event_cursor < 0:
            raise ValueError("run_epoch, frame limit, and event cursor must be valid")
        self.account = account
        self.instrument = instrument
        self.pipe_name = pipe_name
        self.run_epoch = run_epoch
        self.max_frame_bytes = max_frame_bytes
        self.event_cursor = event_cursor
        self._observer = observer
        self._event_observer = event_observer
        self._native_observer = native_observer
        self._receive_started = receive_started
        self._stream_id: str | None = None
        self._journal_directory = journal_directory
        self._cancel_event = threading.Event()
        self._operation: _OverlappedOperation | None = None
        self._ingestor: SnapshotIngestor | None = None
        self._reader: PipeJsonReader | None = None
        self._handle: object | None = None
        self._last_is_new = False

    @property
    def pipe_path(self) -> str:
        return rf"\\.\pipe\{self.pipe_name}"

    @property
    def stream_id(self) -> str | None:
        return self._stream_id

    @property
    def poll_sequence(self) -> int:
        return self._ingestor.last_sequence if self._ingestor is not None else 0

    @property
    def last_is_new(self) -> bool:
        return self._last_is_new

    def __enter__(self) -> NamedPipeSnapshotServer:
        if win32pipe is None:
            raise RuntimeError("pywin32 is required for named-pipe transport")
        self._handle = win32pipe.CreateNamedPipe(
            self.pipe_path,
            win32pipe.PIPE_ACCESS_DUPLEX | win32file.FILE_FLAG_OVERLAPPED,
            win32pipe.PIPE_TYPE_BYTE | win32pipe.PIPE_READMODE_BYTE | win32pipe.PIPE_WAIT,
            1,
            65536,
            65536,
            0,
            _pipe_security_attributes(),
        )
        return self

    def _write_json(self, payload: dict[str, Any]) -> None:
        if self._handle is None:
            raise RuntimeError("server is not open")
        data = (canonical_json(payload) + "\n").encode("utf-8")
        if len(data) > self.max_frame_bytes:
            raise SnapshotValidationError("pipe frame exceeds configured maximum")
        operation = _OverlappedOperation(self._handle)
        self._operation = operation
        try:
            operation.write(data, self._cancel_event)
        finally:
            operation.close()
            self._operation = None

    def accept(self) -> str:
        if self._handle is None:
            raise RuntimeError("server is not open")
        self._operation = _OverlappedOperation(self._handle)
        try:
            self._operation.connect(self._cancel_event)
        finally:
            self._operation.close()
            self._operation = None
        self._reader = PipeJsonReader(
            self._handle,
            max_frame_bytes=self.max_frame_bytes,
            cancel_event=self._cancel_event,
        )
        try:
            self._write_json(
                {
                    "type": "hello",
                    "version": PROTOCOL_VERSION,
                    "run_epoch": self.run_epoch,
                    "role": "read_only",
                    "native_events": True,
                    "event_cursor": self.event_cursor,
                    "account": self.account,
                    "instrument": self.instrument,
                }
            )
        except EOFError as exc:
            raise EOFError("disconnected while sending hello") from exc
        try:
            handshake = self._reader.read()
        except EOFError as exc:
            raise EOFError("disconnected while reading handshake") from exc
        if (
            handshake.get("type") != "handshake"
            or handshake.get("version") != PROTOCOL_VERSION
            or handshake.get("run_epoch") != self.run_epoch
            or handshake.get("account") != self.account
            or handshake.get("instrument") != self.instrument
        ):
            raise SnapshotValidationError("invalid reconciliation handshake")
        session = _text(handshake, "session")
        self._stream_id = _text(handshake, "stream_id") if "stream_id" in handshake else None
        self._ingestor = SnapshotIngestor(
            self._journal_directory,
            self.account,
            self.instrument,
            session,
            self.run_epoch,
        )
        return session

    def receive(self, received_time: datetime) -> RpcSnapshot | NativeEventEnvelope | None:
        if self._handle is None or self._ingestor is None or self._reader is None:
            raise RuntimeError("client has not completed handshake")
        payload = self._reader.read()
        if self._receive_started is not None:
            self._receive_started()
        if payload.get("type") in {"order_event", "execution_event"}:
            if self._stream_id is None or self._event_observer is None:
                raise SnapshotValidationError("native event was not negotiated with an event observer")
            event = validate_native_event_envelope(
                payload,
                expected_account=self.account,
                expected_instrument=self.instrument,
                expected_stream_id=self._stream_id,
            )
            applied = self._event_observer(event)
            self._write_json(
                {
                    "type": "event_ack",
                    "version": PROTOCOL_VERSION,
                    "session": self._ingestor.session_id,
                    "run_epoch": self.run_epoch,
                    "stream_id": self._stream_id,
                    "sequence": event.sequence,
                }
            )
            return event if applied is not False else None

        snapshot, is_new = self._ingestor.process_observed(payload, received_time)
        self._last_is_new = is_new
        if self._stream_id is not None and snapshot.stream_id != self._stream_id:
            raise SnapshotValidationError("native snapshot stream does not match the negotiated stream")
        if snapshot.stream_id is None:
            if self._observer is not None:
                self._observer(snapshot, received_time)
        elif self._native_observer is not None:
            self._native_observer(snapshot, received_time)
        else:
            raise SnapshotValidationError("native snapshot requires a native observer")
        acknowledgement = {
            "type": "snapshot_ack",
            "version": PROTOCOL_VERSION,
            "session": self._ingestor.session_id,
            "run_epoch": self.run_epoch,
            "sequence": _integer(payload, "sequence", minimum=1),
        }
        if snapshot.stream_id is not None:
            acknowledgement["stream_id"] = snapshot.stream_id
            acknowledgement["event_high_water"] = snapshot.event_high_water
        self._write_json(acknowledgement)
        return snapshot if is_new else None

    def close(self) -> None:
        handle = self._handle
        self._handle = None
        if handle is None or win32pipe is None:
            return
        self._cancel_event.set()
        completed = True
        if self._operation is not None:
            self._operation.cancel()
            completed = self._operation.wait_closed(2) and completed
        if self._reader is not None:
            self._reader.cancel()
            completed = self._reader.wait_closed(2) and completed
        if not completed:
            return
        with contextlib.suppress(pywintypes.error):
            win32file.CloseHandle(handle)

    def __exit__(self, *_: object) -> None:
        self.close()


def _order_with_bound_atm_oco(
    store: ExecutionStore,
    order: dict[str, Any],
) -> dict[str, Any]:
    bound_oco = store.native_atm_oco(str(order["intent_id"]))
    if bound_oco is not None and order["leg"] in {"stop", "target"}:
        return {**order, "oco": bound_oco}
    return order


def _atm_entry_ready(store: ExecutionStore, order: dict[str, Any]) -> bool:
    for entry in store.bracket_orders(str(order["intent_id"])):
        if entry["leg"] != "entry":
            continue
        binding = store.native_order_binding(str(entry["client_order_id"]))
        projection = store.get_order_projection(str(entry["client_order_id"]))
        return projection["filled_quantity"] > 0 and binding is not None and bool(binding["terms_valid"])
    return False


def _apply_native_event(
    store: ExecutionStore,
    envelope: NativeEventEnvelope,
    account: str,
    instrument: str,
) -> tuple[bool, str]:
    def blocked(reason: str) -> tuple[bool, str]:
        applied = store.record_blocked_native_event(
            kind=envelope.kind,
            event_id=envelope.event_id,
            sequence=envelope.sequence,
            payload=envelope.payload,
            reason=reason,
        )
        return applied, f"blocked:{reason}"

    replayed = store.native_replay_disposition(
        kind=envelope.kind,
        event_id=envelope.event_id,
        sequence=envelope.sequence,
        payload=envelope.payload,
        event=envelope.event,
    )
    if replayed is not None:
        return False, replayed
    event = envelope.event
    if event is None:
        if envelope.block_reason is None:
            raise SnapshotValidationError("uncorrelated native event has no block reason")
        return blocked(envelope.block_reason)
    order = store.find_order(event.client_order_id)
    if order is None or order["account_alias"] != account or order["instrument"] != instrument:
        return blocked(f"foreign_{envelope.kind}")
    if isinstance(event, OrderEvent):
        if envelope.order is None:
            return blocked("owned_order_terms_mismatch")
        bound_oco = store.native_atm_oco(str(order["intent_id"]))
        is_atm_child = order["leg"] in {"stop", "target"}
        if bound_oco is not None and is_atm_child and envelope.order["oco"] != bound_oco:
            return blocked("owned_atm_oco_mismatch")
        atm_oco: str | None = None
        if (
            is_atm_child
            and bound_oco is None
            and store.native_atm_template(str(order["intent_id"])) is not None
        ):
            if not native_order_non_oco_terms_match(order, envelope.order):
                return blocked("owned_order_terms_mismatch")
            if not _atm_entry_ready(store, order):
                return blocked("owned_atm_entry_not_ready")
            if not envelope.order["oco"] or not envelope.order["oco"].strip():
                return blocked("owned_order_terms_mismatch")
            atm_oco = str(envelope.order["oco"])
        elif not native_order_terms_match(
            _order_with_bound_atm_oco(store, order),
            envelope.order,
        ):
            return blocked("owned_order_terms_mismatch")
        vendor_order_id = envelope.order["order_id"]
        execution_order_ids = store.native_execution_vendor_order_ids(event.client_order_id)
        if vendor_order_id and execution_order_ids and vendor_order_id not in execution_order_ids:
            return blocked("owned_order_binding_mismatch")
        return store.apply_order_event(
            event,
            atm_oco=atm_oco,
            native_payload=envelope.payload,
        ), "projected"

    binding = store.native_order_binding(event.client_order_id)
    if binding is not None and not binding["terms_valid"]:
        reason = binding["reason"]
        if not isinstance(reason, str) or not reason:
            raise SnapshotValidationError("invalid native order binding block reason")
        return blocked(reason)
    if (
        order["leg"] in {"stop", "target"}
        and store.native_atm_template(str(order["intent_id"])) is not None
        and (binding is None or store.native_atm_oco(str(order["intent_id"])) is None)
    ):
        return blocked("owned_atm_child_unbound")
    if binding is not None:
        vendor_order_id = binding["vendor_order_id"]
        execution_order_id = envelope.execution["order_id"] if envelope.execution is not None else ""
        if vendor_order_id and execution_order_id and vendor_order_id != execution_order_id:
            return blocked("owned_order_binding_mismatch")
    return store.apply_execution(event, native_payload=envelope.payload), "projected"


def _owned_native_snapshot(
    store: ExecutionStore,
    snapshot: RpcSnapshot,
    account: str,
    instrument: str,
) -> Snapshot:
    identity_counts: dict[str, int] = {}
    for order in snapshot.orders:
        name = order["name"]
        identity_counts[name] = identity_counts.get(name, 0) + 1
    owned_orders = []
    for order, vendor in zip(snapshot.snapshot.orders, snapshot.orders, strict=True):
        if identity_counts[order.client_order_id] != 1:
            continue
        owned = store.find_order(order.client_order_id)
        if (
            owned is not None
            and owned["account_alias"] == account
            and owned["instrument"] == instrument
            and native_order_terms_match(_order_with_bound_atm_oco(store, owned), vendor)
        ):
            owned_orders.append(order)
    return replace(
        snapshot.snapshot,
        signed_position=store.get_position(account, instrument),
        orders=tuple(owned_orders),
    )


def _rearm_config_hash(args: argparse.Namespace) -> str:
    return payload_hash(
        canonical_json(
            {
                "account_alias": args.account,
                "instrument": args.instrument,
                "pipe_name": args.pipe_name,
                "run_epoch": args.run_epoch,
                "protocol_version": PROTOCOL_VERSION,
            }
        )
    )


def _native_rearm_evidence(
    store: ExecutionStore,
    snapshot: RpcSnapshot,
    result: SnapshotResult,
    report: AccountReconciliationReport,
    config_hash: str,
    received_time: datetime,
) -> RearmEvidence:
    if snapshot.stream_id is None or snapshot.event_high_water is None:
        raise RearmEligibilityError("legacy snapshots cannot prepare operator rearm")
    observation = store._connection.execute(
        "SELECT payload_hash FROM account_observations "
        "WHERE account_alias = ? AND instrument = ? AND session_id = ? AND sequence = ?",
        (
            snapshot.snapshot.account_alias,
            snapshot.snapshot.instrument,
            snapshot.session,
            snapshot.sequence,
        ),
    ).fetchone()
    if observation is None:
        raise RearmEligibilityError("clean account observation was not persisted")
    owned_snapshot = store._connection.execute(
        "SELECT payload_hash FROM snapshots WHERE watermark = ?",
        (snapshot.event_high_water,),
    ).fetchone()
    if owned_snapshot is None:
        raise RearmEligibilityError("owned native snapshot was not persisted")
    working_orders = sum(order["state"] in ACTIVE_ORDER_STATES for order in snapshot.orders)
    unresolved_commands = store._connection.execute(
        "SELECT COUNT(*) AS count FROM commands WHERE state IN (?, ?)",
        tuple(sorted(UNCERTAIN_COMMAND_STATES)),
    ).fetchone()["count"]
    account = snapshot.snapshot.account_alias
    instrument = snapshot.snapshot.instrument
    return RearmEvidence(
        account_alias=account,
        instrument=instrument,
        stream_id=snapshot.stream_id,
        session_id=snapshot.session,
        run_epoch=snapshot.run_epoch,
        config_hash=config_hash,
        protocol_version=PROTOCOL_VERSION,
        observation_sequence=snapshot.sequence,
        observation_payload_hash=observation["payload_hash"],
        observation_status=report.status.value,
        observation_reasons=report.reasons,
        observed_time=received_time,
        snapshot_payload_hash=owned_snapshot["payload_hash"],
        snapshot_result=result,
        new_poll=True,
        native_high_water=snapshot.event_high_water,
        local_signed_position=store.get_position(account, instrument),
        vendor_signed_position=snapshot.snapshot.signed_position,
        local_average_price=store.get_position_average_price(account, instrument),
        vendor_average_price=snapshot.average_price,
        working_order_count=working_orders,
        unresolved_command_count=unresolved_commands,
        feeds_connected=snapshot.order_status == "Connected" and snapshot.price_status == "Connected",
        simulation_reset=snapshot.simulation_reset,
        position_average_ambiguous=snapshot.position_average_ambiguous,
        contiguous_history=store.last_sequence() == snapshot.event_high_water,
    )


def _run(args: argparse.Namespace) -> None:
    received = 0
    execution_db = args.execution_db or args.journal_dir / "execution.db"
    execution_store = ExecutionStore(execution_db)
    reconciler = AccountFirstReconciler(execution_store)
    observed_reports: list[AccountReconciliationReport] = []
    native_results: list[SnapshotResult] = []
    event_dispositions: list[str] = []
    active_stream: list[str] = []
    fresh_poll_sequences: set[int] = set()
    pending_rearm: list[tuple[OperatorRearmCandidate, RearmEvidence]] = []
    rearm_config_hash = _rearm_config_hash(args) if args.rearm else None
    rearm_run_identity = uuid.uuid4().hex if args.rearm else None
    health_policy = ReconciliationHealthPolicy(
        event_cursor=execution_store.last_sequence(),
        pause_reason=execution_store.pause_reason,
        freshness_seconds=args.freshness_seconds,
        initial_backoff_seconds=args.initial_backoff_seconds,
        maximum_backoff_seconds=args.maximum_backoff_seconds,
        monotonic=time.monotonic,
    )
    stop_event = threading.Event()

    def observe(snapshot: RpcSnapshot, received_time: datetime) -> None:
        observed_reports[:] = [reconciler.reconcile(snapshot, received_time)]

    def observe_event(envelope: NativeEventEnvelope) -> bool:
        if not active_stream:
            raise SnapshotValidationError("native event has no negotiated stream")
        execution_store.bind_native_stream(active_stream[0], args.account, args.instrument)
        applied, disposition = _apply_native_event(execution_store, envelope, args.account, args.instrument)
        event_dispositions[:] = [disposition]
        if (
            execution_store.last_sequence() == envelope.sequence
            and health_policy.event_cursor < envelope.sequence
        ):
            if health_policy.state is LifecycleState.REPLAYING:
                health_policy.record_replay_event(envelope.sequence)
            elif health_policy.state is LifecycleState.OBSERVING:
                health_policy.record_native_event(envelope.sequence)
        return applied

    def update_native_health(
        snapshot: RpcSnapshot,
        result: SnapshotResult,
        new_poll: bool,
        current_observation: bool,
    ) -> None:
        if snapshot.event_high_water is None:
            raise SnapshotValidationError("native snapshot requires an event high-water")
        evidence = NativeSnapshotEvidence(
            poll_sequence=snapshot.sequence,
            result=result,
            new_poll=new_poll,
            exact_identities=True,
            stable_stream=True,
            contiguous_history=(
                execution_store.last_sequence() == snapshot.event_high_water
                and execution_store.last_snapshot() == snapshot.event_high_water
            ),
            current_observation=current_observation,
            feeds_connected=(snapshot.order_status == "Connected" and snapshot.price_status == "Connected"),
        )
        if health_policy.state is LifecycleState.REPLAYING:
            health_policy.begin_baseline()
        if health_policy.state is LifecycleState.BASELINE_SYNC:
            if new_poll:
                health_policy.complete_baseline(evidence)
                fresh_poll_sequences.add(snapshot.sequence)
            return
        if health_policy.state is LifecycleState.OBSERVING and health_policy.record_snapshot(evidence):
            fresh_poll_sequences.add(snapshot.sequence)

    def observe_native(snapshot: RpcSnapshot, received_time: datetime) -> None:
        if snapshot.stream_id is None:
            raise SnapshotValidationError("native snapshot requires a stream identity")
        new_poll = server.last_is_new
        execution_store.bind_native_stream(snapshot.stream_id, args.account, args.instrument)
        owned_snapshot = _owned_native_snapshot(execution_store, snapshot, args.account, args.instrument)
        result = execution_store.apply_snapshot(owned_snapshot)
        native_results[:] = [result]
        if result is SnapshotResult.STALE:
            observed_reports.clear()
            update_native_health(snapshot, result, new_poll, False)
            if args.rearm and new_poll:
                raise RearmEligibilityError("stale native snapshot cannot prepare operator rearm")
            return
        report = reconciler.reconcile(snapshot, received_time)
        observed_reports[:] = [report]
        update_native_health(snapshot, result, new_poll, True)
        if args.rearm and new_poll:
            if execution_store.pause_reason is None:
                raise RearmEligibilityError("operator rearm requires an active execution pause")
            assert rearm_config_hash is not None and rearm_run_identity is not None
            evidence = _native_rearm_evidence(
                execution_store,
                snapshot,
                result,
                report,
                rearm_config_hash,
                received_time,
            )
            rearm_request = RearmRequest(
                account_alias=args.account,
                instrument=args.instrument,
                stream_id=snapshot.stream_id,
                session_id=snapshot.session,
                run_epoch=snapshot.run_epoch,
                config_hash=rearm_config_hash,
                protocol_version=PROTOCOL_VERSION,
                run_identity=rearm_run_identity,
                pause_reason=execution_store.pause_reason,
                requested_time=received_time,
                ttl_seconds=args.rearm_ttl_seconds,
            )
            candidate = prepare_operator_rearm(execution_store, rearm_request, evidence)
            pending_rearm[:] = [(candidate, evidence)]

    def handle_disconnect(stage: str, exc: EOFError) -> bool:
        reconciler.block_disconnect()
        execution_store.abort_operator_rearm_candidates(f"{stage} disconnect")
        if args.rearm:
            raise exc
        health_policy.transport_disconnected(str(exc))
        print(
            canonical_json(
                {
                    "status": "disconnected",
                    "stage": stage,
                    "detail": str(exc),
                }
            ),
            flush=True,
        )
        return health_policy.reconnect_after_eof(stop_event.wait)

    def start_native_watchdog(
        server: NamedPipeSnapshotServer,
        *,
        require_fresh_poll: bool,
    ) -> tuple[list[float], threading.Event, threading.Event, threading.Thread]:
        deadline = [time.monotonic() + args.freshness_seconds if require_fresh_poll else float("inf")]
        stale = threading.Event()
        stopped = threading.Event()

        def watch() -> None:
            interval = min(0.1, args.freshness_seconds / 4)
            while not stopped.wait(interval):
                if time.monotonic() >= deadline[0]:
                    stale.set()
                    server.close()
                    return

        thread = threading.Thread(target=watch, daemon=True)
        thread.start()
        return deadline, stale, stopped, thread

    try:
        while args.count == 0 or received < args.count:
            with NamedPipeSnapshotServer(
                account=args.account,
                instrument=args.instrument,
                journal_directory=args.journal_dir,
                pipe_name=args.pipe_name,
                run_epoch=args.run_epoch,
                observer=observe,
                event_cursor=execution_store.last_sequence(),
                event_observer=observe_event,
                native_observer=observe_native,
            ) as server:
                if health_policy.state is not LifecycleState.WAITING:
                    health_policy.wait_for_connection()
                print(canonical_json({"status": "waiting", "pipe": server.pipe_path}), flush=True)
                try:
                    health_policy.begin_handshake()
                    session = server.accept()
                    active_stream[:] = [server.stream_id] if server.stream_id is not None else []
                except EOFError as exc:
                    if handle_disconnect("handshake", exc):
                        continue
                    return
                print(canonical_json({"status": "handshake", "session": session}), flush=True)
                recovered_baseline = (
                    server.poll_sequence > 0
                    and execution_store.last_snapshot() >= 0
                    and execution_store.last_snapshot() == execution_store.last_sequence()
                )
                if server.stream_id is not None:
                    health_policy.recover_native_session(
                        server.poll_sequence,
                        baseline_established=recovered_baseline,
                    )
                deadline, stale, watchdog_stopped, watchdog = (
                    start_native_watchdog(
                        server,
                        require_fresh_poll=recovered_baseline,
                    )
                    if server.stream_id is not None
                    else (
                        [float("inf")],
                        threading.Event(),
                        threading.Event(),
                        None,
                    )
                )
                try:
                    while args.count == 0 or received < args.count:
                        received_time = datetime.now(UTC)
                        result = server.receive(received_time)
                        if result is None:
                            continue
                        if isinstance(result, NativeEventEnvelope):
                            print(
                                canonical_json(
                                    {
                                        "status": "native_event",
                                        "event_type": result.kind,
                                        "event_sequence": result.sequence,
                                        "event_disposition": event_dispositions[0],
                                        "execution_paused": execution_store.is_paused(),
                                    }
                                ),
                                flush=True,
                            )
                            continue
                        snapshot = result
                        if snapshot.sequence in fresh_poll_sequences:
                            deadline[0] = time.monotonic() + args.freshness_seconds
                        received += 1
                        report = observed_reports[0] if observed_reports else None
                        output = {
                            "sequence": snapshot.sequence,
                            "signed_position": snapshot.snapshot.signed_position,
                            "order_status": snapshot.order_status,
                            "price_status": snapshot.price_status,
                            "simulation_reset": snapshot.simulation_reset,
                            "reconciliation": (report.status.value if report is not None else "not_audited"),
                            "reconciliation_reasons": (
                                report.reasons if report is not None else ("stale_native_snapshot",)
                            ),
                            "execution_paused": execution_store.is_paused(),
                            "orders": len(snapshot.orders),
                            "executions": len(snapshot.executions),
                        }
                        if snapshot.stream_id is not None:
                            output["stream_id"] = snapshot.stream_id
                            output["event_high_water"] = snapshot.event_high_water
                            output["native_snapshot_result"] = native_results[0].value
                            output["lifecycle_state"] = health_policy.state.value
                            output["account_view_fresh"] = health_policy.account_view_fresh
                        print(canonical_json(output), flush=True)
                        if pending_rearm:
                            candidate, evidence = pending_rearm[0]
                            print(
                                canonical_json(
                                    {
                                        "status": "rearm_prepared",
                                        "candidate_digest": candidate.digest,
                                    }
                                ),
                                flush=True,
                            )
                            print(
                                "Type the exact rearm candidate digest to apply: ",
                                end="",
                                file=sys.stderr,
                                flush=True,
                            )
                            approval = sys.stdin.readline().strip()
                            if stale.is_set():
                                execution_store.abort_operator_rearm_candidates(
                                    "native transport expired during rearm approval"
                                )
                                raise RearmEligibilityError("native transport expired during rearm approval")
                            if approval != candidate.digest:
                                execution_store.abort_operator_rearm_candidates(
                                    "operator approval did not match candidate digest"
                                )
                                raise RearmEligibilityError(
                                    "operator approval did not match candidate digest"
                                )
                            apply_operator_rearm(
                                execution_store,
                                candidate,
                                evidence,
                                datetime.now(UTC),
                            )
                            print(
                                canonical_json(
                                    {
                                        "status": "rearmed",
                                        "candidate_digest": candidate.digest,
                                    }
                                ),
                                flush=True,
                            )
                            return
                except EOFError as exc:
                    disconnect_error = (
                        EOFError("current native snapshot deadline expired") if stale.is_set() else exc
                    )
                    if handle_disconnect("snapshot", disconnect_error):
                        continue
                    return
                finally:
                    watchdog_stopped.set()
                    if watchdog is not None:
                        watchdog.join(timeout=2)
    except KeyboardInterrupt:
        stop_event.set()
        health_policy.request_stop()
        reconciler.block_disconnect()
        health_policy.complete_stop()
    except Exception:
        health_policy.fail("terminal RPC validation or persistence failure")
        with contextlib.suppress(Exception):
            reconciler.block_protocol_failure()
        raise
    finally:
        stop_event.set()
        if args.rearm:
            with contextlib.suppress(Exception):
                execution_store.abort_operator_rearm_candidates("rearm workflow terminated")
        execution_store.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Read-only NinjaTrader account snapshots over a Windows named pipe."
    )
    parser.add_argument("--account", required=True, help="exact simulation account alias")
    parser.add_argument("--instrument", default="MNQ MAR27")
    parser.add_argument("--pipe-name", default=DEFAULT_PIPE_NAME)
    parser.add_argument("--journal-dir", type=Path, default=Path("runtime/reconciliation"))
    parser.add_argument("--execution-db", type=Path)
    parser.add_argument("--run-epoch", type=int, default=1)
    parser.add_argument("--count", type=int, default=1, help="snapshots to receive; 0 means run until Ctrl+C")
    parser.add_argument("--freshness-seconds", type=float, default=5.0)
    parser.add_argument("--initial-backoff-seconds", type=float, default=0.25)
    parser.add_argument("--maximum-backoff-seconds", type=float, default=2.0)
    parser.add_argument("--rearm-ttl-seconds", type=int, default=30)
    parser.add_argument(
        "--rearm",
        action="store_true",
        help="prepare one eligible native rearm candidate and require exact interactive digest approval",
    )
    args = parser.parse_args()
    if args.run_epoch <= 0 or args.count < 0:
        parser.error("--run-epoch must be positive and --count cannot be negative")
    if (
        args.freshness_seconds <= 0
        or args.initial_backoff_seconds <= 0
        or args.maximum_backoff_seconds < args.initial_backoff_seconds
    ):
        parser.error("freshness/backoff intervals must be positive and maximum must cover initial backoff")
    if not 1 <= args.rearm_ttl_seconds <= 300:
        parser.error("--rearm-ttl-seconds must be between 1 and 300")
    execution_db = (args.execution_db or args.journal_dir / "execution.db").resolve()
    if execution_db.parent != args.journal_dir.resolve():
        parser.error("--execution-db must be directly inside --journal-dir")
    with SingleWriterLock(args.journal_dir / "writer.lock"):
        _run(args)


if __name__ == "__main__":
    main()
