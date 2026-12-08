import json
import subprocess
import sys
import threading
import time
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.account_reconciliation import AccountFirstReconciler
from daytrader.execution import (
    ExecutionEvent,
    ExecutionOperation,
    NativeAtmTemplate,
    OrderEvent,
    OrderState,
    SnapshotResult,
    TimeInForce,
    build_bracket_intent,
)
from daytrader.execution_store import ExecutionStore
from daytrader.models import Side
from daytrader.ninjatrader_rpc import (
    NamedPipeSnapshotServer,
    NativeEventEnvelope,
    SnapshotIngestor,
    SnapshotValidationError,
    _apply_native_event,
    _owned_native_snapshot,
    pywintypes,
    read_pipe_json,
    validate_native_event,
    validate_native_event_envelope,
    validate_snapshot,
    win32file,
    win32pipe,
    write_pipe_json,
)

NOW = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"
STREAM = "0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
SESSION = "native-session"


def bracket():
    return build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4990.00"),
        target_price=Decimal("5010.00"),
        config_hash="test-config",
        created_time=NOW,
        decision_time=NOW,
    )


def raw_order(order, *, state="Working", filled=0):
    if order.leg == "entry":
        action = "Buy" if order.side is Side.BUY else "SellShort"
    else:
        action = "BuyToCover" if order.side is Side.BUY else "Sell"
    return {
        "name": order.client_order_id,
        "order_id": "vendor-order-1",
        "action": action,
        "order_type": "Limit" if order.order_type.value == "limit" else "StopMarket",
        "time_in_force": "Ioc" if order.time_in_force.value == "ioc" else "Gtc",
        "state": state,
        "quantity": order.quantity,
        "filled": filled,
        "average_fill_price": "5000.25" if filled else None,
        "limit_price": order.limit_price,
        "stop_price": order.stop_price,
        "oco": order.oco,
        "time": NOW.isoformat(),
    }


def raw_execution(order, *, operation="Add"):
    return {
        "execution_id": "execution-1",
        "name": order.client_order_id,
        "order_id": "vendor-order-1",
        "side": "buy",
        "quantity": 1,
        "price": "5000.25",
        "commission": "0.50",
        "time": NOW.isoformat(),
        "operation": operation,
    }


def atm_fixture(store, *, price="5000.25", side=Side.BUY):
    direction = side.direction
    base = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=side,
        entry_limit_price=Decimal(price),
        stop_price=Decimal(price) - Decimal("50") * direction,
        target_price=Decimal(price) + Decimal("50") * direction,
        config_hash="native-atm-test",
        created_time=NOW,
        decision_time=NOW,
    )
    intent = replace(
        base,
        entry=replace(
            base.entry,
            client_order_id="Entry",
            time_in_force=TimeInForce.GTC,
        ),
        stop=replace(base.stop, client_order_id="Stop1"),
        target=replace(base.target, client_order_id="Target1"),
    )
    store.record_intent(
        intent,
        atm_template=NativeAtmTemplate(
            stop_distance=Decimal("50"),
            target_distance=Decimal("50"),
        ),
    )
    return intent


def atm_order(order, vendor_order_id, oco, *, state="Working", filled=0):
    raw = raw_order(order, state=state, filled=filled)
    raw["order_id"] = vendor_order_id
    raw["oco"] = oco
    return raw


def atm_execution(order, vendor_order_id, execution_id, *, price="5000.25"):
    raw = raw_execution(order)
    raw.update(
        execution_id=execution_id,
        order_id=vendor_order_id,
        side=order.side.value,
        price=price,
    )
    return raw


def apply_frame(store, frame):
    envelope = validate_native_event_envelope(
        frame,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    return _apply_native_event(store, envelope, ACCOUNT, INSTRUMENT)


def native_frame(kind, sequence, payload):
    return {
        "type": kind,
        "version": 1,
        "stream_id": STREAM,
        "sequence": sequence,
        "event_id": f"{STREAM}.{sequence}",
        "account": ACCOUNT,
        "instrument": INSTRUMENT,
        "captured_time": NOW.isoformat(),
        "order" if kind == "order_event" else "execution": payload,
    }


def native_snapshot(order=None, *, sequence=1, high_water=0):
    return {
        "type": "snapshot",
        "version": 1,
        "session": SESSION,
        "run_epoch": 1,
        "sequence": sequence,
        "stream_id": STREAM,
        "event_high_water": high_water,
        "account": ACCOUNT,
        "instrument": INSTRUMENT,
        "order_status": "Connected",
        "price_status": "Connected",
        "simulation_reset": False,
        "atomic": False,
        "foreign_order_count": 0,
        "foreign_execution_count": 0,
        "position": {"signed_quantity": 0, "average_price": None},
        "position_average_ambiguous": False,
        "orders": [] if order is None else [order],
        "executions": [],
    }


def test_native_snapshot_uses_event_high_water_not_poll_sequence() -> None:
    result = validate_snapshot(
        native_snapshot(sequence=7, high_water=3),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )

    assert result.sequence == 7
    assert result.stream_id == STREAM
    assert result.event_high_water == 3
    assert result.snapshot.watermark == 3
    assert result.is_atomic is False


def test_native_snapshot_requires_complete_stream_identity() -> None:
    payload = native_snapshot()
    del payload["event_high_water"]

    with pytest.raises(SnapshotValidationError, match="stream_id and event_high_water"):
        validate_snapshot(payload, expected_account=ACCOUNT, expected_instrument=INSTRUMENT)


def test_native_order_event_preserves_stable_capture_time() -> None:
    intent = bracket()
    payload = native_frame("order_event", 1, raw_order(intent.entry))
    payload["order"]["oco"] = ""
    envelope = validate_native_event_envelope(
        payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    assert envelope.order is not None
    assert envelope.order["oco"] is None

    event = validate_native_event(
        payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert isinstance(event, OrderEvent)
    assert event.client_order_id == intent.entry.client_order_id
    assert event.state is OrderState.WORKING
    assert event.vendor_order_id == "vendor-order-1"
    assert event.received_time == NOW
    assert event.order_time == NOW


def test_native_execution_event_maps_operation_and_rejects_identity_reuse() -> None:
    intent = bracket()
    payload = native_frame("execution_event", 2, raw_execution(intent.entry))

    event = validate_native_event(
        payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert isinstance(event, ExecutionEvent)
    assert event.operation is ExecutionOperation.NEW
    assert event.vendor_order_id == "vendor-order-1"
    assert event.received_time == NOW

    payload["event_id"] = "another-event"
    with pytest.raises(SnapshotValidationError, match="event_id"):
        validate_native_event(
            payload,
            expected_account=ACCOUNT,
            expected_instrument=INSTRUMENT,
            expected_stream_id=STREAM,
        )


def test_native_execution_amend_is_explicitly_supported_by_schema() -> None:
    intent = bracket()
    payload = native_frame("execution_event", 1, raw_execution(intent.entry, operation="Update"))

    event = validate_native_event(
        payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert isinstance(event, ExecutionEvent)
    assert event.operation is ExecutionOperation.AMEND


def test_native_stream_binding_is_persistent_and_rejects_identity_changes(tmp_path: Path) -> None:
    path = tmp_path / "execution.db"
    store = ExecutionStore(path)
    store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
    store.close()

    recovered = ExecutionStore(path)
    recovered.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
    with pytest.raises(ValueError, match="native stream identity"):
        recovered.bind_native_stream("different-stream", ACCOUNT, INSTRUMENT)
    with pytest.raises(ValueError, match="native stream identity"):
        recovered.bind_native_stream(STREAM, "other-account", INSTRUMENT)
    recovered.close()


def test_unbound_nonempty_execution_history_cannot_adopt_a_native_stream() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    store.apply_order_event(
        OrderEvent(
            event_id="fake-1",
            sequence=1,
            client_order_id=intent.entry.client_order_id,
            state=OrderState.WORKING,
            order_time=NOW,
            received_time=NOW,
        )
    )

    with pytest.raises(ValueError, match="unbound event history"):
        store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)


def test_native_event_then_high_water_snapshot_over_real_pipe(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    intent = bracket()
    store = ExecutionStore(tmp_path / "execution.db")
    store.record_intent(intent)
    order_frame = native_frame("order_event", 1, raw_order(intent.entry))

    def event_observer(envelope) -> bool:
        store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
        assert isinstance(envelope.event, OrderEvent)
        return store.apply_order_event(envelope.event)

    def snapshot_observer(snapshot, _received_time) -> None:
        store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
        store.apply_snapshot(snapshot.snapshot)

    server = NamedPipeSnapshotServer(
        ACCOUNT,
        INSTRUMENT,
        tmp_path,
        pipe_name=f"daytrader-native-{id(tmp_path)}",
        event_cursor=store.last_sequence(),
        event_observer=event_observer,
        native_observer=snapshot_observer,
    )
    client_result = {}

    with server:

        def client() -> None:
            handle = win32file.CreateFile(
                server.pipe_path,
                win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                0,
                None,
                win32file.OPEN_EXISTING,
                0,
                None,
            )
            try:
                win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
                hello = read_pipe_json(handle)
                assert hello["native_events"] is True
                assert hello["event_cursor"] == 0
                write_pipe_json(
                    handle,
                    {
                        "type": "handshake",
                        "version": 1,
                        "session": SESSION,
                        "run_epoch": 1,
                        "stream_id": STREAM,
                        "account": ACCOUNT,
                        "instrument": INSTRUMENT,
                    },
                )
                write_pipe_json(handle, order_frame)
                acknowledgement = read_pipe_json(handle)
                assert acknowledgement["type"] == "event_ack"
                assert acknowledgement["sequence"] == 1

                write_pipe_json(handle, order_frame)
                assert read_pipe_json(handle)["type"] == "event_ack"

                write_pipe_json(
                    handle,
                    native_snapshot(raw_order(intent.entry), high_water=1),
                )
                acknowledgement = read_pipe_json(handle)
                assert acknowledgement["type"] == "snapshot_ack"
                assert acknowledgement["event_high_water"] == 1
                client_result["completed"] = True
            finally:
                win32file.CloseHandle(handle)

        thread = threading.Thread(target=client)
        thread.start()
        assert server.accept() == SESSION
        assert isinstance(server.receive(NOW), NativeEventEnvelope)
        assert store.last_sequence() == 1
        assert server.receive(NOW) is None
        assert store.last_sequence() == 1
        snapshot = server.receive(NOW)
        assert snapshot is not None
        thread.join(timeout=5)

    assert thread.is_alive() is False
    assert client_result["completed"] is True
    assert store.last_sequence() == 1
    assert store.last_snapshot() == 1
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.WORKING
    assert store.pause_reason is None


def test_native_reconnect_resumes_cursor_and_deduplicates_stable_retry(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    intent = bracket()
    store = ExecutionStore(tmp_path / "execution.db")
    store.record_intent(intent)
    frame = native_frame("order_event", 1, raw_order(intent.entry))
    pipe_name = f"daytrader-native-recovery-{id(tmp_path)}"

    def event_observer(envelope) -> bool:
        store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
        assert isinstance(envelope.event, OrderEvent)
        return store.apply_order_event(envelope.event)

    def exchange(session: str) -> tuple[int, NativeEventEnvelope | None]:
        cursor = store.last_sequence()
        server = NamedPipeSnapshotServer(
            ACCOUNT,
            INSTRUMENT,
            tmp_path,
            pipe_name=pipe_name,
            event_cursor=cursor,
            event_observer=event_observer,
        )
        with server:

            def client() -> None:
                handle = win32file.CreateFile(
                    server.pipe_path,
                    win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                    0,
                    None,
                    win32file.OPEN_EXISTING,
                    0,
                    None,
                )
                try:
                    win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
                    hello = read_pipe_json(handle)
                    assert hello["event_cursor"] == cursor
                    write_pipe_json(
                        handle,
                        {
                            "type": "handshake",
                            "version": 1,
                            "session": session,
                            "run_epoch": 1,
                            "stream_id": STREAM,
                            "account": ACCOUNT,
                            "instrument": INSTRUMENT,
                        },
                    )
                    write_pipe_json(handle, frame)
                    assert read_pipe_json(handle)["type"] == "event_ack"
                finally:
                    win32file.CloseHandle(handle)

            thread = threading.Thread(target=client)
            thread.start()
            assert server.accept() == session
            result = server.receive(NOW)
            thread.join(timeout=5)
            assert thread.is_alive() is False
            return store.last_sequence(), result

    first_sequence, first_result = exchange(SESSION)
    recovered_sequence, recovered_result = exchange("new-addon-session")

    assert first_sequence == 1
    assert isinstance(first_result, NativeEventEnvelope)
    assert recovered_sequence == 1
    assert recovered_result is None
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.WORKING


def test_native_snapshot_cannot_skip_unprocessed_event_history() -> None:
    store = ExecutionStore(":memory:")
    store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
    snapshot = validate_snapshot(
        native_snapshot(high_water=1),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )

    assert store.apply_snapshot(snapshot.snapshot) is SnapshotResult.REJECTED
    assert store.last_snapshot() == -1
    assert "watermark exceeds" in store.pause_reason


def test_owned_snapshot_ignores_nonatomic_vendor_position_changes_at_same_high_water() -> None:
    store = ExecutionStore(":memory:")
    store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
    first = validate_snapshot(
        native_snapshot(high_water=0),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )
    first_owned = _owned_native_snapshot(store, first, ACCOUNT, INSTRUMENT)
    assert store.apply_snapshot(first_owned) is SnapshotResult.APPLIED

    delayed_payload = native_snapshot(sequence=2, high_water=0)
    delayed_payload["position"] = {"signed_quantity": 1, "average_price": "5000.25"}
    delayed = validate_snapshot(
        delayed_payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )
    delayed_owned = _owned_native_snapshot(store, delayed, ACCOUNT, INSTRUMENT)

    assert delayed_owned.signed_position == 0
    assert store.apply_snapshot(delayed_owned) is SnapshotResult.DUPLICATE_CLEAN
    report = AccountFirstReconciler(store).reconcile(delayed, NOW)
    assert report.status.value == "mismatch"
    assert "position_mismatch" in report.reasons
    assert "position_average_mismatch" in report.reasons


def test_execution_after_terms_mismatched_order_remains_blocked() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    mismatched = raw_order(intent.entry)
    mismatched["time_in_force"] = "Day"
    order_envelope = validate_native_event_envelope(
        native_frame("order_event", 1, mismatched),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    assert _apply_native_event(store, order_envelope, ACCOUNT, INSTRUMENT) == (
        True,
        "blocked:owned_order_terms_mismatch",
    )
    execution_envelope = validate_native_event_envelope(
        native_frame("execution_event", 2, raw_execution(intent.entry)),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert _apply_native_event(store, execution_envelope, ACCOUNT, INSTRUMENT) == (
        True,
        "blocked:owned_order_terms_mismatch",
    )
    projection = store.get_order_projection(intent.entry.client_order_id)
    assert projection["state"] is OrderState.NOT_SENT
    assert projection["filled_quantity"] == 0
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert store.last_sequence() == 2
    assert [row["event_type"] for row in store.canonical_state()["raw_events"]] == [
        "blocked_order",
        "blocked_execution",
    ]
    assert "owned_order_terms_mismatch" in store.pause_reason


def test_execution_first_is_allowed_before_matching_order_update() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    execution_envelope = validate_native_event_envelope(
        native_frame("execution_event", 1, raw_execution(intent.entry)),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    assert _apply_native_event(store, execution_envelope, ACCOUNT, INSTRUMENT) == (True, "projected")
    order_envelope = validate_native_event_envelope(
        native_frame("order_event", 2, raw_order(intent.entry, state="Filled", filled=1)),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert _apply_native_event(store, order_envelope, ACCOUNT, INSTRUMENT) == (True, "projected")
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.FILLED
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1


def test_order_after_execution_first_with_conflicting_vendor_order_id_is_blocked() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    execution_envelope = validate_native_event_envelope(
        native_frame("execution_event", 1, raw_execution(intent.entry)),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    assert _apply_native_event(store, execution_envelope, ACCOUNT, INSTRUMENT) == (True, "projected")
    mismatched_order = raw_order(intent.entry, state="Filled", filled=1)
    mismatched_order["order_id"] = "different-vendor-order"
    order_envelope = validate_native_event_envelope(
        native_frame("order_event", 2, mismatched_order),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert _apply_native_event(store, order_envelope, ACCOUNT, INSTRUMENT) == (
        True,
        "blocked:owned_order_binding_mismatch",
    )
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.FILLED
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert [row["event_type"] for row in store.canonical_state()["raw_events"]] == [
        "execution",
        "blocked_order",
    ]
    assert "owned_order_binding_mismatch" in store.pause_reason


def test_execution_with_conflicting_vendor_order_id_is_blocked() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    order_envelope = validate_native_event_envelope(
        native_frame("order_event", 1, raw_order(intent.entry)),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    assert _apply_native_event(store, order_envelope, ACCOUNT, INSTRUMENT) == (True, "projected")
    raw_fill = raw_execution(intent.entry)
    raw_fill["order_id"] = "different-vendor-order"
    execution_envelope = validate_native_event_envelope(
        native_frame("execution_event", 2, raw_fill),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert _apply_native_event(store, execution_envelope, ACCOUNT, INSTRUMENT) == (
        True,
        "blocked:owned_order_binding_mismatch",
    )
    assert store.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 0
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert "owned_order_binding_mismatch" in store.pause_reason


def test_native_owned_exit_flattens_and_projects_sibling_cancellation() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    exit_fill = raw_execution(intent.stop)
    exit_fill.update(execution_id="execution-2", side="sell", price="4990.00")
    frames = (
        native_frame("execution_event", 1, raw_execution(intent.entry)),
        native_frame("order_event", 2, raw_order(intent.entry, state="Filled", filled=1)),
        native_frame("execution_event", 3, exit_fill),
        native_frame("order_event", 4, raw_order(intent.stop, state="Filled", filled=1)),
        native_frame("order_event", 5, raw_order(intent.target, state="Cancelled")),
    )

    for frame in frames:
        envelope = validate_native_event_envelope(
            frame,
            expected_account=ACCOUNT,
            expected_instrument=INSTRUMENT,
            expected_stream_id=STREAM,
        )
        assert _apply_native_event(store, envelope, ACCOUNT, INSTRUMENT) == (True, "projected")

    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert store.get_position_average_price(ACCOUNT, INSTRUMENT) is None
    assert store.get_order_projection(intent.stop.client_order_id)["state"] is OrderState.FILLED
    assert store.get_order_projection(intent.target.client_order_id)["state"] is OrderState.CANCELLED
    assert store.pause_reason is None


def test_native_owned_exit_restart_deduplicates_replayed_events(tmp_path: Path) -> None:
    path = tmp_path / "native-execution.db"
    store = ExecutionStore(path)
    intent = bracket()
    store.record_intent(intent)
    exit_fill = raw_execution(intent.stop)
    exit_fill.update(execution_id="execution-2", side="sell", price="4990.00")
    frames = (
        native_frame("execution_event", 1, raw_execution(intent.entry)),
        native_frame("order_event", 2, raw_order(intent.entry, state="Filled", filled=1)),
        native_frame("execution_event", 3, exit_fill),
        native_frame("order_event", 4, raw_order(intent.stop, state="Filled", filled=1)),
        native_frame("order_event", 5, raw_order(intent.target, state="Cancelled")),
    )
    for frame in frames:
        envelope = validate_native_event_envelope(
            frame,
            expected_account=ACCOUNT,
            expected_instrument=INSTRUMENT,
            expected_stream_id=STREAM,
        )
        assert _apply_native_event(store, envelope, ACCOUNT, INSTRUMENT) == (True, "projected")
    before = store.canonical_state()
    store.close()

    recovered = ExecutionStore(path)
    for frame in frames:
        envelope = validate_native_event_envelope(
            frame,
            expected_account=ACCOUNT,
            expected_instrument=INSTRUMENT,
            expected_stream_id=STREAM,
        )
        assert _apply_native_event(recovered, envelope, ACCOUNT, INSTRUMENT) == (False, "projected")

    assert recovered.canonical_state() == before
    assert recovered.get_position(ACCOUNT, INSTRUMENT) == 0
    assert recovered.last_sequence() == 5


def test_native_dual_exit_fills_preserve_exposure_and_pause() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    stop_fill = raw_execution(intent.stop)
    stop_fill.update(execution_id="execution-2", side="sell", price="4990.00")
    target_fill = raw_execution(intent.target)
    target_fill.update(execution_id="execution-3", side="sell", price="5010.00")

    for sequence, raw_fill in enumerate(
        (raw_execution(intent.entry), stop_fill, target_fill),
        start=1,
    ):
        envelope = validate_native_event_envelope(
            native_frame("execution_event", sequence, raw_fill),
            expected_account=ACCOUNT,
            expected_instrument=INSTRUMENT,
            expected_stream_id=STREAM,
        )
        assert _apply_native_event(store, envelope, ACCOUNT, INSTRUMENT) == (True, "projected")

    assert store.get_position(ACCOUNT, INSTRUMENT) == -1
    assert store.get_position_average_price(ACCOUNT, INSTRUMENT) == Decimal("5010.00")
    assert store.get_order_projection(intent.stop.client_order_id)["state"] is OrderState.FILLED
    assert store.get_order_projection(intent.target.client_order_id)["state"] is OrderState.FILLED
    assert "both bracket exits" in store.pause_reason


def test_atm_children_bind_fill_aligned_shared_oco_and_survive_restart(tmp_path: Path) -> None:
    path = tmp_path / "atm-native.db"
    store = ExecutionStore(path)
    intent = atm_fixture(store)
    entry = intent.entry
    stop = intent.stop
    target = intent.target
    entry_fill = atm_execution(entry, "vendor-entry", "execution-entry", price="5000.00")
    stop_fill = atm_execution(stop, "vendor-stop", "execution-stop", price="4950.00")
    stop_working = atm_order(stop, "vendor-stop", "native-oco-1")
    stop_working["stop_price"] = "4950.00"
    target_working = atm_order(target, "vendor-target", "native-oco-1")
    target_working["limit_price"] = "5050.00"
    stop_filled = atm_order(stop, "vendor-stop", "native-oco-1", state="Filled", filled=1)
    stop_filled.update(stop_price="4950.00", average_fill_price="4950.00")
    target_cancelled = atm_order(target, "vendor-target", "native-oco-1", state="Cancelled")
    target_cancelled["limit_price"] = "5050.00"
    frames = (
        native_frame("order_event", 1, atm_order(entry, "vendor-entry", None)),
        native_frame("execution_event", 2, entry_fill),
        native_frame("order_event", 3, atm_order(entry, "vendor-entry", None, state="Filled", filled=1)),
        native_frame("order_event", 4, stop_working),
        native_frame("order_event", 5, target_working),
        native_frame("execution_event", 6, stop_fill),
        native_frame("order_event", 7, stop_filled),
        native_frame("order_event", 8, target_cancelled),
    )

    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")

    assert Decimal(store.find_order(stop.client_order_id)["stop_price"]) == Decimal("4950.00")
    assert Decimal(store.find_order(target.client_order_id)["limit_price"]) == Decimal("5050.00")
    assert store.native_atm_oco(intent.intent_id) == "native-oco-1"
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert store.get_order_projection(stop.client_order_id)["state"] is OrderState.FILLED
    assert store.get_order_projection(target.client_order_id)["state"] is OrderState.CANCELLED

    entry_snapshot = atm_order(entry, "vendor-entry", None, state="Filled", filled=1)
    entry_snapshot["average_fill_price"] = "5000.00"
    stop_snapshot = dict(stop_filled)
    snapshot_payload = native_snapshot(high_water=8)
    snapshot_payload["orders"] = [entry_snapshot, stop_snapshot, target_cancelled]
    snapshot_payload["executions"] = [entry_fill, stop_fill]
    snapshot = validate_snapshot(
        snapshot_payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )
    owned = _owned_native_snapshot(store, snapshot, ACCOUNT, INSTRUMENT)
    assert len(owned.orders) == 3
    assert store.apply_snapshot(owned) is SnapshotResult.APPLIED
    report = AccountFirstReconciler(store).reconcile(snapshot, NOW)
    assert report.status.value == "clean"
    before = store.canonical_state()
    store.close()

    recovered = ExecutionStore(path)
    assert recovered.native_atm_oco(intent.intent_id) == "native-oco-1"
    for frame in frames:
        assert apply_frame(recovered, frame) == (False, "projected")
    assert recovered.canonical_state() == before
    assert recovered.get_position(ACCOUNT, INSTRUMENT) == 0


def test_short_atm_lifecycle_aligns_prices_and_replays_after_restart(tmp_path: Path) -> None:
    path = tmp_path / "short-atm-native.db"
    store = ExecutionStore(path)
    intent = atm_fixture(store, side=Side.SELL)
    entry_fill = atm_execution(intent.entry, "vendor-entry", "execution-entry", price="5000.50")
    target_fill = atm_execution(intent.target, "vendor-target", "execution-target", price="4950.50")
    stop_working = atm_order(intent.stop, "vendor-stop", "native-oco-short")
    stop_working["stop_price"] = "5050.50"
    target_working = atm_order(intent.target, "vendor-target", "native-oco-short")
    target_working["limit_price"] = "4950.50"
    target_filled = atm_order(
        intent.target,
        "vendor-target",
        "native-oco-short",
        state="Filled",
        filled=1,
    )
    target_filled.update(limit_price="4950.50", average_fill_price="4950.50")
    stop_cancelled = atm_order(intent.stop, "vendor-stop", "native-oco-short", state="Cancelled")
    stop_cancelled["stop_price"] = "5050.50"
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, entry_fill),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
        native_frame("order_event", 4, stop_working),
        native_frame("order_event", 5, target_working),
        native_frame("execution_event", 6, target_fill),
        native_frame("order_event", 7, target_filled),
        native_frame("order_event", 8, stop_cancelled),
    )

    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")

    assert Decimal(store.find_order(intent.stop.client_order_id)["stop_price"]) == Decimal("5050.50")
    assert Decimal(store.find_order(intent.target.client_order_id)["limit_price"]) == Decimal("4950.50")
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert store.get_order_projection(intent.target.client_order_id)["state"] is OrderState.FILLED
    assert store.get_order_projection(intent.stop.client_order_id)["state"] is OrderState.CANCELLED
    entry_snapshot = atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
    entry_snapshot["average_fill_price"] = "5000.50"
    snapshot_payload = native_snapshot(high_water=8)
    snapshot_payload["orders"] = [entry_snapshot, stop_cancelled, target_filled]
    snapshot_payload["executions"] = [entry_fill, target_fill]
    snapshot = validate_snapshot(
        snapshot_payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )
    owned = _owned_native_snapshot(store, snapshot, ACCOUNT, INSTRUMENT)
    assert len(owned.orders) == 3
    assert store.apply_snapshot(owned) is SnapshotResult.APPLIED
    assert AccountFirstReconciler(store).reconcile(snapshot, NOW).status.value == "clean"
    before = store.canonical_state()
    store.close()

    recovered = ExecutionStore(path)
    for frame in frames:
        assert apply_frame(recovered, frame) == (False, "projected")
    assert recovered.canonical_state() == before


def open_atm_position(store, *, side=Side.BUY):
    intent = atm_fixture(store, side=side)
    entry_fill = atm_execution(intent.entry, "vendor-entry", "execution-entry")
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, entry_fill),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
        native_frame("order_event", 4, atm_order(intent.stop, "vendor-stop", "native-oco-open")),
        native_frame("order_event", 5, atm_order(intent.target, "vendor-target", "native-oco-open")),
    )
    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")
    return intent, frames, entry_fill


@pytest.mark.parametrize(
    ("side", "expected_position"),
    [(Side.BUY, 1), (Side.SELL, -1)],
)
def test_atm_open_position_recovers_working_children_and_reconciles_clean(
    tmp_path: Path,
    side: Side,
    expected_position: int,
) -> None:
    path = tmp_path / "atm-open-recovery.db"
    store = ExecutionStore(path)
    intent, frames, entry_fill = open_atm_position(store, side=side)
    store.close()

    recovered = ExecutionStore(path)
    assert recovered.get_position(ACCOUNT, INSTRUMENT) == expected_position
    assert recovered.native_atm_oco(intent.intent_id) == "native-oco-open"
    snapshot_payload = native_snapshot(high_water=5)
    snapshot_payload["position"] = {
        "signed_quantity": expected_position,
        "average_price": "5000.25",
    }
    snapshot_payload["orders"] = [
        atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1),
        atm_order(intent.stop, "vendor-stop", "native-oco-open"),
        atm_order(intent.target, "vendor-target", "native-oco-open"),
    ]
    snapshot_payload["executions"] = [entry_fill]
    snapshot = validate_snapshot(
        snapshot_payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )
    owned = _owned_native_snapshot(recovered, snapshot, ACCOUNT, INSTRUMENT)
    assert len(owned.orders) == 3
    assert recovered.apply_snapshot(owned) is SnapshotResult.APPLIED
    report = AccountFirstReconciler(recovered).reconcile(snapshot, NOW)
    assert report.status.value == "clean"
    assert report.reasons == ()
    before = recovered.canonical_state()

    for frame in frames:
        assert apply_frame(recovered, frame) == (False, "projected")
    assert recovered.canonical_state() == before
    assert recovered.get_position_average_price(ACCOUNT, INSTRUMENT) == Decimal("5000.25")


def test_atm_open_recovery_missing_working_child_pauses_account_audit(tmp_path: Path) -> None:
    path = tmp_path / "atm-missing-child.db"
    store = ExecutionStore(path)
    intent, _, entry_fill = open_atm_position(store)
    store.close()

    recovered = ExecutionStore(path)
    snapshot_payload = native_snapshot(high_water=5)
    snapshot_payload["position"] = {"signed_quantity": 1, "average_price": "5000.25"}
    snapshot_payload["orders"] = [
        atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1),
        atm_order(intent.stop, "vendor-stop", "native-oco-open"),
    ]
    snapshot_payload["executions"] = [entry_fill]
    snapshot = validate_snapshot(
        snapshot_payload,
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )
    owned = _owned_native_snapshot(recovered, snapshot, ACCOUNT, INSTRUMENT)
    assert len(owned.orders) == 2

    assert recovered.apply_snapshot(owned) is SnapshotResult.APPLIED
    report = AccountFirstReconciler(recovered).reconcile(snapshot, NOW)
    assert report.status.value == "mismatch"
    assert "owned_order_missing" in report.reasons
    assert recovered.is_paused()
    assert recovered.get_order_projection(intent.target.client_order_id)["state"] is OrderState.WORKING
    assert recovered.get_position(ACCOUNT, INSTRUMENT) == 1
    assert recovered.last_snapshot() == 5


def test_atm_child_requires_filled_terms_valid_entry() -> None:
    store = ExecutionStore(":memory:")
    intent = atm_fixture(store)

    assert apply_frame(
        store,
        native_frame("order_event", 1, atm_order(intent.stop, "vendor-stop", "native-oco-1")),
    ) == (True, "blocked:owned_atm_entry_not_ready")
    assert store.native_atm_oco(intent.intent_id) is None
    assert store.get_order_projection(intent.stop.client_order_id)["state"] is OrderState.NOT_SENT


def test_atm_execution_before_child_binding_is_blocked() -> None:
    store = ExecutionStore(":memory:")
    intent = atm_fixture(store)
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, atm_execution(intent.entry, "vendor-entry", "execution-entry")),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
    )
    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")

    assert apply_frame(
        store,
        native_frame(
            "execution_event",
            4,
            atm_execution(intent.stop, "vendor-stop", "execution-stop", price="4950.25"),
        ),
    ) == (True, "blocked:owned_atm_child_unbound")
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert store.get_order_projection(intent.stop.client_order_id)["filled_quantity"] == 0


def test_atm_sibling_with_conflicting_oco_is_blocked() -> None:
    store = ExecutionStore(":memory:")
    intent = atm_fixture(store)
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, atm_execution(intent.entry, "vendor-entry", "execution-entry")),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
        native_frame("order_event", 4, atm_order(intent.stop, "vendor-stop", "native-oco-1")),
    )
    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")

    assert apply_frame(
        store,
        native_frame("order_event", 5, atm_order(intent.target, "vendor-target", "native-oco-2")),
    ) == (True, "blocked:owned_atm_oco_mismatch")
    assert store.native_atm_oco(intent.intent_id) == "native-oco-1"
    assert store.get_order_projection(intent.target.client_order_id)["state"] is OrderState.NOT_SENT


def test_atm_replay_preserves_blocked_disposition_after_later_binding(tmp_path: Path) -> None:
    path = tmp_path / "atm-blocked-replay.db"
    store = ExecutionStore(path)
    intent = atm_fixture(store)
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, atm_execution(intent.entry, "vendor-entry", "execution-entry")),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
    )
    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")
    premature_execution = native_frame(
        "execution_event",
        4,
        atm_execution(intent.stop, "vendor-stop", "execution-stop", price="4950.25"),
    )
    assert apply_frame(store, premature_execution) == (True, "blocked:owned_atm_child_unbound")
    assert apply_frame(
        store,
        native_frame("order_event", 5, atm_order(intent.stop, "vendor-stop", "native-oco-1")),
    ) == (True, "projected")
    before = store.canonical_state()
    store.close()

    recovered = ExecutionStore(path)
    assert apply_frame(recovered, premature_execution) == (False, "blocked:owned_atm_child_unbound")
    assert recovered.canonical_state() == before


def test_atm_replay_preserves_projected_disposition_after_later_conflict(tmp_path: Path) -> None:
    path = tmp_path / "atm-projected-replay.db"
    store = ExecutionStore(path)
    intent = atm_fixture(store)
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, atm_execution(intent.entry, "vendor-entry", "execution-entry")),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
        native_frame("order_event", 4, atm_order(intent.stop, "vendor-stop", "native-oco-1")),
    )
    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")
    stop_execution = native_frame(
        "execution_event",
        5,
        atm_execution(intent.stop, "vendor-stop", "execution-stop", price="4950.25"),
    )
    assert apply_frame(store, stop_execution) == (True, "projected")
    assert apply_frame(
        store,
        native_frame("order_event", 6, atm_order(intent.stop, "vendor-other", "native-oco-1")),
    ) == (True, "blocked:owned_order_binding_mismatch")
    before = store.canonical_state()
    store.close()

    recovered = ExecutionStore(path)
    assert apply_frame(recovered, stop_execution) == (False, "projected")
    assert recovered.canonical_state() == before


@pytest.mark.parametrize("oco", [None, "", "   "])
def test_atm_missing_oco_is_durable_blocked_evidence(tmp_path: Path, oco) -> None:
    path = tmp_path / "atm-missing-oco.db"
    store = ExecutionStore(path)
    intent = atm_fixture(store)
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, atm_execution(intent.entry, "vendor-entry", "execution-entry")),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
    )
    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")
    malformed = native_frame("order_event", 4, atm_order(intent.stop, "vendor-stop", oco))
    assert apply_frame(store, malformed) == (True, "blocked:owned_order_terms_mismatch")
    assert store.native_atm_oco(intent.intent_id) is None
    before = store.canonical_state()
    store.close()

    recovered = ExecutionStore(path)
    assert apply_frame(recovered, malformed) == (False, "blocked:owned_order_terms_mismatch")
    assert recovered.canonical_state() == before


@pytest.mark.parametrize(
    ("field", "value"),
    [("oco", "changed-oco"), ("action", "Buy"), ("stop_price", "1.00")],
)
def test_atm_projected_replay_rejects_altered_native_terms(
    tmp_path: Path,
    field: str,
    value: str,
) -> None:
    path = tmp_path / "atm-altered-replay.db"
    store = ExecutionStore(path)
    intent = atm_fixture(store)
    frames = (
        native_frame("order_event", 1, atm_order(intent.entry, "vendor-entry", None)),
        native_frame("execution_event", 2, atm_execution(intent.entry, "vendor-entry", "execution-entry")),
        native_frame(
            "order_event", 3, atm_order(intent.entry, "vendor-entry", None, state="Filled", filled=1)
        ),
    )
    for frame in frames:
        assert apply_frame(store, frame) == (True, "projected")
    bound_order = native_frame("order_event", 4, atm_order(intent.stop, "vendor-stop", "native-oco-1"))
    assert apply_frame(store, bound_order) == (True, "projected")
    before = store.canonical_state()
    store.close()

    recovered = ExecutionStore(path)
    altered = {**bound_order, "order": dict(bound_order["order"])}
    altered["order"][field] = value
    with pytest.raises(ValueError, match="different content"):
        apply_frame(recovered, altered)
    assert recovered.canonical_state() == before


def test_terms_mismatched_snapshot_cannot_mutate_owned_projection() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    event = validate_native_event(
        native_frame("order_event", 1, raw_order(intent.entry)),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    assert isinstance(event, OrderEvent)
    store.apply_order_event(event)
    mismatched = raw_order(intent.entry, state="Cancelled")
    mismatched["limit_price"] = "4999.75"
    snapshot = validate_snapshot(
        native_snapshot(mismatched, high_water=1),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
    )

    owned = _owned_native_snapshot(store, snapshot, ACCOUNT, INSTRUMENT)
    assert owned.orders == ()
    assert store.apply_snapshot(owned) is SnapshotResult.APPLIED
    report = AccountFirstReconciler(store).reconcile(snapshot, NOW)

    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.WORKING
    assert report.status.value == "mismatch"
    assert "owned_order_terms_mismatch" in report.reasons
    assert "owned_order_state_mismatch" in report.reasons


def test_duplicate_owned_snapshot_identity_cannot_mutate_projection() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    event = validate_native_event(
        native_frame("order_event", 1, raw_order(intent.entry)),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )
    assert isinstance(event, OrderEvent)
    store.apply_order_event(event)
    cancelled = raw_order(intent.entry, state="Cancelled")
    payload = native_snapshot(cancelled, high_water=1)
    payload["orders"] = [cancelled, cancelled]
    snapshot = validate_snapshot(payload, expected_account=ACCOUNT, expected_instrument=INSTRUMENT)

    owned = _owned_native_snapshot(store, snapshot, ACCOUNT, INSTRUMENT)
    assert owned.orders == ()
    assert store.apply_snapshot(owned) is SnapshotResult.APPLIED
    report = AccountFirstReconciler(store).reconcile(snapshot, NOW)

    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.WORKING
    assert "duplicate_order_identity" in report.reasons


def test_short_bracket_events_and_snapshot_use_native_actions() -> None:
    store = ExecutionStore(":memory:")
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.SELL,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("5010.00"),
        target_price=Decimal("4990.00"),
        config_hash="test-config",
        created_time=NOW,
        decision_time=NOW,
    )
    store.record_intent(intent)
    for sequence, order in enumerate(intent.orders(), start=1):
        event = validate_native_event(
            native_frame("order_event", sequence, raw_order(order)),
            expected_account=ACCOUNT,
            expected_instrument=INSTRUMENT,
            expected_stream_id=STREAM,
        )
        assert isinstance(event, OrderEvent)
        store.apply_order_event(event)
    payload = native_snapshot(high_water=3)
    payload["orders"] = [raw_order(order) for order in intent.orders()]
    snapshot = validate_snapshot(payload, expected_account=ACCOUNT, expected_instrument=INSTRUMENT)

    owned = _owned_native_snapshot(store, snapshot, ACCOUNT, INSTRUMENT)
    assert len(owned.orders) == 3
    assert store.apply_snapshot(owned) is SnapshotResult.APPLIED
    report = AccountFirstReconciler(store).reconcile(snapshot, NOW)

    assert report.status.value == "clean"
    assert report.reasons == ()
    assert store.pause_reason is None


def test_blank_foreign_event_preserves_blocked_raw_evidence() -> None:
    intent = bracket()
    raw = raw_order(intent.entry)
    raw["name"] = ""

    envelope = validate_native_event_envelope(
        native_frame("order_event", 1, raw),
        expected_account=ACCOUNT,
        expected_instrument=INSTRUMENT,
        expected_stream_id=STREAM,
    )

    assert envelope.event is None
    assert envelope.block_reason == "foreign_order"
    assert envelope.order is not None
    assert envelope.order["correlation_valid"] is False
    assert '"name":""' in envelope.payload


def test_blocked_native_event_commits_cursor_and_pause_without_projection() -> None:
    store = ExecutionStore(":memory:")
    payload = '{"type":"order_event","sequence":1}'

    assert store.record_blocked_native_event(
        kind="order",
        event_id=f"{STREAM}.1",
        sequence=1,
        payload=payload,
        reason="foreign_order",
    )
    assert store.last_sequence() == 1
    assert store.canonical_state()["raw_events"][0]["event_type"] == "blocked_order"
    assert store.canonical_state()["orders"] == []
    assert store.canonical_state()["positions"] == []
    assert store.pause_reason == "native event blocked: foreign_order"

    assert not store.record_blocked_native_event(
        kind="order",
        event_id=f"{STREAM}.1",
        sequence=1,
        payload=payload,
        reason="foreign_order",
    )
    assert store.last_sequence() == 1
    with pytest.raises(ValueError, match="different content"):
        store.record_blocked_native_event(
            kind="order",
            event_id=f"{STREAM}.1",
            sequence=1,
            payload='{"changed":true}',
            reason="foreign_order",
        )
    assert store.last_sequence() == 1


def test_native_cli_commits_owned_event_before_clean_high_water_audit(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    intent = bracket()
    store = ExecutionStore(tmp_path / "execution.db")
    store.record_intent(intent)
    store.close()
    pipe_name = f"daytrader-native-cli-{id(tmp_path)}"
    pipe_path = rf"\\.\pipe\{pipe_name}"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "daytrader.ninjatrader_rpc",
            "--account",
            ACCOUNT,
            "--instrument",
            INSTRUMENT,
            "--pipe-name",
            pipe_name,
            "--journal-dir",
            str(tmp_path),
            "--count",
            "1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    def connect():
        deadline = time.monotonic() + 5
        while True:
            try:
                return win32file.CreateFile(
                    pipe_path,
                    win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                    0,
                    None,
                    win32file.OPEN_EXISTING,
                    0,
                    None,
                )
            except pywintypes.error as exc:
                if exc.winerror not in {2, 231} or time.monotonic() >= deadline:
                    raise
                time.sleep(0.02)

    try:
        handle = connect()
        try:
            win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
            assert read_pipe_json(handle)["event_cursor"] == 0
            write_pipe_json(
                handle,
                {
                    "type": "handshake",
                    "version": 1,
                    "session": SESSION,
                    "run_epoch": 1,
                    "stream_id": STREAM,
                    "account": ACCOUNT,
                    "instrument": INSTRUMENT,
                },
            )
            write_pipe_json(handle, native_frame("order_event", 1, raw_order(intent.entry)))
            assert read_pipe_json(handle)["type"] == "event_ack"
            write_pipe_json(handle, native_snapshot(raw_order(intent.entry), high_water=1))
            assert read_pipe_json(handle)["type"] == "snapshot_ack"
        finally:
            win32file.CloseHandle(handle)
        stdout, stderr = process.communicate(timeout=10)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)

    assert process.returncode == 0, stderr
    events = [json.loads(line) for line in stdout.splitlines()]
    assert any(event.get("status") == "native_event" for event in events)
    snapshot_event = next(event for event in events if event.get("sequence") == 1)
    assert snapshot_event["native_snapshot_result"] == "applied"
    assert snapshot_event["event_high_water"] == 1
    assert snapshot_event["reconciliation"] == "clean"
    assert snapshot_event["execution_paused"] is False

    recovered = ExecutionStore(tmp_path / "execution.db")
    assert recovered.last_sequence() == 1
    assert recovered.last_snapshot() == 1
    assert recovered.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.WORKING
    recovered.close()


def test_native_cli_records_foreign_event_and_audits_full_snapshot(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    intent = bracket()
    foreign_order = raw_order(intent.entry)
    foreign_order["name"] = ""
    pipe_name = f"daytrader-native-foreign-cli-{id(tmp_path)}"
    pipe_path = rf"\\.\pipe\{pipe_name}"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "daytrader.ninjatrader_rpc",
            "--account",
            ACCOUNT,
            "--instrument",
            INSTRUMENT,
            "--pipe-name",
            pipe_name,
            "--journal-dir",
            str(tmp_path),
            "--count",
            "1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    def connect():
        deadline = time.monotonic() + 5
        while True:
            try:
                return win32file.CreateFile(
                    pipe_path,
                    win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                    0,
                    None,
                    win32file.OPEN_EXISTING,
                    0,
                    None,
                )
            except pywintypes.error as exc:
                if exc.winerror not in {2, 231} or time.monotonic() >= deadline:
                    raise
                time.sleep(0.02)

    try:
        handle = connect()
        try:
            win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
            assert read_pipe_json(handle)["event_cursor"] == 0
            write_pipe_json(
                handle,
                {
                    "type": "handshake",
                    "version": 1,
                    "session": SESSION,
                    "run_epoch": 1,
                    "stream_id": STREAM,
                    "account": ACCOUNT,
                    "instrument": INSTRUMENT,
                },
            )
            write_pipe_json(handle, native_frame("order_event", 1, foreign_order))
            assert read_pipe_json(handle)["type"] == "event_ack"
            write_pipe_json(handle, native_snapshot(foreign_order, high_water=1))
            assert read_pipe_json(handle)["type"] == "snapshot_ack"
        finally:
            win32file.CloseHandle(handle)
        stdout, stderr = process.communicate(timeout=10)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)

    assert process.returncode == 0, stderr
    events = [json.loads(line) for line in stdout.splitlines()]
    native_event = next(event for event in events if event.get("status") == "native_event")
    assert native_event["event_disposition"] == "blocked:foreign_order"
    assert native_event["execution_paused"] is True
    snapshot_event = next(event for event in events if event.get("sequence") == 1)
    assert snapshot_event["native_snapshot_result"] == "applied"
    assert snapshot_event["event_high_water"] == 1
    assert snapshot_event["reconciliation"] == "mismatch"
    assert "foreign_order" in snapshot_event["reconciliation_reasons"]
    assert snapshot_event["execution_paused"] is True

    recovered = ExecutionStore(tmp_path / "execution.db")
    state = recovered.canonical_state()
    assert recovered.last_sequence() == 1
    assert recovered.last_snapshot() == 1
    assert state["raw_events"][0]["event_type"] == "blocked_order"
    assert state["orders"] == []
    assert state["positions"] == []
    recovered.close()


def test_native_event_observer_failure_prevents_acknowledgement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    intent = bracket()

    def fail_observer(event) -> None:
        raise RuntimeError("event commit failed")

    server = NamedPipeSnapshotServer(
        ACCOUNT,
        INSTRUMENT,
        tmp_path,
        event_observer=fail_observer,
    )
    server._handle = object()
    server._stream_id = STREAM
    server._ingestor = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, SESSION, 1)

    class Reader:
        def read(self):
            return native_frame("order_event", 1, raw_order(intent.entry))

    server._reader = Reader()
    acknowledgements = []
    monkeypatch.setattr(server, "_write_json", acknowledgements.append)

    with pytest.raises(RuntimeError, match="event commit failed"):
        server.receive(NOW)
    assert acknowledgements == []
