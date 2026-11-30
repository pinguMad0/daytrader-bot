import json
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.account_reconciliation import AccountFirstReconciler
from daytrader.execution import (
    ExecutionEvent,
    ExecutionOperation,
    OrderEvent,
    OrderState,
    SnapshotResult,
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
