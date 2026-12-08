import threading
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.account_reconciliation import (
    ACCOUNT_FIRST_DISCONNECTED,
    ACCOUNT_FIRST_PENDING,
    ACCOUNT_FIRST_PROTOCOL_FAILURE,
    AccountFirstReconciler,
    AccountObservationStatus,
)
from daytrader.execution import (
    ExecutionEvent,
    Order,
    OrderEvent,
    OrderState,
    build_bracket_intent,
)
from daytrader.execution_store import ExecutionStore
from daytrader.models import Side
from daytrader.ninjatrader_rpc import (
    NamedPipeSnapshotServer,
    read_pipe_json,
    validate_snapshot,
    win32file,
    win32pipe,
    write_pipe_json,
)

NOW = datetime(2026, 11, 25, 20, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"


def raw_snapshot(sequence: int = 1) -> dict[str, object]:
    return {
        "type": "snapshot",
        "version": 1,
        "session": "session-a",
        "run_epoch": 1,
        "sequence": sequence,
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
        "orders": [],
        "executions": [],
    }


def rpc_snapshot(payload: dict[str, object]):
    return validate_snapshot(payload, expected_account=ACCOUNT, expected_instrument=INSTRUMENT)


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


def vendor_order(order: Order, state: str = "Working", filled: int = 0) -> dict[str, object]:
    return {
        "name": order.client_order_id,
        "order_id": "vendor-order-1",
        "action": "Buy" if order.side is Side.BUY else "Sell",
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


def execution_event(order: Order) -> ExecutionEvent:
    return ExecutionEvent(
        event_id="transport-1",
        sequence=1,
        execution_id="execution-1",
        account_alias=ACCOUNT,
        client_order_id=order.client_order_id,
        side=order.side,
        quantity=1,
        price=Decimal("5000.25"),
        commission=Decimal("0.50"),
        event_time=NOW,
        received_time=NOW,
    )


def vendor_execution(event: ExecutionEvent) -> dict[str, object]:
    return {
        "execution_id": event.execution_id,
        "name": event.client_order_id,
        "order_id": "vendor-order-1",
        "side": event.side.value,
        "quantity": event.quantity,
        "price": event.price,
        "commission": event.commission,
        "time": event.event_time.isoformat(),
    }


def test_flat_empty_account_establishes_clean_baseline() -> None:
    store = ExecutionStore(":memory:")
    reconciler = AccountFirstReconciler(store)
    assert store.pause_reason == ACCOUNT_FIRST_PENDING

    report = reconciler.reconcile(rpc_snapshot(raw_snapshot()), NOW)

    assert report.status is AccountObservationStatus.CLEAN
    assert report.reasons == ()
    assert store.pause_reason is None
    observations = store.canonical_state()["account_observations"]
    assert len(observations) == 1
    assert observations[0]["status"] == "clean"


@pytest.mark.parametrize(
    ("method", "expected_reason"),
    [
        ("block_disconnect", ACCOUNT_FIRST_DISCONNECTED),
        ("block_protocol_failure", ACCOUNT_FIRST_PROTOCOL_FAILURE),
    ],
)
def test_initial_pending_does_not_mask_transport_failure(
    method: str,
    expected_reason: str,
) -> None:
    store = ExecutionStore(":memory:")
    reconciler = AccountFirstReconciler(store)
    assert store.pause_reason == ACCOUNT_FIRST_PENDING

    getattr(reconciler, method)()
    report = reconciler.reconcile(rpc_snapshot(raw_snapshot()), NOW)

    assert report.status is AccountObservationStatus.CLEAN
    assert store.pause_reason == expected_reason


def test_position_mismatch_persists_after_a_later_clean_poll() -> None:
    store = ExecutionStore(":memory:")
    reconciler = AccountFirstReconciler(store)
    nonzero = raw_snapshot()
    nonzero["position"] = {"signed_quantity": 1, "average_price": "5000.25"}

    first = reconciler.reconcile(rpc_snapshot(nonzero), NOW)
    second = reconciler.reconcile(rpc_snapshot(raw_snapshot(2)), NOW + timedelta(seconds=1))

    assert first.status is AccountObservationStatus.MISMATCH
    assert "position_mismatch" in first.reasons
    assert second.status is AccountObservationStatus.CLEAN
    assert "position_mismatch" in store.pause_reason


def test_foreign_orders_and_executions_fail_closed() -> None:
    store = ExecutionStore(":memory:")
    reconciler = AccountFirstReconciler(store)
    intent = bracket()
    payload = raw_snapshot()
    payload["orders"] = [vendor_order(intent.entry)]
    event = execution_event(intent.entry)
    payload["executions"] = [vendor_execution(event)]

    report = reconciler.reconcile(rpc_snapshot(payload), NOW)

    assert report.status is AccountObservationStatus.MISMATCH
    assert "foreign_order" in report.reasons
    assert "foreign_execution" in report.reasons
    assert store.is_paused()


def test_matching_owned_working_order_is_clean() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    store.apply_order_event(
        OrderEvent(
            event_id="working-1",
            sequence=1,
            client_order_id=intent.entry.client_order_id,
            state=OrderState.WORKING,
            order_time=NOW,
            received_time=NOW,
            vendor_order_id="vendor-order-1",
        )
    )
    payload = raw_snapshot()
    payload["orders"] = [vendor_order(intent.entry)]

    report = AccountFirstReconciler(store).reconcile(rpc_snapshot(payload), NOW)

    assert report.status is AccountObservationStatus.CLEAN
    assert report.reasons == ()


def test_matching_execution_filled_order_and_position_are_clean() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    event = execution_event(intent.entry)
    store.apply_execution(event)
    payload = raw_snapshot()
    payload["position"] = {"signed_quantity": 1, "average_price": "5000.25"}
    payload["orders"] = [vendor_order(intent.entry, state="Filled", filled=1)]
    payload["executions"] = [vendor_execution(event)]

    report = AccountFirstReconciler(store).reconcile(rpc_snapshot(payload), NOW)

    assert report.status is AccountObservationStatus.CLEAN
    assert report.reasons == ()


def test_position_average_price_mismatch_pauses() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    event = execution_event(intent.entry)
    store.apply_execution(event)
    payload = raw_snapshot()
    payload["position"] = {"signed_quantity": 1, "average_price": "9999.00"}
    payload["orders"] = [vendor_order(intent.entry, state="Filled", filled=1)]
    payload["executions"] = [vendor_execution(event)]

    report = AccountFirstReconciler(store).reconcile(rpc_snapshot(payload), NOW)

    assert report.status is AccountObservationStatus.MISMATCH
    assert "position_average_mismatch" in report.reasons


def test_owned_order_state_mismatch_pauses() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    payload = raw_snapshot()
    payload["orders"] = [vendor_order(intent.entry)]

    report = AccountFirstReconciler(store).reconcile(rpc_snapshot(payload), NOW)

    assert report.status is AccountObservationStatus.MISMATCH
    assert "owned_order_state_mismatch" in report.reasons


def test_duplicate_owned_order_identity_fails_closed() -> None:
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    store.apply_order_event(
        OrderEvent(
            event_id="working-1",
            sequence=1,
            client_order_id=intent.entry.client_order_id,
            state=OrderState.WORKING,
            order_time=NOW,
            received_time=NOW,
        )
    )
    payload = raw_snapshot()
    payload["orders"] = [vendor_order(intent.entry), vendor_order(intent.entry)]

    report = AccountFirstReconciler(store).reconcile(rpc_snapshot(payload), NOW)

    assert report.status is AccountObservationStatus.MISMATCH
    assert "duplicate_order_identity" in report.reasons


def test_duplicate_mismatch_reasserts_pause_after_manual_clear() -> None:
    store = ExecutionStore(":memory:")
    reconciler = AccountFirstReconciler(store)
    nonzero = raw_snapshot()
    nonzero["position"] = {"signed_quantity": 1, "average_price": "5000.25"}
    snapshot = rpc_snapshot(nonzero)
    reconciler.reconcile(snapshot, NOW)
    store.clear_pause()

    report = reconciler.reconcile(snapshot, NOW + timedelta(seconds=1))

    assert report.status is AccountObservationStatus.MISMATCH
    assert "position_mismatch" in store.pause_reason


def test_disconnect_pause_is_not_cleared_by_a_later_clean_poll() -> None:
    store = ExecutionStore(":memory:")
    reconciler = AccountFirstReconciler(store)
    reconciler.reconcile(rpc_snapshot(raw_snapshot()), NOW)
    assert store.pause_reason is None

    reconciler.block_disconnect()
    report = reconciler.reconcile(rpc_snapshot(raw_snapshot(2)), NOW + timedelta(seconds=1))

    assert report.status is AccountObservationStatus.CLEAN
    assert store.pause_reason == "account-first reconciliation disconnected"


def test_observation_identity_conflict_is_durable_and_paused() -> None:
    store = ExecutionStore(":memory:")
    reconciler = AccountFirstReconciler(store)
    assert reconciler.reconcile(rpc_snapshot(raw_snapshot()), NOW).status is AccountObservationStatus.CLEAN
    conflict = raw_snapshot()
    conflict["position"] = {"signed_quantity": 1, "average_price": "5000.25"}

    with pytest.raises(ValueError, match="observation identity"):
        reconciler.reconcile(rpc_snapshot(conflict), NOW + timedelta(seconds=1))

    assert "account observation rejected" in store.pause_reason
    assert len(store.canonical_state()["account_observations"]) == 1


def test_owned_working_then_filled_nonzero_account_over_real_pipe(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    store = ExecutionStore(":memory:")
    intent = bracket()
    store.record_intent(intent)
    store.apply_order_event(
        OrderEvent(
            event_id="working-1",
            sequence=1,
            client_order_id=intent.entry.client_order_id,
            state=OrderState.WORKING,
            order_time=NOW,
            received_time=NOW,
            vendor_order_id="vendor-order-1",
        )
    )
    reconciler = AccountFirstReconciler(store)
    reports = []
    server = NamedPipeSnapshotServer(
        ACCOUNT,
        INSTRUMENT,
        tmp_path,
        pipe_name=f"daytrader-owned-{id(tmp_path)}",
        observer=lambda snapshot, received: reports.append(reconciler.reconcile(snapshot, received)),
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
                assert read_pipe_json(handle)["role"] == "read_only"
                write_pipe_json(
                    handle,
                    {
                        "type": "handshake",
                        "version": 1,
                        "session": "pipe-session",
                        "run_epoch": 1,
                        "account": ACCOUNT,
                        "instrument": INSTRUMENT,
                    },
                )
                working = raw_snapshot()
                working["session"] = "pipe-session"
                working["orders"] = [vendor_order(intent.entry)]
                write_pipe_json(handle, working)
                assert read_pipe_json(handle)["sequence"] == 1

                filled = raw_snapshot(2)
                filled["session"] = "pipe-session"
                filled["position"] = {"signed_quantity": 1, "average_price": "5000.25"}
                filled["orders"] = [vendor_order(intent.entry, state="Filled", filled=1)]
                filled["executions"] = [vendor_execution(execution_event(intent.entry))]
                write_pipe_json(handle, filled)
                assert read_pipe_json(handle)["sequence"] == 2
                client_result["completed"] = True
            finally:
                win32file.CloseHandle(handle)

        thread = threading.Thread(target=client)
        thread.start()
        assert server.accept() == "pipe-session"
        assert server.receive(NOW).sequence == 1
        event = replace(execution_event(intent.entry), event_id="transport-2", sequence=2)
        store.apply_execution(event)
        assert server.receive(NOW + timedelta(seconds=1)).sequence == 2
        thread.join(timeout=5)

    assert thread.is_alive() is False
    assert client_result["completed"] is True
    assert [report.status for report in reports] == [
        AccountObservationStatus.CLEAN,
        AccountObservationStatus.CLEAN,
    ]
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert store.pause_reason is None
    assert len(store.canonical_state()["account_observations"]) == 2
