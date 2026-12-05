import json
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.execution import (
    BracketIntent,
    ExecutionEvent,
    ExecutionOperation,
    IntentState,
    NativeAtmTemplate,
    Order,
    OrderEvent,
    OrderSnapshot,
    OrderState,
    Snapshot,
    SnapshotResult,
    build_bracket_intent,
    build_order_command,
    payload_hash,
)
from daytrader.execution_store import ExecutionStore
from daytrader.fake_adapter import DeterministicFakeAdapter, FakeResponse
from daytrader.models import Side
from daytrader.reconciliation import ExecutionCoordinator

NOW = datetime(2026, 11, 23, 20, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"


def bracket() -> BracketIntent:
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


def order_event(
    order: Order,
    state: OrderState,
    *,
    event_id: str,
    seconds: int = 1,
) -> OrderEvent:
    return OrderEvent(
        event_id=event_id,
        sequence=1,
        client_order_id=order.client_order_id,
        state=state,
        order_time=NOW + timedelta(seconds=seconds),
        received_time=NOW + timedelta(seconds=seconds, milliseconds=10),
        vendor_order_id=f"vendor-{event_id}",
    )


def execution_event(
    order: Order,
    *,
    event_id: str = "execution-event-1",
    execution_id: str = "execution-1",
    quantity: int = 1,
    price: str = "5000.25",
    seconds: int = 1,
    operation: ExecutionOperation = ExecutionOperation.NEW,
) -> ExecutionEvent:
    return ExecutionEvent(
        event_id=event_id,
        sequence=1,
        execution_id=execution_id,
        account_alias=ACCOUNT,
        client_order_id=order.client_order_id,
        side=Side.BUY,
        quantity=quantity,
        price=Decimal(price),
        commission=Decimal("0.50"),
        event_time=NOW + timedelta(seconds=seconds),
        received_time=NOW + timedelta(seconds=seconds, milliseconds=10),
        operation=operation,
    )


def prepared() -> tuple[ExecutionStore, BracketIntent, Order, DeterministicFakeAdapter, ExecutionCoordinator]:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.prepare_command(command)
    adapter = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT)
    coordinator = ExecutionCoordinator(store, adapter)
    return store, intent, command, adapter, coordinator


def test_bracket_and_command_models_enforce_identity_and_geometry() -> None:
    intent = bracket()
    assert intent.entry.quantity == 1
    assert len(intent.entry.client_order_id) <= 50
    assert intent.stop.oco == intent.target.oco
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    assert command.payload_hash == payload_hash(command.payload)

    with pytest.raises(ValueError, match="geometry|long bracket"):
        build_bracket_intent(
            account_alias=ACCOUNT,
            instrument=INSTRUMENT,
            side=Side.BUY,
            entry_limit_price=Decimal("5000.25"),
            stop_price=Decimal("6000.00"),
            target_price=Decimal("5010.00"),
            config_hash="bad",
            created_time=NOW,
            decision_time=NOW,
        )
    with pytest.raises(ValueError, match="continuous"):
        build_bracket_intent(
            account_alias=ACCOUNT,
            instrument="MNQ1!",
            side=Side.BUY,
            entry_limit_price=Decimal("5000.25"),
            stop_price=Decimal("4990.00"),
            target_price=Decimal("5010.00"),
            config_hash="bad",
            created_time=NOW,
            decision_time=NOW,
        )


def test_single_use_approval_and_dispatch_lifecycle() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    assert store.get_intent_state(intent.intent_id) is IntentState.RISK_APPROVED
    with pytest.raises(ValueError, match="single-use"):
        store.approve_intent(intent.intent_id)

    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.prepare_command(command)
    adapter = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT)
    adapter.script(
        command.command_id,
        FakeResponse(events=(order_event(intent.entry, OrderState.WORKING, event_id="working"),)),
    )
    receipt = ExecutionCoordinator(store, adapter).dispatch(command.command_id)

    assert receipt is not None
    assert store.get_command_state(command.command_id).value == "acknowledged"
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.WORKING


def test_adapter_receipts_dedupe_reject_payload_changes_and_fence_epochs() -> None:
    _, intent, command, adapter, _ = prepared()
    adapter.script(
        command.command_id,
        FakeResponse(events=(order_event(intent.entry, OrderState.WORKING, event_id="working"),)),
    )
    first = adapter.dispatch(command)
    second = adapter.dispatch(command)
    assert first == second
    assert len(adapter.events_since(0)) == 1

    changed = replace(command, payload="{}", payload_hash=payload_hash("{}"))
    with pytest.raises(ValueError, match="different payload"):
        adapter.dispatch(changed)

    adapter.restart()
    with pytest.raises(RuntimeError, match="stale run epoch"):
        adapter.dispatch(command)
    fenced_retry = replace(command, run_epoch=adapter.current_epoch)
    assert adapter.dispatch(fenced_retry) == first
    assert len(adapter.events_since(0)) == 1


def test_execution_before_acknowledgement_still_projects_position() -> None:
    store, intent, command, adapter, coordinator = prepared()
    adapter.script(
        command.command_id,
        FakeResponse(
            events=(
                execution_event(intent.entry),
                order_event(intent.entry, OrderState.WORKING, event_id="working-late", seconds=2),
                order_event(intent.entry, OrderState.FILLED, event_id="filled-late", seconds=3),
            )
        ),
    )

    coordinator.dispatch(command.command_id)

    projection = store.get_order_projection(intent.entry.client_order_id)
    assert projection["state"] is OrderState.FILLED
    assert projection["filled_quantity"] == 1
    assert projection["average_fill_price"] == Decimal("5000.25")
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1


def test_timeout_after_fill_becomes_unknown_without_losing_execution() -> None:
    store, intent, command, adapter, coordinator = prepared()
    adapter.script(
        command.command_id,
        FakeResponse(events=(execution_event(intent.entry),), timeout=True),
    )

    receipt = coordinator.dispatch(command.command_id)

    assert receipt is None
    assert store.get_command_state(command.command_id).value == "unknown"
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert "unknown" in store.pause_reason
    coordinator.reconcile()
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1


def test_duplicate_execution_with_new_transport_event_is_idempotent() -> None:
    store, intent, command, adapter, coordinator = prepared()
    first = execution_event(intent.entry, event_id="transport-a")
    duplicate = execution_event(intent.entry, event_id="transport-b", seconds=2)
    adapter.script(command.command_id, FakeResponse(events=(first, duplicate)))

    coordinator.dispatch(command.command_id)

    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert store.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 1


def test_conflicting_execution_id_is_preserved_as_blocked_not_double_counted() -> None:
    store, intent, command, adapter, coordinator = prepared()
    first = execution_event(intent.entry, event_id="transport-a")
    conflict = execution_event(intent.entry, event_id="transport-b", price="5001.00", seconds=2)
    adapter.script(command.command_id, FakeResponse(events=(first, conflict)))

    coordinator.dispatch(command.command_id)

    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert "reused" in store.pause_reason
    assert store.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 1


def test_overfill_applies_actual_exposure_then_pauses() -> None:
    store, intent, command, adapter, coordinator = prepared()
    adapter.script(
        command.command_id,
        FakeResponse(events=(execution_event(intent.entry, quantity=2),)),
    )

    coordinator.dispatch(command.command_id)

    assert store.get_position(ACCOUNT, INSTRUMENT) == 2
    assert store.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 2
    assert "overfill" in store.pause_reason


def test_cancel_fill_race_keeps_execution_and_open_exposure() -> None:
    store, intent, command, adapter, coordinator = prepared()
    adapter.script(
        command.command_id,
        FakeResponse(
            events=(
                order_event(intent.entry, OrderState.CANCEL_PENDING, event_id="cancel-pending"),
                execution_event(intent.entry, seconds=2),
                order_event(intent.entry, OrderState.CANCELLED, event_id="cancelled", seconds=3),
            )
        ),
    )

    coordinator.dispatch(command.command_id)

    projection = store.get_order_projection(intent.entry.client_order_id)
    assert projection["state"] is OrderState.CANCELLED
    assert projection["filled_quantity"] == 1
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1


def test_stream_gap_fails_closed() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)

    with pytest.raises(ValueError, match="gap"):
        store.apply_order_event(
            replace(order_event(intent.entry, OrderState.WORKING, event_id="gap"), sequence=2)
        )
    assert store.is_paused()


def test_stale_snapshot_does_not_roll_back_newer_fill() -> None:
    store, intent, command, adapter, coordinator = prepared()
    adapter.script(command.command_id, FakeResponse(events=(execution_event(intent.entry),)))
    coordinator.dispatch(command.command_id)

    assert store.apply_snapshot(adapter.snapshot(watermark=0)) is SnapshotResult.STALE
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.FILLED
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1


def test_snapshot_position_mismatch_pauses() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.apply_execution(execution_event(intent.entry))
    snapshot = Snapshot(
        watermark=1,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        signed_position=0,
        orders=(),
    )

    assert store.apply_snapshot(snapshot) is SnapshotResult.REJECTED
    assert "position mismatch" in store.pause_reason


def test_execution_correction_is_raw_logged_but_not_projected() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)

    applied = store.apply_execution(execution_event(intent.entry, operation=ExecutionOperation.AMEND))

    assert applied is False
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert "amendment" in store.pause_reason


def test_foreign_order_event_fails_closed() -> None:
    store, _, _, _, _ = prepared()
    foreign = bracket().entry

    with pytest.raises(ValueError, match="unknown client order"):
        store.apply_order_event(order_event(foreign, OrderState.WORKING, event_id="foreign"))
    assert store.is_paused()


def test_sqlite_restart_recovers_execution_projection(tmp_path: Path) -> None:
    path = tmp_path / "execution.db"
    intent = bracket()
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store = ExecutionStore(path)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    adapter = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT)
    adapter.script(command.command_id, FakeResponse(events=(execution_event(intent.entry),)))
    ExecutionCoordinator(store, adapter).dispatch(command.command_id)
    store.close()

    recovered = ExecutionStore(path)
    assert recovered.get_position(ACCOUNT, INSTRUMENT) == 1
    assert recovered.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 1
    recovered.close()


def test_prepare_rejects_payload_that_does_not_match_approved_order() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    mutated = replace(command, payload="{}", payload_hash=payload_hash("{}"))

    with pytest.raises(ValueError, match="approved order"):
        store.prepare_command(mutated)


def test_coordinator_dispatches_persisted_command_not_caller_mutation() -> None:
    store, _, command, adapter, coordinator = prepared()
    adapter.script(command.command_id, FakeResponse())

    receipt = coordinator.dispatch(command.command_id)

    assert receipt is not None
    assert receipt.payload_hash == store.get_command(command.command_id).payload_hash


def test_wrong_side_execution_is_raw_logged_but_not_projected() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)

    applied = store.apply_execution(replace(execution_event(intent.entry), side=Side.SELL))

    assert applied is False
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert "side" in store.pause_reason


@pytest.mark.parametrize(
    ("side", "price", "expected_position"),
    [(Side.BUY, "5000.50", 1), (Side.SELL, "5000.00", -1)],
)
def test_limit_price_violation_records_exposure_and_pauses(
    side: Side, price: str, expected_position: int
) -> None:
    intent = bracket()
    if side is Side.SELL:
        intent = replace(intent, entry=replace(intent.entry, side=side))
    store = ExecutionStore(":memory:")
    store.record_intent(intent)

    applied = store.apply_execution(replace(execution_event(intent.entry), side=side, price=Decimal(price)))

    assert applied is True
    assert store.get_position(ACCOUNT, INSTRUMENT) == expected_position
    assert store.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 1
    assert "limit price" in store.pause_reason


def test_invalid_atm_alignment_cannot_partially_commit_execution() -> None:
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("100.00"),
        stop_price=Decimal("50.00"),
        target_price=Decimal("150.00"),
        config_hash="atm-atomicity-test",
        created_time=NOW,
        decision_time=NOW,
    )
    store = ExecutionStore(":memory:")
    store.record_intent(
        intent,
        atm_template=NativeAtmTemplate(
            stop_distance=Decimal("50"),
            target_distance=Decimal("50"),
        ),
    )
    store._connection.execute(
        "CREATE TRIGGER fail_position_insert BEFORE INSERT ON positions "
        "BEGIN SELECT RAISE(FAIL, 'forced position failure'); END"
    )

    with pytest.raises(sqlite3.IntegrityError, match="forced position failure"):
        store.apply_execution(execution_event(intent.entry, price="25.00"))

    state = store.canonical_state()
    assert state["raw_events"] == []
    assert state["executions"] == []
    assert state["positions"] == []
    assert state["last_sequence"] == 0
    assert store.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 0
    assert "forced position failure" in store.pause_reason


def test_older_order_event_cannot_downgrade_execution_state() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.apply_execution(execution_event(intent.entry))
    older = order_event(intent.entry, OrderState.WORKING, event_id="older", seconds=-100)
    older = replace(older, sequence=2)

    store.apply_order_event(older)

    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.FILLED


def test_snapshot_is_atomic_when_a_later_order_mismatches() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.apply_execution(execution_event(intent.entry))
    snapshot = Snapshot(
        watermark=1,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        signed_position=1,
        orders=(
            OrderSnapshot(
                intent.entry.client_order_id,
                OrderState.CANCELLED,
                1,
                Decimal("5000.25"),
                NOW + timedelta(seconds=2),
            ),
            OrderSnapshot(
                intent.stop.client_order_id,
                OrderState.WORKING,
                0,
                Decimal("9999"),
                NOW + timedelta(seconds=2),
            ),
        ),
    )

    assert store.apply_snapshot(snapshot) is SnapshotResult.REJECTED
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.FILLED
    assert store.last_snapshot() == -1
    assert "average fill price" in store.pause_reason


def test_snapshot_average_price_mismatch_does_not_advance_watermark() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.apply_execution(execution_event(intent.entry))
    snapshot = Snapshot(
        watermark=1,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        signed_position=1,
        orders=(
            OrderSnapshot(
                intent.entry.client_order_id,
                OrderState.FILLED,
                1,
                Decimal("9999"),
                NOW + timedelta(seconds=5),
            ),
        ),
    )

    assert store.apply_snapshot(snapshot) is SnapshotResult.REJECTED
    assert store.last_snapshot() == -1
    assert "average fill price" in store.pause_reason


def test_non_timeout_adapter_failure_becomes_unknown_and_pauses() -> None:
    store, _, command, adapter, coordinator = prepared()
    adapter.restart()

    receipt = coordinator.dispatch(command.command_id)

    assert receipt is None
    assert store.get_command_state(command.command_id).value == "unknown"
    assert "unknown" in store.pause_reason


def test_fake_adapter_reconstruction_recovers_receipts_and_stream(tmp_path: Path) -> None:
    _, intent, command, adapter, _ = prepared()
    path = tmp_path / "adapter.json"
    persistent = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT, path)
    persistent.script(
        command.command_id,
        FakeResponse(events=(order_event(intent.entry, OrderState.WORKING, event_id="working"),)),
    )
    receipt = persistent.dispatch(command)

    recovered = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT, path)
    assert recovered.dispatch(command) == receipt
    assert len(recovered.events_since(0)) == 1
    recovered.restart()

    next_epoch = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT, path)
    assert next_epoch.current_epoch == 2
    assert len(next_epoch.events_since(0)) == 1


def test_partial_fill_remains_partial_in_reducer_and_snapshot() -> None:
    intent = bracket()
    intent = replace(intent, entry=replace(intent.entry, quantity=2))
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.prepare_command(command)
    adapter = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT)
    adapter.script(command.command_id, FakeResponse(events=(execution_event(intent.entry),)))

    ExecutionCoordinator(store, adapter).dispatch(command.command_id)

    projection = store.get_order_projection(intent.entry.client_order_id)
    assert projection["state"] is OrderState.PARTIALLY_FILLED
    assert projection["filled_quantity"] == 1


def test_recovery_probe_resolves_persisted_dispatching_after_reconstruction(tmp_path: Path) -> None:
    database = tmp_path / "execution.db"
    adapter_path = tmp_path / "adapter.json"
    intent = bracket()
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store = ExecutionStore(database)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    store.mark_dispatching(command.command_id)
    adapter = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT, adapter_path)
    adapter.script(command.command_id, FakeResponse(events=(execution_event(intent.entry),)))
    adapter.dispatch(command)
    store.close()

    recovered_store = ExecutionStore(database)
    recovered_adapter = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT, adapter_path)
    recovered_adapter.restart()
    coordinator = ExecutionCoordinator(recovered_store, recovered_adapter)
    receipt = coordinator.recover_command(command.command_id)

    assert receipt is not None
    assert recovered_store.get_command_state(command.command_id).value == "acknowledged"
    assert recovered_store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert recovered_store.pause_reason is None


def test_recovery_probe_without_receipt_remains_unknown_and_paused(tmp_path: Path) -> None:
    intent = bracket()
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store = ExecutionStore(tmp_path / "execution.db")
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    store.mark_dispatching(command.command_id)
    adapter = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT, tmp_path / "adapter.json")

    receipt = ExecutionCoordinator(store, adapter).recover_command(command.command_id)

    assert receipt is None
    assert store.get_command_state(command.command_id).value == "unknown"
    assert "recovery" in store.pause_reason


def test_snapshot_cannot_skip_unprocessed_execution_history() -> None:
    store, intent, _, adapter, coordinator = prepared()
    adapter.emit(execution_event(intent.entry, event_id="buy-fill", execution_id="buy-execution"))
    adapter.emit(
        replace(
            execution_event(intent.target, event_id="sell-fill", execution_id="sell-execution", seconds=2),
            side=Side.SELL,
        )
    )

    assert store.apply_snapshot(adapter.snapshot(orders=())) is SnapshotResult.REJECTED
    assert store.last_sequence() == 0
    assert "exceeds processed" in store.pause_reason

    coordinator.reconcile()
    assert store.last_sequence() == 2
    assert len(store.canonical_state()["executions"]) == 2
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0


def test_snapshot_capture_fetches_execution_emitted_during_capture(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, intent, _, adapter, coordinator = prepared()
    original_snapshot = adapter.snapshot

    def snapshot_with_late_execution():
        adapter.emit(execution_event(intent.entry, event_id="late-fill", execution_id="late-execution"))
        return original_snapshot()

    monkeypatch.setattr(adapter, "snapshot", snapshot_with_late_execution)

    assert coordinator.reconcile() is SnapshotResult.APPLIED
    assert store.last_sequence() == 1
    assert store.last_snapshot() == 1
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert store.pause_reason is None


def test_execution_after_snapshot_capture_is_applied_only_after_merge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, intent, _, adapter, coordinator = prepared()
    original_snapshot = adapter.snapshot

    def snapshot_before_late_execution():
        captured = original_snapshot()
        adapter.emit(execution_event(intent.entry, event_id="post-fill", execution_id="post-execution"))
        return captured

    monkeypatch.setattr(adapter, "snapshot", snapshot_before_late_execution)

    assert coordinator.reconcile() is SnapshotResult.APPLIED
    assert store.last_snapshot() == 0
    assert store.last_sequence() == 1
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert store.pause_reason is None


def test_initial_event_buffer_rejects_sequence_conflicts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, intent, _, adapter, coordinator = prepared()
    original = execution_event(intent.entry, event_id="original")
    conflict = replace(original, event_id="conflict")
    monkeypatch.setattr(adapter, "events_since", lambda cursor: (original, conflict))

    with pytest.raises(ValueError, match="sequence reused"):
        coordinator.reconcile()
    assert store.last_sequence() == 0
    assert "sequence reused" in store.pause_reason


def test_post_watermark_refetch_cannot_replace_buffered_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, intent, _, adapter, coordinator = prepared()
    original = execution_event(intent.entry, event_id="original")
    conflict = replace(original, event_id="conflict")
    responses = iter([(original,), (conflict,)])
    monkeypatch.setattr(adapter, "events_since", lambda cursor: next(responses))

    with pytest.raises(ValueError, match="sequence reused"):
        coordinator.reconcile()
    assert store.last_sequence() == 0
    assert store.get_position(ACCOUNT, INSTRUMENT) == 0
    assert "sequence reused" in store.pause_reason


def test_post_watermark_refetch_cannot_omit_buffered_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, intent, _, adapter, coordinator = prepared()
    original = execution_event(intent.entry, event_id="original")
    responses = iter([(original,), ()])
    monkeypatch.setattr(adapter, "events_since", lambda cursor: next(responses))

    assert coordinator.reconcile() is SnapshotResult.APPLIED
    assert store.last_sequence() == 1
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1


def test_filled_status_without_execution_is_blocked() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)

    applied = store.apply_order_event(
        order_event(intent.entry, OrderState.FILLED, event_id="filled-no-execution")
    )

    assert applied is False
    assert store.get_order_projection(intent.entry.client_order_id)["filled_quantity"] == 0
    assert "without execution evidence" in store.pause_reason


def test_zero_watermark_snapshot_allows_clean_recovery() -> None:
    store, _, command, adapter, coordinator = prepared()
    store.mark_dispatching(command.command_id)
    adapter.dispatch(command)

    receipt = coordinator.recover_command(command.command_id)

    assert receipt is not None
    assert store.last_snapshot() == 0
    assert store.pause_reason is None


def test_duplicate_snapshot_is_clean_only_at_processed_cursor() -> None:
    store, _, command, adapter, coordinator = prepared()
    store.mark_dispatching(command.command_id)
    adapter.dispatch(command)
    snapshot = adapter.snapshot()

    assert store.apply_snapshot(snapshot) is SnapshotResult.APPLIED
    assert store.apply_snapshot(snapshot) is SnapshotResult.DUPLICATE_CLEAN


def test_recovery_preserves_unrelated_pause() -> None:
    store, intent, command, adapter, coordinator = prepared()
    store.mark_dispatching(command.command_id)
    adapter.script(command.command_id, FakeResponse(events=(execution_event(intent.entry),)))
    adapter.dispatch(command)
    store.pause("manual kill switch")

    receipt = coordinator.recover_command(command.command_id)

    assert receipt is not None
    assert store.pause_reason == "manual kill switch"


def test_recovery_preserves_overfill_pause() -> None:
    store, intent, command, adapter, coordinator = prepared()
    store.mark_dispatching(command.command_id)
    adapter.script(command.command_id, FakeResponse(events=(execution_event(intent.entry, quantity=2),)))
    adapter.dispatch(command)
    coordinator.reconcile()
    assert "overfill" in store.pause_reason

    receipt = coordinator.recover_command(command.command_id)

    assert receipt is not None
    assert "overfill" in store.pause_reason


def test_filled_event_cannot_contradict_partial_execution() -> None:
    intent = bracket()
    intent = replace(intent, entry=replace(intent.entry, quantity=2))
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.apply_execution(execution_event(intent.entry))
    event = replace(
        order_event(intent.entry, OrderState.FILLED, event_id="filled-too-early", seconds=2),
        sequence=2,
    )

    assert store.apply_order_event(event) is False
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.PARTIALLY_FILLED
    assert "inconsistent" in store.pause_reason


def test_rejected_event_cannot_override_executed_order() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.apply_execution(execution_event(intent.entry))
    rejected = replace(
        order_event(intent.entry, OrderState.REJECTED, event_id="rejected-after-fill", seconds=2),
        sequence=2,
    )

    assert store.apply_order_event(rejected) is False
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.FILLED
    assert "terminal conflict" in store.pause_reason


def test_rejected_snapshot_cannot_override_executed_order() -> None:
    intent = bracket()
    store = ExecutionStore(":memory:")
    store.record_intent(intent)
    store.apply_execution(execution_event(intent.entry))
    snapshot = Snapshot(
        watermark=1,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        signed_position=1,
        orders=(
            OrderSnapshot(
                intent.entry.client_order_id,
                OrderState.REJECTED,
                1,
                Decimal("5000.25"),
                NOW + timedelta(seconds=2),
            ),
        ),
    )

    assert store.apply_snapshot(snapshot) is SnapshotResult.REJECTED
    assert store.get_order_projection(intent.entry.client_order_id)["state"] is OrderState.FILLED
    assert "terminal conflict" in store.pause_reason


def replay_order_event(payload: str) -> OrderEvent:
    raw = json.loads(payload)
    return OrderEvent(
        event_id=raw["event_id"],
        sequence=raw["sequence"],
        client_order_id=raw["client_order_id"],
        state=OrderState(raw["state"]),
        order_time=datetime.fromisoformat(raw["order_time"]),
        received_time=datetime.fromisoformat(raw["received_time"]),
        vendor_order_id=raw["vendor_order_id"],
    )


def replay_execution_event(payload: str) -> ExecutionEvent:
    raw = json.loads(payload)
    return ExecutionEvent(
        event_id=raw["event_id"],
        sequence=raw["sequence"],
        execution_id=raw["execution_id"],
        account_alias=raw["account_alias"],
        client_order_id=raw["client_order_id"],
        side=Side(raw["side"]),
        quantity=raw["quantity"],
        price=Decimal(raw["price"]),
        commission=Decimal(raw["commission"]),
        event_time=datetime.fromisoformat(raw["event_time"]),
        received_time=datetime.fromisoformat(raw["received_time"]),
        operation=ExecutionOperation(raw["operation"]),
        vendor_order_id=raw.get("vendor_order_id"),
    )


def replay_snapshot(payload: str) -> Snapshot:
    raw = json.loads(payload)
    return Snapshot(
        watermark=raw["watermark"],
        account_alias=raw["account_alias"],
        instrument=raw["instrument"],
        signed_position=raw["signed_position"],
        orders=tuple(
            OrderSnapshot(
                client_order_id=order["client_order_id"],
                state=OrderState(order["state"]),
                filled_quantity=order["filled_quantity"],
                average_fill_price=(
                    Decimal(order["average_fill_price"]) if order["average_fill_price"] is not None else None
                ),
                order_time=datetime.fromisoformat(order["order_time"]),
            )
            for order in raw["orders"]
        ),
    )


def test_persisted_inputs_replay_to_equivalent_canonical_state() -> None:
    source, intent, command, adapter, coordinator = prepared()
    adapter.script(
        command.command_id,
        FakeResponse(
            events=(
                execution_event(intent.entry, event_id="transport-a"),
                execution_event(intent.entry, event_id="transport-b", seconds=2),
                order_event(intent.entry, OrderState.FILLED, event_id="filled", seconds=3),
            ),
            timeout=True,
        ),
    )
    coordinator.dispatch(command.command_id)

    replayed = ExecutionStore(":memory:")
    replayed.record_intent(intent)
    replayed.approve_intent(intent.intent_id)
    replayed.prepare_command(command)
    replayed.mark_dispatching(command.command_id)
    replayed.mark_unknown(command.command_id)
    for kind, payload in source.replay_events():
        if kind == "order":
            replayed.apply_order_event(replay_order_event(payload))
        else:
            replayed.apply_execution(replay_execution_event(payload))
    for payload in source.snapshot_history():
        replayed.apply_snapshot(replay_snapshot(payload))
    if source.pause_reason is not None:
        replayed.pause(source.pause_reason)

    assert replayed.canonical_state() == source.canonical_state()
