import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from daytrader.execution import (
    CommandState,
    ExecutionEvent,
    OrderEvent,
    OrderState,
    SnapshotResult,
    build_bracket_intent,
    build_order_command,
)
from daytrader.execution_store import ExecutionStore
from daytrader.fake_adapter import DeterministicFakeAdapter
from daytrader.models import Side
from daytrader.ninjatrader_command import (
    COMMAND_PROTOCOL_VERSION,
    PersistentNinjaTraderCommandAdapter,
    ScriptedInMemoryCommandTransport,
    TransportBehavior,
)
from daytrader.reconciliation import ExecutionCoordinator

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"


def setup_command():
    store = ExecutionStore(":memory:")
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4950.25"),
        target_price=Decimal("5050.25"),
        config_hash="command-reconciliation",
        created_time=NOW,
        decision_time=NOW,
    )
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    channel = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    client = PersistentNinjaTraderCommandAdapter(
        store,
        channel,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        run_epoch=1,
    )
    fake = DeterministicFakeAdapter(ACCOUNT, INSTRUMENT)
    coordinator = ExecutionCoordinator(store, fake)
    return store, intent, command, channel, client, fake, coordinator


def fill_entry(fake: DeterministicFakeAdapter, intent) -> None:
    fake.emit(
        ExecutionEvent(
            "entry-fill-event",
            1,
            "entry-execution",
            ACCOUNT,
            intent.entry.client_order_id,
            Side.BUY,
            1,
            Decimal("5000.25"),
            Decimal("0.50"),
            NOW,
            NOW,
            vendor_order_id="vendor-entry",
        )
    )
    fake.emit(
        OrderEvent(
            "entry-filled-event",
            2,
            intent.entry.client_order_id,
            OrderState.FILLED,
            NOW + timedelta(milliseconds=1),
            NOW + timedelta(milliseconds=1),
            vendor_order_id="vendor-entry",
        )
    )


def not_found_frame(command) -> dict[str, object]:
    return {
        "version": COMMAND_PROTOCOL_VERSION,
        "kind": "probe_result",
        "status": "not_found",
        "command_id": command.command_id,
        "payload_hash": command.payload_hash,
        "account_alias": ACCOUNT,
        "instrument": INSTRUMENT,
        "run_epoch": 1,
        "receipt": None,
    }


def test_timeout_fill_recovers_once_without_duplicate_exposure_or_rearm() -> None:
    store, intent, command, channel, client, fake, coordinator = setup_command()
    channel.script(command.command_id, "submit", TransportBehavior.TIMEOUT_AFTER)

    assert client.dispatch(command.command_id) is None
    assert store.get_command_state(command.command_id) is CommandState.UNKNOWN
    assert store.is_paused()

    assert client.recover(command.command_id) is not None
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.is_paused()

    fill_entry(fake, intent)
    assert coordinator.reconcile() is SnapshotResult.APPLIED
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert len(store.canonical_state()["executions"]) == 1
    assert coordinator.reconcile() is SnapshotResult.DUPLICATE_CLEAN
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert len(store.canonical_state()["executions"]) == 1
    assert channel.side_effect_count == 1
    assert store.is_paused()
    assert [row["direction"] for row in store.command_frame_history(command.command_id)] == [
        "submit",
        "probe",
        "probe_result",
        "submit_receipt",
    ]


def test_not_found_late_fill_still_cannot_retry_and_later_probe_recovers() -> None:
    store, intent, command, channel, client, fake, coordinator = setup_command()
    channel.script(command.command_id, "submit", TransportBehavior.TIMEOUT_AFTER)
    channel.script(
        command.command_id,
        "probe",
        TransportBehavior.RESPONSE,
        response=not_found_frame(command),
    )

    assert client.dispatch(command.command_id) is None
    assert client.recover(command.command_id) is None
    assert store.get_command_state(command.command_id) is CommandState.UNKNOWN

    fill_entry(fake, intent)
    assert coordinator.reconcile() is SnapshotResult.APPLIED
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert store.get_command_state(command.command_id) is CommandState.UNKNOWN
    with pytest.raises(RuntimeError):
        client.dispatch(command.command_id)
    assert channel.side_effect_count == 1

    channel.script(command.command_id, "probe", TransportBehavior.ACKNOWLEDGE)
    assert client.recover(command.command_id) is not None
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.get_position(ACCOUNT, INSTRUMENT) == 1
    assert len(store.canonical_state()["executions"]) == 1
    assert channel.side_effect_count == 1
    assert store.is_paused()


def test_acknowledgement_commit_failure_recovers_receipt_without_redispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, _, command, channel, client, _, _ = setup_command()

    def fail_acknowledgement(*args, **kwargs) -> None:
        raise sqlite3.OperationalError("injected acknowledgement commit failure")

    monkeypatch.setattr(store, "mark_acknowledged", fail_acknowledgement)
    assert client.dispatch(command.command_id) is None
    assert store.get_command_state(command.command_id) is CommandState.UNKNOWN
    assert store.adapter_receipt(command.command_id) is None
    assert channel.side_effect_count == 1

    assert client.recover(command.command_id) is not None
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.adapter_receipt(command.command_id) is not None
    assert channel.side_effect_count == 1
    assert store.is_paused()
