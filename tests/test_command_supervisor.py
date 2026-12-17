from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.command_supervisor import (
    CommandApproval,
    DispatchEvidence,
    DispatchGateError,
    OperationalCommandSupervisor,
)
from daytrader.execution import (
    CommandState,
    SnapshotResult,
    build_bracket_intent,
    build_order_command,
)
from daytrader.execution_store import ExecutionStore
from daytrader.models import Quote, Side
from daytrader.ninjatrader_command import (
    PersistentNinjaTraderCommandAdapter,
    ScriptedInMemoryCommandTransport,
    TransportBehavior,
)
from daytrader.ninjatrader_service import LifecycleState, ServiceHealth

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"
CONFIG = "supervisor-config"


def setup_supervisor(tmp_path: Path | None = None):
    path = tmp_path / "supervisor.db" if tmp_path is not None else ":memory:"
    store = ExecutionStore(path)
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4950.25"),
        target_price=Decimal("5050.25"),
        config_hash=CONFIG,
        created_time=NOW,
        decision_time=NOW,
    )
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    channel = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    adapter = PersistentNinjaTraderCommandAdapter(
        store,
        channel,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        run_epoch=1,
    )
    supervisor = OperationalCommandSupervisor(
        store,
        adapter,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        config_hash=CONFIG,
    )
    return store, intent, command, channel, supervisor


def evidence() -> DispatchEvidence:
    health = ServiceHealth(
        LifecycleState.OBSERVING,
        None,
        0,
        1,
        0,
        True,
        SnapshotResult.APPLIED,
        0,
        None,
    )
    quote = Quote(MNQ_SYMBOL, Decimal("5000.00"), Decimal("5000.25"), NOW, NOW, 1)
    return DispatchEvidence(
        health,
        "native-stream",
        "native-session",
        1,
        ACCOUNT,
        INSTRUMENT,
        CONFIG,
        quote,
        True,
        True,
        True,
        0,
    )


MNQ_SYMBOL = "MNQ"


def test_valid_single_use_approval_dispatches_once() -> None:
    store, _, command, channel, supervisor = setup_supervisor()
    approval = supervisor.issue_approval(command.command_id, NOW)

    receipt = supervisor.dispatch(approval, evidence(), NOW + timedelta(seconds=1))

    assert receipt is not None
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.command_approvals(command.command_id)[0]["state"] == "consumed"
    assert channel.side_effect_count == 1
    assert store.adapter_receipt(command.command_id) is not None


@pytest.mark.parametrize(
    "changes",
    [
        {
            "health": ServiceHealth(
                LifecycleState.DISCONNECTED, None, 0, 1, 0, False, SnapshotResult.APPLIED, 1, "EOF"
            )
        },
        {"native_flat_position": False},
        {"native_working_order_count": 1},
        {"simulation_account": False},
        {"risk_capacity_available": False},
        {"config_hash": "changed"},
        {"account_alias": "other"},
        {"instrument": "other"},
    ],
)
def test_invalid_native_or_risk_evidence_blocks_before_transport(changes) -> None:
    store, _, command, channel, supervisor = setup_supervisor()
    approval = supervisor.issue_approval(command.command_id, NOW)

    with pytest.raises(DispatchGateError):
        supervisor.dispatch(approval, replace(evidence(), **changes), NOW + timedelta(seconds=1))

    assert channel.side_effect_count == 0
    assert store.get_command_state(command.command_id) is CommandState.PENDING
    assert store.command_approvals(command.command_id)[0]["state"] == "aborted"
    assert store.is_paused()


def test_stale_or_nonmarketable_quote_and_closed_session_block() -> None:
    store, _, command, channel, supervisor = setup_supervisor()
    approval = supervisor.issue_approval(command.command_id, NOW)
    stale_quote = replace(
        evidence().quote, event_time=NOW - timedelta(seconds=3), received_time=NOW - timedelta(seconds=3)
    )

    with pytest.raises(DispatchGateError, match="stale"):
        supervisor.dispatch(approval, replace(evidence(), quote=stale_quote), NOW + timedelta(seconds=1))
    assert channel.side_effect_count == 0

    store, _, command, channel, supervisor = setup_supervisor()
    approval = supervisor.issue_approval(command.command_id, NOW)
    high_ask = replace(evidence().quote, ask=Decimal("5000.50"), bid=Decimal("5000.25"))
    with pytest.raises(DispatchGateError, match="not marketable"):
        supervisor.dispatch(approval, replace(evidence(), quote=high_ask), NOW + timedelta(seconds=1))
    assert channel.side_effect_count == 0

    store, _, command, channel, supervisor = setup_supervisor()
    closed = datetime(2026, 12, 12, 17, 0, tzinfo=UTC)
    approval = supervisor.issue_approval(command.command_id, closed)
    with pytest.raises(DispatchGateError, match="session is closed"):
        supervisor.dispatch(approval, evidence(), closed + timedelta(seconds=1))
    assert channel.side_effect_count == 0


def test_pause_expiry_and_wrong_digest_abort_approval() -> None:
    store, _, command, channel, supervisor = setup_supervisor()
    store.pause("existing mismatch")
    approval = supervisor.issue_approval(command.command_id, NOW)
    with pytest.raises(DispatchGateError, match="paused"):
        supervisor.dispatch(approval, evidence(), NOW + timedelta(seconds=1))
    assert store.pause_reason == "existing mismatch"
    assert channel.side_effect_count == 0

    store, _, command, channel, supervisor = setup_supervisor()
    approval = supervisor.issue_approval(command.command_id, NOW)
    with pytest.raises(DispatchGateError, match="expired"):
        supervisor.dispatch(approval, evidence(), NOW + timedelta(seconds=6))
    assert channel.side_effect_count == 0

    store, _, command, channel, supervisor = setup_supervisor()
    approval = supervisor.issue_approval(command.command_id, NOW)
    wrong = CommandApproval("0" * 64, approval.command_id, approval.run_identity, approval.expires_time)
    with pytest.raises(DispatchGateError):
        supervisor.dispatch(wrong, evidence(), NOW + timedelta(seconds=1))
    assert channel.side_effect_count == 0


def test_timeout_consumes_approval_and_recovers_without_new_approval() -> None:
    store, _, command, channel, supervisor = setup_supervisor()
    channel.script(command.command_id, "submit", TransportBehavior.TIMEOUT_AFTER)
    approval = supervisor.issue_approval(command.command_id, NOW)

    assert supervisor.dispatch(approval, evidence(), NOW + timedelta(seconds=1)) is None
    assert store.get_command_state(command.command_id) is CommandState.UNKNOWN
    assert store.command_approvals(command.command_id)[0]["state"] == "consumed"
    assert store.is_paused()

    assert supervisor.adapter.recover(command.command_id) is not None
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.is_paused()
    assert channel.side_effect_count == 1


def test_restart_aborts_pending_approval(tmp_path: Path) -> None:
    store, _, command, _, supervisor = setup_supervisor(tmp_path)
    approval = supervisor.issue_approval(command.command_id, NOW)
    store.close()

    recovered = ExecutionStore(tmp_path / "supervisor.db")
    assert recovered.command_approvals(command.command_id)[0]["state"] == "aborted"
    with pytest.raises(DispatchGateError):
        recovered_supervisor = OperationalCommandSupervisor(
            recovered,
            supervisor.adapter,
            account_alias=ACCOUNT,
            instrument=INSTRUMENT,
            config_hash=CONFIG,
        )
        recovered_supervisor.dispatch(approval, evidence(), NOW + timedelta(seconds=1))


def test_other_unresolved_command_blocks_new_entry() -> None:
    store, intent, command, channel, supervisor = setup_supervisor()
    other = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store._connection.execute(
        "UPDATE intents SET state = 'risk_approved' WHERE intent_id = ?", (intent.intent_id,)
    )
    store.prepare_command(other)
    store.mark_dispatching(other.command_id)
    approval = supervisor.issue_approval(command.command_id, NOW)

    with pytest.raises(DispatchGateError):
        supervisor.dispatch(approval, evidence(), NOW + timedelta(seconds=1))
    assert channel.side_effect_count == 0
