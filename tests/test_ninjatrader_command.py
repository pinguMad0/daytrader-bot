import json
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from daytrader.execution import CommandState, build_bracket_intent, build_order_command
from daytrader.execution_store import ExecutionStore
from daytrader.models import Side
from daytrader.ninjatrader_command import (
    COMMAND_PROTOCOL_VERSION,
    READ_ONLY_ROLE,
    AcknowledgementTimeout,
    BlindResubmissionError,
    CommandOutcomeUnknown,
    CommandRecoveryError,
    CommandWireError,
    ConflictingCommandError,
    NinjaTraderCommandAdapter,
    PersistentNinjaTraderCommandAdapter,
    ReadOnlyRoleError,
    ScriptedInMemoryCommandTransport,
    StaleRunEpoch,
    TransportBehavior,
    TransportCrash,
    build_probe_frame,
    build_submit_frame,
    decode_command_json,
)

NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"


def make_intent():
    return build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4950.25"),
        target_price=Decimal("5050.25"),
        config_hash="command-test",
        created_time=NOW,
        decision_time=NOW,
    )


def command(*, run_epoch: int = 1):
    return build_order_command(make_intent().entry, run_epoch=run_epoch, created_time=NOW)


def persisted_command(store: ExecutionStore):
    intent = make_intent()
    order_command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(order_command)
    return order_command


def persistent_adapter(store: ExecutionStore, channel):
    return PersistentNinjaTraderCommandAdapter(
        store,
        channel,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        run_epoch=1,
    )


def transport(**kwargs):
    return ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT, **kwargs)


def adapter(channel, *, run_epoch: int = 1):
    return NinjaTraderCommandAdapter(
        channel,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        run_epoch=run_epoch,
    )


def test_submit_builds_exact_wire_frame_and_acknowledges() -> None:
    channel = transport()
    client = adapter(channel)
    order_command = command()

    frame = build_submit_frame(order_command, account_alias=ACCOUNT, instrument=INSTRUMENT)
    assert frame["version"] == COMMAND_PROTOCOL_VERSION
    assert frame["operation"] == "submit"
    assert frame["run_epoch"] == 1

    receipt = client.submit(order_command)

    assert receipt.command_id == order_command.command_id
    assert receipt.payload_hash == order_command.payload_hash
    assert client.state(order_command.command_id) is CommandState.ACKNOWLEDGED
    assert channel.side_effect_count == 1


def test_acknowledged_and_transport_duplicates_have_no_second_side_effect() -> None:
    channel = transport()
    order_command = command()

    first = adapter(channel).submit(order_command)
    assert adapter(channel).submit(order_command) == first
    assert channel.side_effect_count == 1


def test_command_id_reuse_with_different_order_is_rejected() -> None:
    client = adapter(transport())
    order_command = command()
    other_intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5001.25"),
        stop_price=Decimal("4951.25"),
        target_price=Decimal("5051.25"),
        config_hash="command-test",
        created_time=NOW,
        decision_time=NOW,
    )
    other = build_order_command(other_intent.entry, run_epoch=1, created_time=NOW)
    conflicting = replace(other, command_id=order_command.command_id)

    with pytest.raises(ConflictingCommandError):
        client.submit(order_command)
        client.submit(conflicting)


def test_read_only_transport_and_stale_epochs_fail_before_side_effects() -> None:
    read_only = transport(role=READ_ONLY_ROLE)
    with pytest.raises(ReadOnlyRoleError):
        adapter(read_only).submit(command())
    assert read_only.side_effect_count == 0

    stale = transport(run_epoch=2)
    with pytest.raises(StaleRunEpoch):
        adapter(stale, run_epoch=1).submit(command())
    assert stale.side_effect_count == 0


@pytest.mark.parametrize(
    "behavior",
    [TransportBehavior.TIMEOUT_AFTER, TransportBehavior.CRASH_AFTER],
)
def test_post_side_effect_failure_is_unknown_and_recovers_by_probe(behavior) -> None:
    channel = transport()
    client = adapter(channel)
    order_command = command()
    channel.script(order_command.command_id, "submit", behavior)

    with pytest.raises(CommandOutcomeUnknown):
        client.submit(order_command)

    assert client.state(order_command.command_id) is CommandState.UNKNOWN
    assert channel.side_effect_count == 1
    with pytest.raises(BlindResubmissionError):
        client.submit(order_command)
    assert channel.side_effect_count == 1

    receipt = client.probe(order_command)
    assert receipt is not None
    assert client.state(order_command.command_id) is CommandState.ACKNOWLEDGED
    assert channel.side_effect_count == 1
    assert client.submit(order_command) == receipt
    assert channel.side_effect_count == 1


@pytest.mark.parametrize(
    ("behavior", "error"),
    [
        (TransportBehavior.TIMEOUT_BEFORE, AcknowledgementTimeout),
        (TransportBehavior.CRASH_BEFORE, TransportCrash),
    ],
)
def test_not_found_never_proves_never_accepted_or_allows_retry(behavior, error) -> None:
    channel = transport()
    client = adapter(channel)
    order_command = command()
    channel.script(order_command.command_id, "submit", behavior)

    with pytest.raises(CommandOutcomeUnknown) as caught:
        client.submit(order_command)
    assert isinstance(caught.value.__cause__, error)
    assert channel.side_effect_count == 0

    assert client.probe(order_command) is None
    assert client.state(order_command.command_id) is CommandState.UNKNOWN
    with pytest.raises(BlindResubmissionError):
        client.submit(order_command)
    assert channel.side_effect_count == 0


def test_probe_requires_unknown_state() -> None:
    client = adapter(transport())
    with pytest.raises(CommandRecoveryError):
        client.probe(command())


def test_conflicting_probe_binding_remains_unknown() -> None:
    channel = transport()
    client = adapter(channel)
    order_command = command()
    channel.script(order_command.command_id, "submit", TransportBehavior.TIMEOUT_AFTER)
    with pytest.raises(CommandOutcomeUnknown):
        client.submit(order_command)

    conflicting = build_probe_frame(order_command, account_alias=ACCOUNT, instrument=INSTRUMENT)
    conflicting["payload_hash"] = "0" * 64
    with pytest.raises(ConflictingCommandError):
        channel.handle(conflicting)
    assert client.state(order_command.command_id) is CommandState.UNKNOWN


def test_malformed_receipt_marks_outcome_unknown() -> None:
    channel = transport()
    client = adapter(channel)
    order_command = command()
    channel.script(
        order_command.command_id,
        "submit",
        TransportBehavior.RESPONSE,
        response={"unexpected": True},
    )

    with pytest.raises(CommandOutcomeUnknown):
        client.submit(order_command)
    assert client.state(order_command.command_id) is CommandState.UNKNOWN
    assert channel.side_effect_count == 1


def test_wire_rejects_duplicate_json_fields_and_noncanonical_payload() -> None:
    order_command = command()
    frame = build_submit_frame(order_command, account_alias=ACCOUNT, instrument=INSTRUMENT)
    encoded = json.dumps(frame)
    duplicate = encoded[:-1] + ',"command_id":"duplicate"}'
    with pytest.raises(CommandWireError):
        decode_command_json(duplicate)

    frame["payload"] = "{}"
    with pytest.raises(CommandWireError):
        decode_command_json(json.dumps(frame))


def test_probe_frame_is_bound_to_command_identity() -> None:
    order_command = command()
    frame = build_probe_frame(order_command, account_alias=ACCOUNT, instrument=INSTRUMENT)
    assert frame["operation"] == "probe"
    assert frame["command_id"] == order_command.command_id
    assert frame["payload_hash"] == order_command.payload_hash
    assert "payload" not in frame


def test_persistent_dispatch_commits_receipt() -> None:
    store = ExecutionStore(":memory:")
    channel = transport()
    order_command = persisted_command(store)

    receipt = persistent_adapter(store, channel).dispatch(order_command.command_id)

    assert receipt is not None
    assert store.get_command_state(order_command.command_id) is CommandState.ACKNOWLEDGED
    assert store.pause_reason is None
    assert channel.side_effect_count == 1
    assert store.adapter_receipt(order_command.command_id) is not None
    assert [row["direction"] for row in store.command_frame_history(order_command.command_id)] == [
        "submit",
        "submit_receipt",
    ]


def test_persistent_timeout_blocks_retry_and_recovers_without_rearm() -> None:
    store = ExecutionStore(":memory:")
    channel = transport()
    order_command = persisted_command(store)
    channel.script(order_command.command_id, "submit", TransportBehavior.TIMEOUT_AFTER)
    client = persistent_adapter(store, channel)

    assert client.dispatch(order_command.command_id) is None
    assert store.get_command_state(order_command.command_id) is CommandState.UNKNOWN
    assert store.is_paused()
    assert channel.side_effect_count == 1

    recovered = persistent_adapter(store, channel).recover(order_command.command_id)
    assert recovered is not None
    assert store.get_command_state(order_command.command_id) is CommandState.ACKNOWLEDGED
    assert store.is_paused()
    assert channel.side_effect_count == 1
    assert [row["direction"] for row in store.command_frame_history(order_command.command_id)] == [
        "submit",
        "probe",
        "probe_result",
        "submit_receipt",
    ]


def test_persistent_not_found_keeps_unknown_and_pause() -> None:
    store = ExecutionStore(":memory:")
    channel = transport()
    order_command = persisted_command(store)
    channel.script(order_command.command_id, "submit", TransportBehavior.TIMEOUT_BEFORE)
    client = persistent_adapter(store, channel)

    assert client.dispatch(order_command.command_id) is None
    assert client.recover(order_command.command_id) is None
    assert store.get_command_state(order_command.command_id) is CommandState.UNKNOWN
    assert store.is_paused()
    assert channel.side_effect_count == 0


def test_persistent_unknown_can_be_recovered_after_client_reconstruction(tmp_path) -> None:
    store = ExecutionStore(tmp_path / "commands.db")
    channel = transport()
    order_command = persisted_command(store)
    channel.script(order_command.command_id, "submit", TransportBehavior.CRASH_AFTER)
    assert persistent_adapter(store, channel).dispatch(order_command.command_id) is None
    store.close()

    recovered_store = ExecutionStore(tmp_path / "commands.db")
    recovered = persistent_adapter(recovered_store, channel).recover(order_command.command_id)
    assert recovered is not None
    assert recovered_store.get_command_state(order_command.command_id) is CommandState.ACKNOWLEDGED
    assert recovered_store.is_paused()
    assert channel.side_effect_count == 1


def test_receipt_identity_mismatch_rolls_back_acknowledgement_and_receipt() -> None:
    store = ExecutionStore(":memory:")
    channel = transport()
    order_command = persisted_command(store)
    client = persistent_adapter(store, channel)
    submit = build_submit_frame(order_command, account_alias=ACCOUNT, instrument=INSTRUMENT)
    store.mark_dispatching(order_command.command_id, submit)
    receipt = channel.handle(submit)
    receipt["account_alias"] = "other-account"

    with pytest.raises(ValueError, match="does not match"):
        store.mark_acknowledged(order_command.command_id, 1, receipt)

    assert store.get_command_state(order_command.command_id) is CommandState.DISPATCHING
    assert store.adapter_receipt(order_command.command_id) is None
    assert client.client.state(order_command.command_id) is CommandState.PENDING
    assert [row["direction"] for row in store.command_frame_history(order_command.command_id)] == ["submit"]
