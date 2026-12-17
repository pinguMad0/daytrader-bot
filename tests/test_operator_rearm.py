import json
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.execution import (
    OrderEvent,
    OrderState,
    Snapshot,
    SnapshotResult,
    build_bracket_intent,
    build_order_command,
    canonical_json,
    payload_hash,
)
from daytrader.execution_store import ExecutionStore, RearmCandidateStateError
from daytrader.models import Side
from daytrader.operator_rearm import (
    RearmEligibilityError,
    RearmEvidence,
    RearmRequest,
    apply_operator_rearm,
    prepare_operator_rearm,
)

NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"
STREAM = "0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
SESSION = "rearm-session"
PAUSE = "operator review required"


def observation_hash(payload: str, status: str = "clean", reasons: tuple[str, ...] = ()) -> str:
    return payload_hash(canonical_json({"payload": payload, "status": status, "reasons": reasons}))


def record_observation(store: ExecutionStore, sequence: int = 1) -> str:
    payload = canonical_json({"sequence": sequence})
    store.record_account_observation(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        session_id=SESSION,
        run_epoch=1,
        sequence=sequence,
        payload=payload,
        status="clean",
        reasons=(),
        received_time=NOW,
    )
    return observation_hash(payload)


def apply_flat_snapshot(store: ExecutionStore, high_water: int = 0) -> str:
    result = store.apply_snapshot(Snapshot(high_water, ACCOUNT, INSTRUMENT, 0, ()))
    assert result is SnapshotResult.APPLIED
    row = store._connection.execute(
        "SELECT payload_hash FROM snapshots WHERE watermark = ?", (high_water,)
    ).fetchone()
    return row["payload_hash"]


def request(store: ExecutionStore, *, run_identity: str = "run-a") -> RearmRequest:
    if store.pause_reason is None:
        store.pause(PAUSE)
    return RearmRequest(
        ACCOUNT,
        INSTRUMENT,
        STREAM,
        SESSION,
        1,
        "config-a",
        1,
        run_identity,
        PAUSE,
        NOW,
    )


def evidence(
    store: ExecutionStore,
    observation_digest: str,
    snapshot_digest: str,
    *,
    high_water: int = 0,
    sequence: int = 1,
    result: SnapshotResult = SnapshotResult.APPLIED,
) -> RearmEvidence:
    return RearmEvidence(
        ACCOUNT,
        INSTRUMENT,
        STREAM,
        SESSION,
        1,
        "config-a",
        1,
        sequence,
        observation_digest,
        "clean",
        (),
        NOW,
        snapshot_digest,
        result,
        True,
        high_water,
        0,
        0,
        None,
        None,
        0,
        0,
        True,
        False,
        False,
        True,
    )


def clean_store(*, high_water: int = 0) -> tuple[ExecutionStore, RearmEvidence]:
    store = ExecutionStore(":memory:")
    store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
    for sequence in range(1, high_water + 1):
        store.record_blocked_native_event(
            kind="order",
            event_id=f"{STREAM}.{sequence}",
            sequence=sequence,
            payload=canonical_json({"sequence": sequence}),
            reason="foreign_order",
        )
    snapshot_digest = apply_flat_snapshot(store, high_water)
    observation_digest = record_observation(store)
    store.pause(PAUSE)
    return store, evidence(store, observation_digest, snapshot_digest, high_water=high_water)


def test_pause_and_clear_transitions_are_append_only() -> None:
    store = ExecutionStore(":memory:")
    store.pause(PAUSE)
    store.clear_pause()

    history = store.execution_gate_history()
    assert [row["event_type"] for row in history] == ["pause", "clear"]
    assert json.loads(history[0]["payload"])["reason"] == PAUSE
    assert json.loads(history[1]["payload"])["previous_reason"] == PAUSE


@pytest.mark.parametrize("high_water", [0, 1])
def test_flat_clean_rearm_prepare_apply_is_single_use(high_water: int) -> None:
    store, current = clean_store(high_water=high_water)
    before_events = store.replay_events()
    before_snapshots = store.snapshot_history()
    before_observations = store.canonical_state()["account_observations"]
    candidate = prepare_operator_rearm(store, request(store), current)

    assert store.pause_reason == PAUSE
    assert store.operator_rearm_candidates()[0]["state"] == "pending"

    apply_operator_rearm(store, candidate, current, NOW + timedelta(seconds=1))

    assert store.pause_reason is None
    assert store.operator_rearm_candidates()[0]["state"] == "applied"
    assert store.replay_events() == before_events
    assert store.snapshot_history() == before_snapshots
    assert store.canonical_state()["account_observations"] == before_observations
    assert [row["event_type"] for row in store.execution_gate_history()][-2:] == [
        "rearm_apply",
        "clear",
    ]
    with pytest.raises(RearmCandidateStateError):
        apply_operator_rearm(store, candidate, current, NOW + timedelta(seconds=2))


def test_new_poll_duplicate_clean_snapshot_is_eligible() -> None:
    store, current = clean_store()
    second_digest = record_observation(store, 2)
    current = replace(
        current,
        observation_sequence=2,
        observation_payload_hash=second_digest,
        snapshot_result=SnapshotResult.DUPLICATE_CLEAN,
    )
    candidate = prepare_operator_rearm(store, request(store), current)
    apply_operator_rearm(store, candidate, current, NOW + timedelta(seconds=1))
    assert store.pause_reason is None


@pytest.mark.parametrize(
    "changes",
    [
        {"new_poll": False},
        {"snapshot_result": SnapshotResult.STALE},
        {"snapshot_result": SnapshotResult.REJECTED},
        {"observation_status": "mismatch", "observation_reasons": ("foreign_order",)},
        {"local_signed_position": 1},
        {"vendor_signed_position": 1},
        {"local_average_price": Decimal("5000")},
        {"vendor_average_price": Decimal("5000")},
        {"working_order_count": 1},
        {"unresolved_command_count": 1},
        {"feeds_connected": False},
        {"simulation_reset": True},
        {"position_average_ambiguous": True},
        {"contiguous_history": False},
        {"config_hash": "config-b"},
        {"observation_payload_hash": "0" * 64},
        {"snapshot_payload_hash": "0" * 64},
        {"observed_time": NOW - timedelta(seconds=31)},
    ],
)
def test_ineligible_prepare_is_rejected_without_clearing_pause(changes) -> None:
    store, current = clean_store()
    invalid = replace(current, **changes)

    with pytest.raises(RearmEligibilityError):
        prepare_operator_rearm(store, request(store), invalid)

    assert store.pause_reason == PAUSE
    assert store.operator_rearm_candidates() == []
    assert store.execution_gate_history()[-1]["event_type"] == "rearm_reject"


def test_owned_active_order_and_uncertain_command_block_rearm() -> None:
    store, current = clean_store()
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4950.25"),
        target_price=Decimal("5050.25"),
        config_hash="config-a",
        created_time=NOW,
        decision_time=NOW,
    )
    store.record_intent(intent)
    store.apply_order_event(
        OrderEvent("event-1", 1, intent.entry.client_order_id, OrderState.WORKING, NOW, NOW)
    )
    snapshot_digest = apply_flat_snapshot(store, 1)
    observation_digest = record_observation(store, 2)
    current = evidence(store, observation_digest, snapshot_digest, high_water=1, sequence=2)
    with pytest.raises(RearmEligibilityError, match="owned working"):
        prepare_operator_rearm(store, request(store), current)

    store.clear_pause()
    store.approve_intent(intent.intent_id)
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.prepare_command(command)
    store.mark_dispatching(command.command_id)
    store.pause(PAUSE)
    with pytest.raises(RearmEligibilityError):
        prepare_operator_rearm(store, request(store), current)


def test_later_observation_invalidates_candidate_and_aborts() -> None:
    store, current = clean_store()
    candidate = prepare_operator_rearm(store, request(store), current)
    record_observation(store, 2)

    with pytest.raises(RearmEligibilityError, match="invalidated"):
        apply_operator_rearm(store, candidate, current, NOW + timedelta(seconds=1))

    assert store.pause_reason == PAUSE
    assert store.operator_rearm_candidates()[0]["state"] == "aborted"
    assert store.execution_gate_history()[-1]["event_type"] == "rearm_abort"


def test_changed_pause_invalidates_candidate() -> None:
    store, current = clean_store()
    candidate = prepare_operator_rearm(store, request(store), current)
    store.pause("new mismatch")

    with pytest.raises(RearmEligibilityError):
        apply_operator_rearm(store, candidate, current, NOW + timedelta(seconds=1))
    assert store.pause_reason == "new mismatch"


def test_expiry_and_wrong_ownership_run_abort_candidate() -> None:
    store, current = clean_store()
    candidate = prepare_operator_rearm(store, request(store), current)
    with pytest.raises(RearmEligibilityError, match="expiry"):
        apply_operator_rearm(store, candidate, current, NOW + timedelta(seconds=31))
    assert store.operator_rearm_candidates()[0]["state"] == "aborted"

    store, current = clean_store()
    candidate = prepare_operator_rearm(store, request(store), current)
    with pytest.raises(RearmCandidateStateError, match="ownership run"):
        store.apply_rearm_candidate(
            candidate.digest,
            approval_time=NOW + timedelta(seconds=1),
            run_identity="run-b",
            validate=lambda _: None,
        )
    assert store.pause_reason == PAUSE
    assert store.operator_rearm_candidates()[0]["state"] == "aborted"


def test_second_pending_request_and_disconnect_abort_fail_closed() -> None:
    store, current = clean_store()
    first = prepare_operator_rearm(store, request(store), current)

    with pytest.raises(RearmCandidateStateError, match="already pending"):
        prepare_operator_rearm(store, request(store), current)
    assert store.pause_reason == PAUSE
    assert len(store.operator_rearm_candidates()) == 1

    store.abort_operator_rearm_candidates("transport disconnect", NOW + timedelta(seconds=1))
    assert store.operator_rearm_candidates()[0]["state"] == "aborted"
    assert store.pause_reason == PAUSE
    with pytest.raises(RearmCandidateStateError):
        apply_operator_rearm(store, first, current, NOW + timedelta(seconds=2))


def test_pending_candidate_aborts_on_store_restart(tmp_path: Path) -> None:
    path = tmp_path / "rearm.db"
    store = ExecutionStore(path)
    store.bind_native_stream(STREAM, ACCOUNT, INSTRUMENT)
    snapshot_digest = apply_flat_snapshot(store)
    observation_digest = record_observation(store)
    store.pause(PAUSE)
    current = evidence(store, observation_digest, snapshot_digest)
    candidate = prepare_operator_rearm(store, request(store), current)
    store.close()

    recovered = ExecutionStore(path)
    candidates = recovered.operator_rearm_candidates()
    assert candidates[0]["state"] == "aborted"
    assert recovered.execution_gate_history()[-1]["event_type"] == "rearm_abort"
    with pytest.raises(RearmCandidateStateError):
        apply_operator_rearm(recovered, candidate, current, NOW + timedelta(seconds=1))
    assert recovered.pause_reason == PAUSE


def test_apply_failure_rolls_back_clear_and_candidate_transition(monkeypatch) -> None:
    store, current = clean_store()
    candidate = prepare_operator_rearm(store, request(store), current)

    def fail_clear(*args, **kwargs) -> None:
        raise sqlite3.OperationalError("injected clear failure")

    monkeypatch.setattr(store, "_set_pause", fail_clear)
    with pytest.raises(sqlite3.OperationalError):
        apply_operator_rearm(store, candidate, current, NOW + timedelta(seconds=1))

    assert store.pause_reason == PAUSE
    assert store.operator_rearm_candidates()[0]["state"] == "aborted"
    assert not any(row["event_type"] == "rearm_apply" for row in store.execution_gate_history())


def test_legacy_pause_migration_marks_history_incomplete(tmp_path: Path) -> None:
    path = tmp_path / "legacy.db"
    connection = sqlite3.connect(path)
    connection.executescript(
        "CREATE TABLE pause_state(id INTEGER PRIMARY KEY CHECK(id = 1), reason TEXT);"
        "INSERT INTO pause_state(id, reason) VALUES(1, 'legacy mismatch');"
    )
    connection.close()

    store = ExecutionStore(path)
    history = store.execution_gate_history()
    assert len(history) == 1
    assert history[0]["event_type"] == "legacy_pause"
    payload = json.loads(history[0]["payload"])
    assert payload["history_complete"] is False
    assert payload["transitions_reconstructed"] is False
    assert store.pause_reason == "legacy mismatch"
