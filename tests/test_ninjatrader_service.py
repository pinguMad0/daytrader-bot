import pytest

from daytrader.execution import SnapshotResult
from daytrader.ninjatrader_service import (
    LifecycleState,
    NativeSnapshotEvidence,
    ReconciliationHealthPolicy,
)


class Clock:
    def __init__(self) -> None:
        self.value = 0.0

    def __call__(self) -> float:
        return self.value


def make_policy(clock: Clock, **kwargs) -> ReconciliationHealthPolicy:
    return ReconciliationHealthPolicy(monotonic=clock, **kwargs)


def evidence(sequence: int = 1, **changes) -> NativeSnapshotEvidence:
    values = {
        "poll_sequence": sequence,
        "result": SnapshotResult.APPLIED,
        "new_poll": True,
        "exact_identities": True,
        "stable_stream": True,
        "contiguous_history": True,
        "current_observation": True,
        "feeds_connected": True,
        "legacy_snapshot": False,
    }
    values.update(changes)
    return NativeSnapshotEvidence(**values)


def establish(policy: ReconciliationHealthPolicy) -> None:
    policy.wait_for_connection()
    policy.begin_handshake()
    policy.begin_replay()
    policy.begin_baseline()
    policy.complete_baseline(evidence())


def test_full_native_baseline_lifecycle_preserves_independent_pause() -> None:
    clock = Clock()
    policy = ReconciliationHealthPolicy(monotonic=clock, pause_reason="earlier mismatch")
    assert policy.state is LifecycleState.STARTING_PAUSED
    assert policy.health().execution_paused

    policy.wait_for_connection()
    policy.begin_handshake()
    policy.begin_replay()
    policy.record_replay_event(1)
    assert not policy.account_view_fresh
    policy.begin_baseline()
    policy.complete_baseline(evidence(result=SnapshotResult.APPLIED))

    health = policy.health()
    assert health.ready_for_observation
    assert health.event_cursor == 1
    assert health.native_high_water == 1
    assert health.execution_pause_reason == "earlier mismatch"
    assert health.execution_paused


def test_duplicate_clean_new_poll_can_complete_baseline() -> None:
    clock = Clock()
    policy = make_policy(clock)
    policy.wait_for_connection()
    policy.begin_handshake()
    policy.begin_replay()
    policy.begin_baseline()
    policy.complete_baseline(evidence(result=SnapshotResult.DUPLICATE_CLEAN))
    assert policy.state is LifecycleState.OBSERVING


@pytest.mark.parametrize(
    "changes",
    [
        {"result": SnapshotResult.STALE},
        {"result": SnapshotResult.REJECTED},
        {"new_poll": False},
        {"exact_identities": False},
        {"stable_stream": False},
        {"contiguous_history": False},
        {"current_observation": False},
        {"feeds_connected": False},
        {"legacy_snapshot": True},
    ],
)
def test_incomplete_native_baseline_is_terminal(changes) -> None:
    clock = Clock()
    policy = make_policy(clock)
    policy.wait_for_connection()
    policy.begin_handshake()
    policy.begin_replay()
    policy.begin_baseline()

    with pytest.raises(ValueError):
        policy.complete_baseline(evidence(**changes))
    assert policy.state is LifecycleState.BLOCKED
    assert not policy.account_view_fresh
    with pytest.raises(RuntimeError):
        policy.wait_for_connection()


def test_replay_gap_is_fatal_not_retried() -> None:
    clock = Clock()
    policy = make_policy(clock)
    policy.wait_for_connection()
    policy.begin_handshake()
    policy.begin_replay()

    with pytest.raises(ValueError, match="replay gap"):
        policy.record_replay_event(2)
    assert policy.state is LifecycleState.BLOCKED
    assert policy.event_cursor == 0


def test_freshness_deadline_disconnects_without_clearing_pause() -> None:
    clock = Clock()
    policy = ReconciliationHealthPolicy(monotonic=clock, pause_reason="preserved pause")
    establish(policy)
    assert policy.account_view_fresh

    clock.value = 5.01
    health = policy.check_freshness()

    assert health.state is LifecycleState.DISCONNECTED
    assert not health.account_view_fresh
    assert health.execution_pause_reason == "preserved pause"


def test_new_current_poll_refreshes_but_invalid_poll_does_not() -> None:
    clock = Clock()
    policy = make_policy(clock)
    establish(policy)

    assert not policy.record_snapshot(evidence(2, result=SnapshotResult.STALE))
    clock.value = 4.0
    assert policy.record_snapshot(evidence(3))
    clock.value = 4.1
    assert policy.account_view_fresh


def test_snapshot_sequence_reset_is_fatal() -> None:
    clock = Clock()
    policy = make_policy(clock)
    establish(policy)

    with pytest.raises(ValueError, match="sequence gap"):
        policy.record_snapshot(evidence(1))
    assert policy.state is LifecycleState.BLOCKED


def test_same_session_restart_reaudits_pending_retry_then_accepts_next_poll() -> None:
    clock = Clock()
    restarted = ReconciliationHealthPolicy(
        event_cursor=7,
        poll_sequence=42,
        baseline_established=True,
        monotonic=clock,
    )
    assert restarted.state is LifecycleState.OBSERVING
    assert not restarted.account_view_fresh

    retry = evidence(42, new_poll=False, result=SnapshotResult.DUPLICATE_CLEAN)
    assert not restarted.record_snapshot(retry)
    assert not restarted.account_view_fresh
    assert restarted.record_snapshot(evidence(43, result=SnapshotResult.DUPLICATE_CLEAN))
    assert restarted.account_view_fresh
    assert restarted.event_cursor == 7


def test_eof_backoff_is_bounded_and_stop_interruptible() -> None:
    clock = Clock()
    policy = make_policy(clock)
    establish(policy)
    waits = []

    for expected in (0.25, 0.5, 1.0, 2.0, 2.0):
        policy.transport_disconnected("EOF")
        assert policy.backoff_seconds == expected
        assert policy.reconnect_after_eof(waits.append)
    assert waits == [0.25, 0.5, 1.0, 2.0, 2.0]

    policy.transport_disconnected("EOF")

    def stop(wait_seconds: float) -> bool:
        policy.request_stop()
        return True

    assert not policy.reconnect_after_eof(stop)
    policy.complete_stop()
    assert policy.state is LifecycleState.STOPPED


def test_stop_during_observation_is_terminal() -> None:
    clock = Clock()
    policy = make_policy(clock)
    establish(policy)
    policy.request_stop()
    assert policy.state is LifecycleState.STOPPING
    assert not policy.account_view_fresh
    policy.complete_stop()
    assert policy.state is LifecycleState.STOPPED
    with pytest.raises(RuntimeError):
        policy.record_snapshot(evidence(2))
