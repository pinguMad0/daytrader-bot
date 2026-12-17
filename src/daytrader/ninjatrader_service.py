from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from daytrader.execution import SnapshotResult


class LifecycleState(StrEnum):
    STARTING_PAUSED = "starting_paused"
    WAITING = "waiting"
    HANDSHAKING = "handshaking"
    REPLAYING = "replaying"
    BASELINE_SYNC = "baseline_sync"
    OBSERVING = "observing"
    DISCONNECTED = "disconnected"
    STOPPING = "stopping"
    STOPPED = "stopped"
    BLOCKED = "blocked"


@dataclass(frozen=True)
class NativeSnapshotEvidence:
    poll_sequence: int
    result: SnapshotResult
    new_poll: bool
    exact_identities: bool
    stable_stream: bool
    contiguous_history: bool
    current_observation: bool
    feeds_connected: bool
    legacy_snapshot: bool = False


@dataclass(frozen=True)
class ServiceHealth:
    state: LifecycleState
    execution_pause_reason: str | None
    event_cursor: int
    poll_sequence: int
    native_high_water: int | None
    account_view_fresh: bool
    latest_snapshot_result: SnapshotResult | None
    reconnect_attempt: int
    failure_reason: str | None

    @property
    def execution_paused(self) -> bool:
        return self.execution_pause_reason is not None

    @property
    def ready_for_observation(self) -> bool:
        return self.state is LifecycleState.OBSERVING and self.account_view_fresh


class ReconciliationHealthPolicy:
    """Deterministic lifecycle policy; transport, SQLite, and rearm stay outside this object."""

    def __init__(
        self,
        *,
        event_cursor: int = 0,
        poll_sequence: int = 0,
        pause_reason: str | None = "account-first reconciliation pending",
        freshness_seconds: float = 5.0,
        initial_backoff_seconds: float = 0.25,
        maximum_backoff_seconds: float = 2.0,
        baseline_established: bool = False,
        monotonic: Callable[[], float],
    ) -> None:
        if event_cursor < 0 or poll_sequence < 0:
            raise ValueError("recovered cursors cannot be negative")
        if freshness_seconds <= 0 or initial_backoff_seconds <= 0:
            raise ValueError("freshness and backoff intervals must be positive")
        if maximum_backoff_seconds < initial_backoff_seconds:
            raise ValueError("maximum backoff cannot be below initial backoff")
        self.event_cursor = event_cursor
        self.poll_sequence = poll_sequence
        self.pause_reason = pause_reason
        self.freshness_seconds = freshness_seconds
        self.initial_backoff_seconds = initial_backoff_seconds
        self.maximum_backoff_seconds = maximum_backoff_seconds
        self.monotonic = monotonic
        if baseline_established and poll_sequence == 0:
            raise ValueError("an established native baseline requires a recovered poll sequence")
        self.state = LifecycleState.OBSERVING if baseline_established else LifecycleState.STARTING_PAUSED
        self.native_high_water = event_cursor if baseline_established else None
        self.latest_snapshot_result: SnapshotResult | None = None
        self.reconnect_attempt = 0
        self.failure_reason: str | None = None
        self._last_fresh: float | None = None

    @property
    def account_view_fresh(self) -> bool:
        return (
            self.state is LifecycleState.OBSERVING
            and self._last_fresh is not None
            and self.monotonic() - self._last_fresh <= self.freshness_seconds
        )

    def health(self) -> ServiceHealth:
        return ServiceHealth(
            self.state,
            self.pause_reason,
            self.event_cursor,
            self.poll_sequence,
            self.native_high_water,
            self.account_view_fresh,
            self.latest_snapshot_result,
            self.reconnect_attempt,
            self.failure_reason,
        )

    def _require_running(self) -> None:
        if self.state in {LifecycleState.BLOCKED, LifecycleState.STOPPING, LifecycleState.STOPPED}:
            raise RuntimeError(f"cannot transition from terminal state {self.state}")

    def wait_for_connection(self) -> None:
        self._require_running()
        if self.state not in {LifecycleState.STARTING_PAUSED, LifecycleState.DISCONNECTED}:
            raise RuntimeError("connection wait requires startup or disconnected state")
        self.state = LifecycleState.WAITING

    def begin_handshake(self) -> None:
        self._require_running()
        if self.state is not LifecycleState.WAITING:
            raise RuntimeError("handshake requires a waiting listener")
        self.state = LifecycleState.HANDSHAKING

    def recover_native_session(self, poll_sequence: int, *, baseline_established: bool) -> None:
        self._require_running()
        if self.state is not LifecycleState.HANDSHAKING:
            raise RuntimeError("native session recovery requires a validated handshake")
        if poll_sequence < 0:
            raise ValueError("recovered poll sequence cannot be negative")
        self.poll_sequence = poll_sequence
        if baseline_established:
            if poll_sequence == 0:
                raise ValueError("an established native baseline requires a poll sequence")
            self.native_high_water = self.event_cursor
            self.state = LifecycleState.OBSERVING
            self._last_fresh = None
            return
        self.state = LifecycleState.REPLAYING

    def begin_replay(self) -> None:
        self._require_running()
        if self.state is not LifecycleState.HANDSHAKING:
            raise RuntimeError("native replay requires a validated handshake")
        self.state = LifecycleState.REPLAYING

    def record_replay_event(self, sequence: int) -> None:
        self._require_running()
        if self.state is not LifecycleState.REPLAYING:
            raise RuntimeError("replay events require replay state")
        if sequence != self.event_cursor + 1:
            self.fail(f"native replay gap: expected {self.event_cursor + 1}, received {sequence}")
            raise ValueError(self.failure_reason)
        self.event_cursor = sequence

    def record_native_event(self, sequence: int) -> None:
        self._require_running()
        if self.state is not LifecycleState.OBSERVING:
            raise RuntimeError("continuous native events require observing state")
        if sequence != self.event_cursor + 1:
            self.fail(f"native event gap: expected {self.event_cursor + 1}, received {sequence}")
            raise ValueError(self.failure_reason)
        self.event_cursor = sequence

    def begin_baseline(self) -> None:
        self._require_running()
        if self.state is not LifecycleState.REPLAYING:
            raise RuntimeError("baseline requires native replay")
        self.state = LifecycleState.BASELINE_SYNC

    @staticmethod
    def _eligible_snapshot(evidence: NativeSnapshotEvidence) -> bool:
        return (
            evidence.new_poll
            and evidence.result in {SnapshotResult.APPLIED, SnapshotResult.DUPLICATE_CLEAN}
            and evidence.exact_identities
            and evidence.stable_stream
            and evidence.contiguous_history
            and evidence.current_observation
            and evidence.feeds_connected
            and not evidence.legacy_snapshot
        )

    def complete_baseline(self, evidence: NativeSnapshotEvidence) -> None:
        self._require_running()
        if self.state is not LifecycleState.BASELINE_SYNC:
            raise RuntimeError("baseline completion requires baseline-sync state")
        self.latest_snapshot_result = evidence.result
        if not self._eligible_snapshot(evidence) or evidence.poll_sequence != self.poll_sequence + 1:
            self.fail("native baseline evidence is incomplete, stale, or out of sequence")
            raise ValueError(self.failure_reason)
        self.poll_sequence = evidence.poll_sequence
        self.native_high_water = self.event_cursor
        self._last_fresh = self.monotonic()
        self.reconnect_attempt = 0
        self.state = LifecycleState.OBSERVING

    def record_snapshot(self, evidence: NativeSnapshotEvidence) -> bool:
        self._require_running()
        if self.state is not LifecycleState.OBSERVING:
            raise RuntimeError("continuous snapshots require observing state")
        self.latest_snapshot_result = evidence.result
        if not evidence.new_poll and evidence.poll_sequence == self.poll_sequence:
            return False
        if evidence.poll_sequence != self.poll_sequence + 1:
            self.fail("snapshot poll sequence gap or AddOn session reset")
            raise ValueError(self.failure_reason)
        self.poll_sequence = evidence.poll_sequence
        if not self._eligible_snapshot(evidence):
            return False
        self.native_high_water = self.event_cursor
        self._last_fresh = self.monotonic()
        return True

    def check_freshness(self) -> ServiceHealth:
        self._require_running()
        if self.state is LifecycleState.OBSERVING and not self.account_view_fresh:
            self.transport_disconnected("current native snapshot deadline expired")
        return self.health()

    def transport_disconnected(self, reason: str) -> None:
        self._require_running()
        self.state = LifecycleState.DISCONNECTED
        self.failure_reason = reason
        self._last_fresh = None
        self.reconnect_attempt += 1

    @property
    def backoff_seconds(self) -> float:
        exponent = max(0, self.reconnect_attempt - 1)
        return min(
            self.maximum_backoff_seconds,
            self.initial_backoff_seconds * (2**exponent),
        )

    def reconnect_after_eof(self, wait: Callable[[float], bool]) -> bool:
        """Wait interruptibly; return False when stopped, True when reconnect may proceed."""
        self._require_running()
        if self.state is not LifecycleState.DISCONNECTED:
            raise RuntimeError("only transport EOF/disconnect may use reconnect backoff")
        interrupted = wait(self.backoff_seconds)
        if interrupted:
            return False
        self.state = LifecycleState.WAITING
        return True

    def fail(self, reason: str) -> None:
        self.state = LifecycleState.BLOCKED
        self.failure_reason = reason
        self._last_fresh = None

    def request_stop(self) -> None:
        if self.state is LifecycleState.STOPPED:
            return
        self.state = LifecycleState.STOPPING
        self._last_fresh = None

    def complete_stop(self) -> None:
        self.state = LifecycleState.STOPPED
        self._last_fresh = None
