from __future__ import annotations

from daytrader.execution import CommandState, ExecutionEvent, OrderEvent, SnapshotResult
from daytrader.execution_store import ExecutionStore
from daytrader.fake_adapter import CommandReceipt, DeterministicFakeAdapter


class ExecutionCoordinator:
    def __init__(self, store: ExecutionStore, adapter: DeterministicFakeAdapter) -> None:
        self.store = store
        self.adapter = adapter

    def dispatch(self, command_id: str) -> CommandReceipt | None:
        command = self.store.get_command(command_id)
        self.store.mark_dispatching(command.command_id)
        try:
            receipt = self.adapter.dispatch(command)
            if (
                receipt.command_id != command.command_id
                or receipt.payload_hash != command.payload_hash
                or receipt.run_epoch != command.run_epoch
            ):
                raise ValueError("adapter receipt does not match the persisted command")
            self.store.mark_acknowledged(command.command_id, receipt.run_epoch)
        except Exception as exc:
            if self.store.get_command_state(command.command_id) is CommandState.DISPATCHING:
                self.store.mark_unknown(command.command_id)
            self.store.pause(f"dispatch failed; outcome unknown: {exc}")
            try:
                self.reconcile()
            except Exception as reconcile_exc:
                self.store.pause(f"dispatch failed: {exc}; reconciliation failed: {reconcile_exc}")
            return None
        self.reconcile()
        return receipt

    def recover_command(self, command_id: str) -> CommandReceipt | None:
        state = self.store.get_command_state(command_id)
        if state not in {CommandState.DISPATCHING, CommandState.UNKNOWN}:
            raise ValueError("only a persisted uncertain command requires recovery")
        command = self.store.get_command(command_id)
        previous_pause = self.store.pause_reason
        if previous_pause is None:
            self.store.pause("command recovery pending")
        try:
            receipt = self.adapter.probe(command.command_id, command.payload_hash, self.adapter.current_epoch)
            if receipt is None:
                if state is CommandState.DISPATCHING:
                    self.store.mark_unknown(command.command_id)
                self.reconcile()
                return None
            self.store.resolve_command(command.command_id, receipt.run_epoch)
            clean = self.reconcile()
            if (
                previous_pause is None
                and clean in {SnapshotResult.APPLIED, SnapshotResult.DUPLICATE_CLEAN}
                and self.store.pause_reason == "command recovery pending"
            ):
                self.store.clear_pause()
            return receipt
        except Exception as exc:
            self.store.pause(f"command recovery failed: {exc}")
            return None

    def _apply_event(self, event: OrderEvent | ExecutionEvent) -> None:
        if isinstance(event, OrderEvent):
            self.store.apply_order_event(event)
        else:
            self.store.apply_execution(event)

    def _buffer_event(
        self,
        buffered: dict[int, OrderEvent | ExecutionEvent],
        event: OrderEvent | ExecutionEvent,
    ) -> None:
        existing = buffered.get(event.sequence)
        if existing is not None and existing != event:
            self.store.pause("adapter event sequence reused with different content")
            raise ValueError("adapter event sequence reused with different content")
        buffered[event.sequence] = event

    def reconcile(self) -> SnapshotResult:
        cursor = self.store.last_sequence()
        buffered: dict[int, OrderEvent | ExecutionEvent] = {}
        for event in self.adapter.events_since(cursor):
            self._buffer_event(buffered, event)
        snapshot = self.adapter.snapshot()

        # The snapshot may include events emitted after buffering started. Fetch
        # through its high-water mark, but never apply newer events before it.
        if snapshot.watermark > cursor:
            for event in self.adapter.events_since(cursor):
                if event.sequence > snapshot.watermark:
                    continue
                self._buffer_event(buffered, event)
        for sequence in sorted(buffered):
            if sequence > snapshot.watermark:
                continue
            event = buffered[sequence]
            if event.sequence > self.store.last_sequence():
                self._apply_event(event)

        result = self.store.apply_snapshot(snapshot)
        if result is SnapshotResult.REJECTED:
            return result

        # Events after the snapshot high-water mark are authoritative but must
        # not roll back or alter the snapshot merge that preceded them.
        for event in self.adapter.events_since(self.store.last_sequence()):
            self._buffer_event(buffered, event)
        for sequence in sorted(buffered):
            if sequence > self.store.last_sequence():
                self._apply_event(buffered[sequence])
        return result
