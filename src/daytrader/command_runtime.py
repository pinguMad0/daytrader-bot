from __future__ import annotations

import argparse
import json
import socket
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from daytrader.account_reconciliation import (
    AccountFirstReconciler,
    AccountObservationStatus,
    AccountReconciliationReport,
)
from daytrader.command_supervisor import (
    DispatchEvidence,
    OperationalCommandSupervisor,
    supervisor_config_hash,
)
from daytrader.execution import SnapshotResult, canonical_json
from daytrader.execution_store import ExecutionStore
from daytrader.locking import SingleWriterLock
from daytrader.models import Quote
from daytrader.ninjatrader import DEFAULT_FEED_PORT, FeedIngestor
from daytrader.ninjatrader_command import CommandReceipt, PersistentNinjaTraderCommandAdapter
from daytrader.ninjatrader_command_rpc import COMMAND_PIPE_NAME, NamedPipeCommandServer
from daytrader.ninjatrader_rpc import (
    DEFAULT_PIPE_NAME,
    NamedPipeSnapshotServer,
    NativeEventEnvelope,
    RpcSnapshot,
    SnapshotValidationError,
    _apply_native_event,
    _owned_native_snapshot,
)
from daytrader.ninjatrader_service import (
    LifecycleState,
    NativeSnapshotEvidence,
    ReconciliationHealthPolicy,
)
from daytrader.operator_rearm import ACTIVE_ORDER_STATES

ACTIVE_VENDOR_STATES = ACTIVE_ORDER_STATES


@dataclass(frozen=True)
class CommandRuntimeResult:
    status: str
    receipt: CommandReceipt | None
    recovery_receipt: CommandReceipt | None


class CommandRuntime:
    """Single-writer live command runtime with support-thread transport/quote ingestion."""

    def __init__(
        self,
        *,
        account: str,
        instrument: str,
        journal_directory: Path,
        command_id: str,
        approved_payload_hash: str,
        atm_template: str,
        confirm_simulation_account: bool,
        native_pipe_name: str = DEFAULT_PIPE_NAME,
        command_pipe_name: str = COMMAND_PIPE_NAME,
        feed_port: int = DEFAULT_FEED_PORT,
        vendor_instrument: str | None = None,
        run_epoch: int = 1,
        freshness_seconds: float = 5.0,
    ) -> None:
        if not account or not instrument or not command_id or not approved_payload_hash:
            raise ValueError("runtime account, instrument, command, and approval hash are required")
        if not atm_template.strip():
            raise ValueError("an explicit ATM template is required for protected entry")
        self.atm_template = atm_template
        if not confirm_simulation_account:
            raise ValueError("explicit simulation-account confirmation is required")
        if run_epoch <= 0 or not 0 < feed_port < 65536 or freshness_seconds <= 0:
            raise ValueError("runtime epoch, feed port, and freshness must be valid")
        self.account = account
        self.instrument = instrument
        self.journal_directory = journal_directory
        self.command_id = command_id
        self.approved_payload_hash = approved_payload_hash
        self.native_pipe_name = native_pipe_name
        self.command_pipe_name = command_pipe_name
        self.feed_port = feed_port
        self.vendor_instrument = vendor_instrument
        self.run_epoch = run_epoch
        self.freshness_seconds = freshness_seconds
        self.stop_event = threading.Event()
        self.command_done = threading.Event()
        self.latest_quote: Quote | None = None
        self.quote_lock = threading.Lock()

    def _start_quote_receiver(self, ingestor: FeedIngestor) -> threading.Thread:
        def receive() -> None:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as feed:
                    feed.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    feed.bind(("127.0.0.1", self.feed_port))
                    feed.settimeout(0.1)
                    while not self.stop_event.is_set():
                        try:
                            data, _ = feed.recvfrom(65535)
                        except TimeoutError:
                            ingestor.check_health(datetime.now(UTC))
                            continue
                        quote = ingestor.process_datagram(data, datetime.now(UTC))
                        print(
                            canonical_json(
                                {
                                    "status": "feed_packet",
                                    "quote_accepted": quote is not None,
                                    "reject_reason": ingestor.last_reject_reason,
                                }
                            ),
                            flush=True,
                        )
                        if quote is not None:
                            with self.quote_lock:
                                self.latest_quote = quote
            except Exception as exc:
                print(canonical_json({"status": "feed_error", "detail": str(exc)}), flush=True)

        thread = threading.Thread(target=receive, daemon=True)
        thread.start()
        return thread

    def _start_command_acceptor(self) -> threading.Thread:
        def accept() -> None:
            with NamedPipeCommandServer(
                self.account,
                self.instrument,
                pipe_name=self.command_pipe_name,
                run_epoch=self.run_epoch,
            ) as server:
                self._command_server = server
                server.accept()
                self._command_ready.set()
                self.command_done.wait()

        self._command_ready = threading.Event()
        self._command_server: NamedPipeCommandServer | None = None
        thread = threading.Thread(target=accept, daemon=True)
        thread.start()
        return thread

    def run(self) -> CommandRuntimeResult:
        with (
            SingleWriterLock(self.journal_directory / "writer.lock"),
            ExecutionStore(self.journal_directory / "execution.db") as store,
        ):
            command = store.get_command(self.command_id)
            if command.payload_hash != self.approved_payload_hash:
                raise ValueError("operator-approved payload hash does not match the persisted command")
            reconciler = AccountFirstReconciler(store)
            policy = ReconciliationHealthPolicy(
                event_cursor=store.last_sequence(),
                pause_reason=store.pause_reason,
                freshness_seconds=self.freshness_seconds,
                monotonic=time.monotonic,
            )
            feed_ingestor = FeedIngestor(
                self.journal_directory / "feed",
                vendor_instrument=self.vendor_instrument,
                canonical_instrument=self.instrument,
            )
            quote_thread = self._start_quote_receiver(feed_ingestor)
            command_thread = self._start_command_acceptor()
            active_config_hash: str | None = None
            latest_report: AccountReconciliationReport | None = None
            latest_snapshot: RpcSnapshot | None = None
            fresh_sequences: set[int] = set()
            result: CommandRuntimeResult | None = None

            def update_health(
                snapshot: RpcSnapshot, merge: SnapshotResult, new_poll: bool, audited: bool
            ) -> None:
                if snapshot.event_high_water is None:
                    raise SnapshotValidationError("native snapshot requires event high-water")
                evidence = NativeSnapshotEvidence(
                    snapshot.sequence,
                    merge,
                    new_poll,
                    True,
                    True,
                    store.last_sequence() == snapshot.event_high_water
                    and store.last_snapshot() == snapshot.event_high_water,
                    audited,
                    snapshot.order_status == "Connected" and snapshot.price_status == "Connected",
                )
                if policy.state is LifecycleState.REPLAYING:
                    policy.begin_baseline()
                if policy.state is LifecycleState.BASELINE_SYNC:
                    if new_poll:
                        policy.complete_baseline(evidence)
                        fresh_sequences.add(snapshot.sequence)
                    return
                if policy.state is LifecycleState.OBSERVING and policy.record_snapshot(evidence):
                    fresh_sequences.add(snapshot.sequence)

            def observe_event(envelope: NativeEventEnvelope) -> bool:
                applied, _ = _apply_native_event(store, envelope, self.account, self.instrument)
                if store.last_sequence() == envelope.sequence and policy.event_cursor < envelope.sequence:
                    if policy.state is LifecycleState.REPLAYING:
                        policy.record_replay_event(envelope.sequence)
                    elif policy.state is LifecycleState.OBSERVING:
                        policy.record_native_event(envelope.sequence)
                return applied

            def observe_legacy(snapshot: RpcSnapshot, received_time: datetime) -> None:
                raise SnapshotValidationError("command runtime requires native snapshots")

            def observe_native(snapshot: RpcSnapshot, received_time: datetime) -> None:
                nonlocal latest_report, latest_snapshot
                new_poll = server.last_is_new
                store.bind_native_stream(snapshot.stream_id, self.account, self.instrument)
                owned = _owned_native_snapshot(store, snapshot, self.account, self.instrument)
                merge = store.apply_snapshot(owned)
                if merge is SnapshotResult.STALE:
                    update_health(snapshot, merge, new_poll, False)
                    return
                latest_report = reconciler.reconcile(snapshot, received_time)
                latest_snapshot = snapshot
                update_health(snapshot, merge, new_poll, True)

            def maybe_dispatch() -> CommandRuntimeResult | None:
                nonlocal result
                if result is not None or not self._command_ready.is_set():
                    return None
                if latest_snapshot is None or latest_report is None or active_config_hash is None:
                    return None
                with self.quote_lock:
                    quote = self.latest_quote
                print(
                    canonical_json(
                        {
                            "status": "dispatch_waiting",
                            "command_ready": self._command_ready.is_set(),
                            "feed_healthy": feed_ingestor.healthy,
                            "quote_available": quote is not None,
                            "native_lifecycle": policy.state.value,
                            "native_audit": latest_report.status.value,
                        }
                    ),
                    flush=True,
                )
                if quote is None or not feed_ingestor.healthy:
                    return None
                adapter = PersistentNinjaTraderCommandAdapter(
                    store,
                    self._command_server,
                    account_alias=self.account,
                    instrument=self.instrument,
                    run_epoch=self.run_epoch,
                )
                supervisor = OperationalCommandSupervisor(
                    store,
                    adapter,
                    account_alias=self.account,
                    instrument=self.instrument,
                    config_hash=active_config_hash,
                )
                order_payload = json.loads(command.payload)
                evidence = DispatchEvidence(
                    health=policy.health(),
                    native_stream_id=latest_snapshot.stream_id or "",
                    native_session_id=latest_snapshot.session,
                    run_epoch=latest_snapshot.run_epoch,
                    account_alias=self.account,
                    instrument=self.instrument,
                    config_hash=active_config_hash,
                    quote=quote,
                    simulation_account=True,
                    risk_capacity_available=(
                        int(order_payload["quantity"]) == 1 and latest_snapshot.snapshot.signed_position == 0
                    ),
                    native_flat_position=(
                        latest_report.status is AccountObservationStatus.CLEAN
                        and latest_snapshot.snapshot.signed_position == 0
                    ),
                    native_working_order_count=sum(
                        order["state"] in ACTIVE_VENDOR_STATES for order in latest_snapshot.orders
                    ),
                )
                approval = supervisor.issue_approval(self.command_id, datetime.now(UTC))
                receipt = supervisor.dispatch(approval, evidence, datetime.now(UTC))
                if receipt is None:
                    assert self._command_server is not None
                    self._command_server.reconnect()
                recovery = adapter.recover(self.command_id) if receipt is None else None
                result = CommandRuntimeResult(
                    "acknowledged" if receipt is not None or recovery is not None else "unknown",
                    receipt,
                    recovery,
                )
                self.command_done.set()
                return result

            def suspend_watchdog(current_deadline: list[float]) -> None:
                current_deadline[0] = float("inf")

            deadline = [float("inf")]
            try:
                while result is None:
                    with NamedPipeSnapshotServer(
                        account=self.account,
                        instrument=self.instrument,
                        journal_directory=self.journal_directory,
                        pipe_name=self.native_pipe_name,
                        run_epoch=self.run_epoch,
                        observer=observe_legacy,
                        event_cursor=store.last_sequence(),
                        event_observer=observe_event,
                        native_observer=observe_native,
                        receive_started=lambda current=deadline: suspend_watchdog(current),
                    ) as server:
                        if policy.state is not LifecycleState.WAITING:
                            policy.wait_for_connection()
                        policy.begin_handshake()
                        try:
                            session = server.accept()
                        except EOFError:
                            reconciler.block_disconnect()
                            store.abort_command_approvals("native handshake disconnect")
                            policy.transport_disconnected("native handshake disconnect")
                            if not policy.reconnect_after_eof(self.stop_event.wait):
                                break
                            continue
                        if server.stream_id is None:
                            raise SnapshotValidationError("command runtime requires a native stream")
                        active_config_hash = supervisor_config_hash(
                            account_alias=self.account,
                            instrument=self.instrument,
                            native_stream_id=server.stream_id,
                            native_session_id=session,
                            run_epoch=self.run_epoch,
                            atm_template=self.atm_template,
                        )
                        recovered_baseline = (
                            server.poll_sequence > 0
                            and store.last_snapshot() >= 0
                            and store.last_snapshot() == store.last_sequence()
                        )
                        policy.recover_native_session(
                            server.poll_sequence,
                            baseline_established=recovered_baseline,
                        )
                        if recovered_baseline:
                            deadline[0] = time.monotonic() + self.freshness_seconds
                        watchdog_stopped = threading.Event()

                        def watch(
                            deadline: list[float] = deadline,
                            stopped: threading.Event = watchdog_stopped,
                            native_server: NamedPipeSnapshotServer = server,
                        ) -> None:
                            interval = min(0.1, self.freshness_seconds / 4)
                            while not stopped.wait(interval):
                                if time.monotonic() >= deadline[0]:
                                    native_server.close()
                                    return

                        watchdog = threading.Thread(target=watch, daemon=True)
                        watchdog.start()
                        print(
                            canonical_json({"status": "handshake", "session": session}),
                            flush=True,
                        )
                        try:
                            while result is None:
                                previous_deadline = deadline[0]
                                snapshot = None
                                try:
                                    snapshot = server.receive(datetime.now(UTC))
                                finally:
                                    if snapshot is not None and snapshot.sequence in fresh_sequences:
                                        deadline[0] = time.monotonic() + self.freshness_seconds
                                    else:
                                        deadline[0] = previous_deadline
                                outcome = maybe_dispatch()
                                if outcome is not None:
                                    return outcome
                        except EOFError:
                            reconciler.block_disconnect()
                            store.abort_command_approvals("native snapshot disconnect")
                            policy.transport_disconnected("native snapshot disconnect")
                            if not policy.reconnect_after_eof(self.stop_event.wait):
                                break
                        finally:
                            watchdog_stopped.set()
                            watchdog.join(timeout=2)
                if result is None:
                    raise RuntimeError("command runtime stopped before dispatch completed")
                return result
            finally:
                self.stop_event.set()
                self.command_done.set()
                store.abort_command_approvals("command runtime stopped")
                quote_thread.join(timeout=2)
                command_thread.join(timeout=2)


def main() -> None:
    parser = argparse.ArgumentParser(description="Single-writer native/quote command supervisor")
    parser.add_argument("--account", required=True)
    parser.add_argument("--instrument", default="MNQ MAR27")
    parser.add_argument("--journal-dir", type=Path, required=True)
    parser.add_argument("--command-id", required=True)
    parser.add_argument("--approve-payload-hash", required=True)
    parser.add_argument("--atm-template", required=True)
    parser.add_argument("--confirm-simulation-account", action="store_true")
    parser.add_argument("--native-pipe-name", default=DEFAULT_PIPE_NAME)
    parser.add_argument("--command-pipe-name", default=COMMAND_PIPE_NAME)
    parser.add_argument("--feed-port", type=int, default=DEFAULT_FEED_PORT)
    parser.add_argument("--vendor-instrument")
    parser.add_argument("--run-epoch", type=int, default=1)
    parser.add_argument("--freshness-seconds", type=float, default=5.0)
    args = parser.parse_args()
    runtime = CommandRuntime(
        account=args.account,
        instrument=args.instrument,
        journal_directory=args.journal_dir,
        command_id=args.command_id,
        approved_payload_hash=args.approve_payload_hash,
        atm_template=args.atm_template,
        confirm_simulation_account=args.confirm_simulation_account,
        native_pipe_name=args.native_pipe_name,
        command_pipe_name=args.command_pipe_name,
        feed_port=args.feed_port,
        vendor_instrument=args.vendor_instrument,
        run_epoch=args.run_epoch,
        freshness_seconds=args.freshness_seconds,
    )
    result = runtime.run()
    print(
        canonical_json(
            {
                "status": result.status,
                "receipt": result.receipt.to_dict() if result.receipt is not None else None,
                "recovery_receipt": (
                    result.recovery_receipt.to_dict() if result.recovery_receipt is not None else None
                ),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
