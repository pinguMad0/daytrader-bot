import json
import socket
import threading
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from daytrader.command_runtime import CommandRuntime
from daytrader.command_supervisor import DispatchGateError
from daytrader.execution import CommandState, build_bracket_intent, build_order_command
from daytrader.execution_store import ExecutionStore
from daytrader.models import Side
from daytrader.ninjatrader_command import ScriptedInMemoryCommandTransport
from daytrader.ninjatrader_rpc import (
    pywintypes,
    read_pipe_json,
    win32file,
    win32pipe,
    write_pipe_json,
)
from daytrader.sessions import SessionStatus

NOW = datetime.now(UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"
STREAM = "0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
SESSION = "command-runtime-session"


def prepared(store: ExecutionStore):
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4950.25"),
        target_price=Decimal("5050.25"),
        config_hash="command-runtime",
        created_time=NOW,
        decision_time=NOW,
    )
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    return command


def native_snapshot(sequence: int) -> dict[str, object]:
    return {
        "type": "snapshot",
        "version": 1,
        "session": SESSION,
        "run_epoch": 1,
        "sequence": sequence,
        "stream_id": STREAM,
        "event_high_water": 0,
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


def connect(pipe_path: str, *, command: bool):
    deadline = time.monotonic() + 5
    while True:
        try:
            handle = win32file.CreateFile(
                pipe_path,
                win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                0,
                None,
                win32file.OPEN_EXISTING,
                0,
                None,
            )
            break
        except pywintypes.error as exc:
            if exc.winerror not in {2, 231} or time.monotonic() >= deadline:
                raise
            time.sleep(0.02)
    win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
    hello = read_pipe_json(handle)
    assert hello["role"] == "command" if command else "read_only"
    write_pipe_json(
        handle,
        {
            "type": "handshake",
            "version": 1,
            "session": SESSION,
            "run_epoch": 1,
            "stream_id": STREAM,
            "account": ACCOUNT,
            "instrument": INSTRUMENT,
        },
    )
    return handle


def test_live_native_and_udp_quote_drive_single_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    monkeypatch.setattr(
        "daytrader.command_supervisor.CME_EQUITY_INDEX_CALENDAR",
        SimpleNamespace(
            status=lambda now: SessionStatus(True, now.date(), "deterministic open test session")
        ),
    )
    store = ExecutionStore(tmp_path / "execution.db")
    command = prepared(store)
    store.close()
    native_pipe = f"daytrader-runtime-native-{id(tmp_path)}"
    command_pipe = f"daytrader-runtime-command-{id(tmp_path)}"
    feed_port = 45000 + (id(tmp_path) % 1000)
    runtime = CommandRuntime(
        account=ACCOUNT,
        instrument=INSTRUMENT,
        journal_directory=tmp_path,
        command_id=command.command_id,
        approved_payload_hash=command.payload_hash,
        atm_template="Fixture-200T",
        confirm_simulation_account=True,
        native_pipe_name=native_pipe,
        command_pipe_name=command_pipe,
        feed_port=feed_port,
        freshness_seconds=2.0,
    )
    results = []
    errors = []

    def worker() -> None:
        try:
            results.append(runtime.run())
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    native = connect(rf"\\.\pipe\{native_pipe}", command=False)
    write_pipe_json(native, native_snapshot(1))
    assert read_pipe_json(native)["type"] == "snapshot_ack"
    scripted = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    command_client = connect(rf"\\.\pipe\{command_pipe}", command=True)

    timestamp = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    quote = {
        "type": "quote",
        "version": 1,
        "session": "feed-session",
        "root": "MNQ",
        "instrument": "MNQ DEC26",
        "sequence": 1,
        "bid": "5000.00",
        "ask": "5000.25",
        "bid_time": timestamp,
        "ask_time": timestamp,
        "exported_time": timestamp,
    }
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as feed:
        feed.sendto(json.dumps(quote).encode("utf-8"), ("127.0.0.1", feed_port))
    time.sleep(0.2)
    write_pipe_json(native, native_snapshot(2))
    assert read_pipe_json(native)["type"] == "snapshot_ack"
    if errors:
        raise errors[0]
    response = scripted.handle(read_pipe_json(command_client))
    write_pipe_json(command_client, response)

    thread.join(timeout=10)
    win32file.CloseHandle(native)
    win32file.CloseHandle(command_client)

    assert not errors
    assert not thread.is_alive()
    assert len(results) == 1
    assert results[0].status == "acknowledged"
    assert results[0].receipt is not None
    assert scripted.side_effect_count == 1

    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.command_approvals(command.command_id)[0]["state"] == "consumed"
    assert store.adapter_receipt(command.command_id) is not None


def test_wrong_approval_hash_stops_before_transport(tmp_path: Path) -> None:
    store = ExecutionStore(tmp_path / "execution.db")
    command = prepared(store)
    store.close()
    runtime = CommandRuntime(
        account=ACCOUNT,
        instrument=INSTRUMENT,
        journal_directory=tmp_path,
        command_id=command.command_id,
        approved_payload_hash="0" * 64,
        atm_template="Fixture-200T",
        confirm_simulation_account=True,
    )

    with pytest.raises(ValueError, match="does not match"):
        runtime.run()

    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.PENDING
    assert store.command_approvals(command.command_id) == []


def test_disconnect_pause_blocks_dispatch_after_reconnect(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    store = ExecutionStore(tmp_path / "execution.db")
    command = prepared(store)
    store.close()
    native_pipe = f"daytrader-runtime-native-disconnect-{id(tmp_path)}"
    command_pipe = f"daytrader-runtime-command-disconnect-{id(tmp_path)}"
    feed_port = 46000 + (id(tmp_path) % 1000)
    runtime = CommandRuntime(
        account=ACCOUNT,
        instrument=INSTRUMENT,
        journal_directory=tmp_path,
        command_id=command.command_id,
        approved_payload_hash=command.payload_hash,
        atm_template="Fixture-200T",
        confirm_simulation_account=True,
        native_pipe_name=native_pipe,
        command_pipe_name=command_pipe,
        feed_port=feed_port,
        freshness_seconds=0.2,
    )
    errors = []

    def worker() -> None:
        try:
            runtime.run()
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    native = connect(rf"\\.\pipe\{native_pipe}", command=False)
    write_pipe_json(native, native_snapshot(1))
    assert read_pipe_json(native)["type"] == "snapshot_ack"
    scripted = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    command_client = connect(rf"\\.\pipe\{command_pipe}", command=True)
    time.sleep(0.5)
    win32file.CloseHandle(native)

    native = connect(rf"\\.\pipe\{native_pipe}", command=False)
    timestamp = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    quote = {
        "type": "quote",
        "version": 1,
        "session": "feed-session",
        "root": "MNQ",
        "instrument": "MNQ DEC26",
        "sequence": 1,
        "bid": "5000.00",
        "ask": "5000.25",
        "bid_time": timestamp,
        "ask_time": timestamp,
        "exported_time": timestamp,
    }
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as feed:
        feed.sendto(json.dumps(quote).encode("utf-8"), ("127.0.0.1", feed_port))
    time.sleep(0.2)
    write_pipe_json(native, native_snapshot(2))
    assert read_pipe_json(native)["type"] == "snapshot_ack"
    thread.join(timeout=10)
    win32file.CloseHandle(native)
    win32file.CloseHandle(command_client)

    assert not thread.is_alive()
    assert len(errors) == 1 and isinstance(errors[0], DispatchGateError)
    assert scripted.side_effect_count == 0
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.PENDING
    assert store.pause_reason == "account-first reconciliation disconnected"
    assert store.command_approvals(command.command_id)[0]["state"] == "aborted"


def test_submit_disconnect_reconnects_for_probe_without_resubmission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    monkeypatch.setattr(
        "daytrader.command_supervisor.CME_EQUITY_INDEX_CALENDAR",
        SimpleNamespace(
            status=lambda now: SessionStatus(True, now.date(), "deterministic open test session")
        ),
    )
    store = ExecutionStore(tmp_path / "execution.db")
    command = prepared(store)
    store.close()
    native_pipe = f"daytrader-runtime-native-probe-{id(tmp_path)}"
    command_pipe = f"daytrader-runtime-command-probe-{id(tmp_path)}"
    feed_port = 47000 + (id(tmp_path) % 1000)
    runtime = CommandRuntime(
        account=ACCOUNT,
        instrument=INSTRUMENT,
        journal_directory=tmp_path,
        command_id=command.command_id,
        approved_payload_hash=command.payload_hash,
        atm_template="Fixture-200T",
        confirm_simulation_account=True,
        native_pipe_name=native_pipe,
        command_pipe_name=command_pipe,
        feed_port=feed_port,
        freshness_seconds=2.0,
    )
    results = []
    errors = []

    def worker() -> None:
        try:
            results.append(runtime.run())
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    native = connect(rf"\\.\pipe\{native_pipe}", command=False)
    write_pipe_json(native, native_snapshot(1))
    assert read_pipe_json(native)["type"] == "snapshot_ack"
    scripted = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    command_client = connect(rf"\\.\pipe\{command_pipe}", command=True)

    timestamp = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    quote = {
        "type": "quote",
        "version": 1,
        "session": "feed-session",
        "root": "MNQ",
        "instrument": "MNQ DEC26",
        "sequence": 1,
        "bid": "5000.00",
        "ask": "5000.25",
        "bid_time": timestamp,
        "ask_time": timestamp,
        "exported_time": timestamp,
    }
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as feed:
        feed.sendto(json.dumps(quote).encode("utf-8"), ("127.0.0.1", feed_port))
    time.sleep(0.2)
    write_pipe_json(native, native_snapshot(2))
    assert read_pipe_json(native)["type"] == "snapshot_ack"
    submit = read_pipe_json(command_client)
    assert submit["operation"] == "submit"
    scripted.handle(submit)
    win32file.CloseHandle(command_client)

    recovery_errors = []

    def recover_client() -> None:
        try:
            recovered = connect(rf"\\.\pipe\{command_pipe}", command=True)
            probe = read_pipe_json(recovered)
            assert probe["operation"] == "probe"
            response = scripted.handle(probe)
            write_pipe_json(recovered, response)
            win32file.CloseHandle(recovered)
        except Exception as exc:
            recovery_errors.append(exc)

    time.sleep(0.2)
    recovery = threading.Thread(target=recover_client)
    recovery.start()
    thread.join(timeout=10)
    recovery.join(timeout=5)
    win32file.CloseHandle(native)

    assert not errors
    assert not recovery_errors
    assert not thread.is_alive()
    assert not recovery.is_alive()
    assert len(results) == 1
    assert results[0].status == "acknowledged"
    assert results[0].receipt is None
    assert results[0].recovery_receipt is not None
    assert scripted.side_effect_count == 1

    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.is_paused()
    assert [row["direction"] for row in store.command_frame_history(command.command_id)] == [
        "submit",
        "probe",
        "probe_result",
        "submit_receipt",
    ]
