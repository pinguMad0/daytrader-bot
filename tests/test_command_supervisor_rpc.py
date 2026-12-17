import threading
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.command_supervisor import DispatchEvidence, OperationalCommandSupervisor
from daytrader.execution import (
    CommandState,
    SnapshotResult,
    build_bracket_intent,
    build_order_command,
)
from daytrader.execution_store import ExecutionStore
from daytrader.models import Quote, Side
from daytrader.ninjatrader_command import ScriptedInMemoryCommandTransport
from daytrader.ninjatrader_command_rpc import NamedPipeCommandServer
from daytrader.ninjatrader_rpc import (
    pywintypes,
    read_pipe_json,
    win32file,
    win32pipe,
    write_pipe_json,
)
from daytrader.ninjatrader_service import LifecycleState, ServiceHealth

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"


def prepared(store: ExecutionStore):
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4950.25"),
        target_price=Decimal("5050.25"),
        config_hash="supervisor-rpc",
        created_time=NOW,
        decision_time=NOW,
    )
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    return command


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
    return DispatchEvidence(
        health,
        "native-stream",
        "native-session",
        1,
        ACCOUNT,
        INSTRUMENT,
        "supervisor-rpc",
        Quote("MNQ", Decimal("5000.00"), Decimal("5000.25"), NOW, NOW, 1),
        True,
        True,
        True,
        0,
    )


def connect(pipe_path: str):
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
    assert read_pipe_json(handle)["role"] == "command"
    write_pipe_json(
        handle,
        {
            "type": "handshake",
            "version": 1,
            "account": ACCOUNT,
            "instrument": INSTRUMENT,
            "run_epoch": 1,
        },
    )
    return handle


def test_supervisor_single_use_approval_dispatches_over_real_pipe(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    store = ExecutionStore(tmp_path / "execution.db")
    command = prepared(store)
    store.close()
    scripted = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    server = NamedPipeCommandServer(
        ACCOUNT,
        INSTRUMENT,
        pipe_name=f"daytrader-supervisor-{id(tmp_path)}",
    )
    errors = []

    def worker() -> None:
        try:
            with server, ExecutionStore(tmp_path / "execution.db") as worker_store:
                server.accept()
                from daytrader.ninjatrader_command import PersistentNinjaTraderCommandAdapter

                adapter = PersistentNinjaTraderCommandAdapter(
                    worker_store,
                    server,
                    account_alias=ACCOUNT,
                    instrument=INSTRUMENT,
                    run_epoch=1,
                )
                supervisor = OperationalCommandSupervisor(
                    worker_store,
                    adapter,
                    account_alias=ACCOUNT,
                    instrument=INSTRUMENT,
                    config_hash="supervisor-rpc",
                )
                approval = supervisor.issue_approval(command.command_id, NOW)
                assert supervisor.dispatch(approval, evidence(), NOW + timedelta(seconds=1)) is not None
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    handle = connect(server.pipe_path)
    response = scripted.handle(read_pipe_json(handle))
    write_pipe_json(handle, response)
    win32file.CloseHandle(handle)
    thread.join(timeout=5)

    assert not errors
    assert not thread.is_alive()
    assert scripted.side_effect_count == 1
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.command_approvals(command.command_id)[0]["state"] == "consumed"
    assert store.adapter_receipt(command.command_id) is not None
