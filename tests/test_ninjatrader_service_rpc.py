import json
import subprocess
import sys
import time
from pathlib import Path

import pytest

from daytrader.execution_store import ExecutionStore
from daytrader.ninjatrader_rpc import (
    pywintypes,
    read_pipe_json,
    win32file,
    win32pipe,
    write_pipe_json,
)

ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"
STREAM = "0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
SESSION = "service-rpc-session"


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


def connect(pipe_path: str):
    deadline = time.monotonic() + 5
    while True:
        try:
            return win32file.CreateFile(
                pipe_path,
                win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                0,
                None,
                win32file.OPEN_EXISTING,
                0,
                None,
            )
        except pywintypes.error as exc:
            if exc.winerror not in {2, 231} or time.monotonic() >= deadline:
                raise
            time.sleep(0.02)


def exchange(pipe_path: str, sequence: int, *, keep_open: bool = False):
    handle = connect(pipe_path)
    try:
        win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
        assert read_pipe_json(handle)["event_cursor"] == 0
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
        write_pipe_json(handle, native_snapshot(sequence))
        assert read_pipe_json(handle)["type"] == "snapshot_ack"
    finally:
        if not keep_open:
            win32file.CloseHandle(handle)
    return handle


def test_native_freshness_timeout_reconnects_and_pause_stays_latched(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    pipe_name = f"daytrader-service-rpc-{id(tmp_path)}"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "daytrader.ninjatrader_rpc",
            "--account",
            ACCOUNT,
            "--instrument",
            INSTRUMENT,
            "--pipe-name",
            pipe_name,
            "--journal-dir",
            str(tmp_path),
            "--count",
            "0",
            "--freshness-seconds",
            "0.2",
            "--initial-backoff-seconds",
            "0.05",
            "--maximum-backoff-seconds",
            "0.1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    pipe_path = rf"\\.\pipe\{pipe_name}"
    try:
        first = exchange(pipe_path, 1, keep_open=True)
        time.sleep(0.5)
        win32file.CloseHandle(first)
        exchange(pipe_path, 2)
        time.sleep(0.1)
    finally:
        if process.poll() is None:
            process.terminate()
        stdout, stderr = process.communicate(timeout=10)

    assert process.returncode is not None
    events = [json.loads(line) for line in stdout.splitlines()]
    disconnects = [event for event in events if event.get("status") == "disconnected"]
    assert any("deadline expired" in event["detail"] for event in disconnects), (stderr, disconnects)
    second = next(event for event in events if event.get("sequence") == 2)
    assert second["native_snapshot_result"] == "duplicate_clean"
    assert second["lifecycle_state"] == "observing"
    assert second["account_view_fresh"] is True
    assert second["execution_paused"] is True

    store = ExecutionStore(tmp_path / "execution.db")
    assert store.pause_reason == "account-first reconciliation disconnected"
    store.close()
