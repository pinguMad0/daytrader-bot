import json
import subprocess
import sys
import time
from datetime import UTC, datetime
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

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"
STREAM = "0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
SESSION = "rearm-rpc-session"
PAUSE = "operator review required"


def native_snapshot() -> dict[str, object]:
    return {
        "type": "snapshot",
        "version": 1,
        "session": SESSION,
        "run_epoch": 1,
        "sequence": 1,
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


def start_rearm(tmp_path: Path, *extra_args: str):
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    store = ExecutionStore(tmp_path / "execution.db")
    store.pause(PAUSE)
    store.close()
    pipe_name = f"daytrader-rearm-rpc-{id(tmp_path)}"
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
            "--rearm",
            *extra_args,
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    return process, rf"\\.\pipe\{pipe_name}"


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


def prepare_candidate(process, pipe_path: str):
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
        write_pipe_json(handle, native_snapshot())
        assert read_pipe_json(handle)["type"] == "snapshot_ack"
        events = []
        assert process.stdout is not None
        for line in process.stdout:
            event = json.loads(line)
            events.append(event)
            if event.get("status") == "rearm_prepared":
                return handle, events, event["candidate_digest"]
        raise AssertionError("listener exited without preparing rearm")
    except Exception:
        win32file.CloseHandle(handle)
        raise


def finish(process, handle, approval: str):
    try:
        assert process.stdin is not None
        process.stdin.write(approval + "\n")
        process.stdin.flush()
    finally:
        win32file.CloseHandle(handle)
    return process.communicate(timeout=10)


def test_native_rearm_requires_exact_digest_and_applies(tmp_path: Path) -> None:
    process, pipe_path = start_rearm(tmp_path)
    try:
        handle, events, digest = prepare_candidate(process, pipe_path)
        stdout, stderr = finish(process, handle, digest)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)

    assert process.returncode == 0, stderr
    events.extend(json.loads(line) for line in stdout.splitlines())
    assert events[-1] == {"status": "rearmed", "candidate_digest": digest}
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.pause_reason is None
    assert store.operator_rearm_candidates()[0]["state"] == "applied"
    assert [row["event_type"] for row in store.execution_gate_history()][-2:] == [
        "rearm_apply",
        "clear",
    ]
    store.close()


def test_native_rearm_wrong_digest_aborts_without_clearing(tmp_path: Path) -> None:
    process, pipe_path = start_rearm(tmp_path)
    try:
        handle, _, _ = prepare_candidate(process, pipe_path)
        _, _ = finish(process, handle, "wrong-approval")
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)

    assert process.returncode != 0
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.pause_reason == PAUSE
    assert store.operator_rearm_candidates()[0]["state"] == "aborted"
    assert store.execution_gate_history()[-1]["event_type"] == "rearm_abort"
    store.close()


def test_native_rearm_transport_expiry_during_approval_aborts(tmp_path: Path) -> None:
    process, pipe_path = start_rearm(
        tmp_path,
        "--freshness-seconds",
        "0.05",
        "--initial-backoff-seconds",
        "0.05",
        "--maximum-backoff-seconds",
        "0.1",
    )
    try:
        handle, _, digest = prepare_candidate(process, pipe_path)
        time.sleep(0.2)
        _, _ = finish(process, handle, digest)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)

    assert process.returncode != 0
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.pause_reason == PAUSE
    assert store.operator_rearm_candidates()[0]["state"] == "aborted"
    store.close()
