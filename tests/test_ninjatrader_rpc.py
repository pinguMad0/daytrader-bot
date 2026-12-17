import json
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from daytrader.execution import OrderState
from daytrader.ninjatrader_rpc import (
    NamedPipeSnapshotServer,
    SnapshotIngestor,
    SnapshotValidationError,
    _OverlappedOperation,
    pywintypes,
    read_pipe_json,
    validate_snapshot,
    win32file,
    win32pipe,
    write_pipe_json,
)

NOW = datetime(2026, 11, 23, 20, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"


def snapshot(sequence: int = 1, *, session: str = "session-a") -> dict[str, object]:
    return {
        "type": "snapshot",
        "version": 1,
        "session": session,
        "run_epoch": 1,
        "sequence": sequence,
        "account": ACCOUNT,
        "instrument": INSTRUMENT,
        "order_status": "Connected",
        "price_status": "Connected",
        "simulation_reset": False,
        "atomic": False,
        "foreign_order_count": 0,
        "foreign_execution_count": 0,
        "position": {"signed_quantity": 1, "average_price": "5000.25"},
        "orders": [
            {
                "name": "dt1.0123456789abcdef0123456789abcdef.entry",
                "order_id": "vendor-order-1",
                "action": "Buy",
                "order_type": "Limit",
                "time_in_force": "Ioc",
                "state": "Filled",
                "quantity": 1,
                "filled": 1,
                "average_fill_price": "5000.25",
                "limit_price": "5000.25",
                "stop_price": None,
                "oco": None,
                "time": "2026-11-23T20:00:00Z",
            }
        ],
        "executions": [
            {
                "execution_id": "execution-1",
                "name": "dt1.0123456789abcdef0123456789abcdef.entry",
                "order_id": "vendor-order-1",
                "side": "buy",
                "quantity": 1,
                "price": "5000.25",
                "commission": "0.50",
                "time": "2026-11-23T20:00:00Z",
            }
        ],
    }


def test_snapshot_validation_maps_canonical_order_and_execution_fields() -> None:
    result = validate_snapshot(snapshot(), expected_account=ACCOUNT, expected_instrument=INSTRUMENT)

    assert result.snapshot.watermark == 1
    assert result.snapshot.signed_position == 1
    assert result.orders[0]["state"] == OrderState.FILLED.value
    assert result.snapshot.orders[0].state is OrderState.FILLED
    assert result.executions[0]["execution_id"] == "execution-1"
    assert result.order_status == "Connected"


def test_snapshot_rejects_wrong_account() -> None:
    with pytest.raises(SnapshotValidationError, match="account"):
        validate_snapshot(snapshot(), expected_account="other", expected_instrument=INSTRUMENT)


def test_snapshot_maps_ninjatrader_working_order_state() -> None:
    payload = snapshot()
    payload["orders"][0]["state"] = "Working"
    payload["orders"][0]["filled"] = 0
    payload["orders"][0]["average_fill_price"] = None

    result = validate_snapshot(payload, expected_account=ACCOUNT, expected_instrument=INSTRUMENT)

    assert result.orders[0]["state"] == OrderState.WORKING.value


def test_ingestor_rejects_duplicate_and_blocks_after_gap(tmp_path: Path) -> None:
    feed = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)
    assert feed.process(snapshot(), NOW) is not None
    assert feed.process(snapshot(), NOW) is None

    with pytest.raises(SnapshotValidationError, match="gap"):
        feed.process(snapshot(3), NOW)
    with pytest.raises(SnapshotValidationError, match="gap"):
        feed.process(snapshot(4), NOW)

    with pytest.raises(SnapshotValidationError, match="gap"):
        feed.process(snapshot(1, session="session-b"), NOW)


def test_ingestor_rejects_unnegotiated_session(tmp_path: Path) -> None:
    feed = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)
    with pytest.raises(SnapshotValidationError, match="session"):
        feed.process(snapshot(session="session-b"), NOW)


def test_ingestor_recovers_sequence_for_the_same_session(tmp_path: Path) -> None:
    first = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)
    assert first.process(snapshot(), NOW) is not None

    recovered = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)

    assert recovered.last_sequence == 1
    assert recovered.last_hash is not None
    assert recovered.process(snapshot(), NOW) is None
    assert recovered.process(snapshot(2), NOW) is not None
    conflict = snapshot(2)
    conflict["position"]["average_price"] = "9999"
    with pytest.raises(SnapshotValidationError, match="different content"):
        recovered.process(conflict, NOW)


def test_ingestor_recovery_does_not_mix_sessions(tmp_path: Path) -> None:
    first = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)
    assert first.process(snapshot(), NOW) is not None
    other = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-b", 1)

    assert other.last_sequence == 0
    assert other.process(snapshot(session="session-b"), NOW) is not None


def test_ingestor_recovery_rejects_corrupt_journal(tmp_path: Path) -> None:
    (tmp_path / "snapshots.jsonl").write_text("{not-json}\n", encoding="utf-8")

    with pytest.raises(SnapshotValidationError, match="corrupt snapshot journal"):
        SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)


def test_named_pipe_handshake_and_snapshot_round_trip(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    pipe_name = f"daytrader-test-{id(threading.current_thread())}"
    server = NamedPipeSnapshotServer(ACCOUNT, INSTRUMENT, tmp_path, pipe_name=pipe_name)
    client_result: dict[str, object] = {}

    with server:

        def client() -> None:
            handle = win32file.CreateFile(
                server.pipe_path,
                win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                0,
                None,
                win32file.OPEN_EXISTING,
                0,
                None,
            )
            try:
                win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
                hello = read_pipe_json(handle)
                assert hello["role"] == "read_only"
                write_pipe_json(
                    handle,
                    {
                        "type": "handshake",
                        "version": 1,
                        "session": "pipe-session",
                        "run_epoch": 1,
                        "account": ACCOUNT,
                        "instrument": INSTRUMENT,
                    },
                )
                write_pipe_json(handle, snapshot(session="pipe-session"))
                acknowledgement = read_pipe_json(handle)
                assert acknowledgement["type"] == "snapshot_ack"
                assert acknowledgement["sequence"] == 1
                client_result["completed"] = True
            finally:
                win32file.CloseHandle(handle)

        thread = threading.Thread(target=client)
        thread.start()
        assert server.accept() == "pipe-session"
        result = server.receive(NOW)
        thread.join(timeout=5)

    assert result is not None
    assert result.session == "pipe-session"
    assert client_result["completed"] is True
    assert (tmp_path / "snapshots.jsonl").exists()


def test_named_pipe_reconnect_recovers_session_sequence(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    pipe_name = f"daytrader-reconnect-{id(tmp_path)}"

    def exchange(sequence: int) -> None:
        server = NamedPipeSnapshotServer(ACCOUNT, INSTRUMENT, tmp_path, pipe_name=pipe_name)
        with server:

            def client() -> None:
                handle = win32file.CreateFile(
                    server.pipe_path,
                    win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                    0,
                    None,
                    win32file.OPEN_EXISTING,
                    0,
                    None,
                )
                try:
                    win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
                    assert read_pipe_json(handle)["role"] == "read_only"
                    write_pipe_json(
                        handle,
                        {
                            "type": "handshake",
                            "version": 1,
                            "session": "pipe-session",
                            "run_epoch": 1,
                            "account": ACCOUNT,
                            "instrument": INSTRUMENT,
                        },
                    )
                    write_pipe_json(handle, snapshot(sequence, session="pipe-session"))
                    acknowledgement = read_pipe_json(handle)
                    assert acknowledgement["sequence"] == sequence
                finally:
                    win32file.CloseHandle(handle)

            thread = threading.Thread(target=client)
            thread.start()
            assert server.accept() == "pipe-session"
            result = server.receive(NOW)
            thread.join(timeout=5)
            assert result is not None
            assert result.sequence == sequence
            assert thread.is_alive() is False

    exchange(1)
    exchange(2)


def test_duplicate_snapshot_is_reaudited_before_each_acknowledgement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    observed: list[int] = []
    server = NamedPipeSnapshotServer(
        ACCOUNT,
        INSTRUMENT,
        tmp_path,
        observer=lambda snapshot, _: observed.append(snapshot.sequence),
    )
    server._handle = object()
    server._ingestor = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "pipe-session", 1)
    payloads = iter([snapshot(session="pipe-session"), snapshot(session="pipe-session")])

    class Reader:
        def read(self) -> dict[str, object]:
            return next(payloads)

    server._reader = Reader()
    acknowledgements: list[dict[str, Any]] = []
    monkeypatch.setattr(server, "_write_json", acknowledgements.append)

    assert server.receive(NOW) is not None
    assert server.receive(NOW) is None
    assert observed == [1, 1]
    assert [payload["type"] for payload in acknowledgements] == [
        "snapshot_ack",
        "snapshot_ack",
    ]


def test_observer_failure_prevents_snapshot_acknowledgement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_observer(snapshot: object, received_time: datetime) -> None:
        raise RuntimeError("audit failed")

    server = NamedPipeSnapshotServer(ACCOUNT, INSTRUMENT, tmp_path, observer=fail_observer)
    server._handle = object()
    server._ingestor = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "pipe-session", 1)

    class Reader:
        def read(self) -> dict[str, object]:
            return snapshot(session="pipe-session")

    server._reader = Reader()
    acknowledgements: list[dict[str, Any]] = []
    monkeypatch.setattr(server, "_write_json", acknowledgements.append)

    with pytest.raises(RuntimeError, match="audit failed"):
        server.receive(NOW)
    assert acknowledgements == []


def test_receive_started_runs_before_snapshot_observer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events = []
    server = NamedPipeSnapshotServer(
        ACCOUNT,
        INSTRUMENT,
        tmp_path,
        observer=lambda snapshot, received: events.append("observer"),
        receive_started=lambda: events.append("started"),
    )
    server._handle = object()
    server._ingestor = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "pipe-session", 1)

    class Reader:
        def read(self) -> dict[str, object]:
            return snapshot(session="pipe-session")

    server._reader = Reader()
    monkeypatch.setattr(server, "_write_json", lambda payload: None)
    server.receive(NOW)
    assert events == ["started", "observer"]


def test_cli_rejects_execution_db_outside_journal_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from daytrader.ninjatrader_rpc import main

    journal = tmp_path / "journal"
    external_db = tmp_path / "external.db"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "daytrader.ninjatrader_rpc",
            "--account",
            ACCOUNT,
            "--journal-dir",
            str(journal),
            "--execution-db",
            str(external_db),
        ],
    )

    with pytest.raises(SystemExit) as error:
        main()

    assert error.value.code == 2
    assert "directly inside --journal-dir" in capsys.readouterr().err
    assert not external_db.exists()
    assert not journal.exists()


def test_cli_retries_handshake_disconnect(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    pipe_name = f"daytrader-cli-reconnect-{id(tmp_path)}"
    pipe_path = rf"\\.\pipe\{pipe_name}"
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
            "1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    def connect() -> object:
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

    try:
        win32file.CloseHandle(connect())
        handle = connect()
        try:
            win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
            assert read_pipe_json(handle)["role"] == "read_only"
            write_pipe_json(
                handle,
                {
                    "type": "handshake",
                    "version": 1,
                    "session": "pipe-session",
                    "run_epoch": 1,
                    "account": ACCOUNT,
                    "instrument": INSTRUMENT,
                },
            )
            flat = snapshot(session="pipe-session")
            flat["position"] = {"signed_quantity": 0, "average_price": None}
            flat["orders"] = []
            flat["executions"] = []
            write_pipe_json(handle, flat)
            assert read_pipe_json(handle)["type"] == "snapshot_ack"
        finally:
            win32file.CloseHandle(handle)
        stdout, stderr = process.communicate(timeout=10)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)

    assert process.returncode == 0, stderr
    events = [json.loads(line) for line in stdout.splitlines()]
    assert any(
        event.get("status") == "disconnected" and event.get("stage") == "handshake" for event in events
    )
    snapshot_event = next(event for event in events if event.get("sequence") == 1)
    assert snapshot_event["reconciliation"] == "clean"
    assert snapshot_event["reconciliation_reasons"] == []
    assert snapshot_event["execution_paused"] is True
    assert (tmp_path / "execution.db").exists()


def test_ingestor_rejects_wrong_epoch_and_conflicting_duplicate(tmp_path: Path) -> None:
    feed = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)
    wrong_epoch = snapshot()
    wrong_epoch["run_epoch"] = 2
    with pytest.raises(SnapshotValidationError, match="epoch"):
        feed.process(wrong_epoch, NOW)

    assert feed.process(snapshot(), NOW) is not None
    conflict = snapshot()
    conflict["position"]["average_price"] = "9999"
    with pytest.raises(SnapshotValidationError, match="different content"):
        feed.process(conflict, NOW)


def test_ingestor_rejects_every_sequence_older_than_the_latest(tmp_path: Path) -> None:
    feed = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)
    assert feed.process(snapshot(), NOW) is not None
    assert feed.process(snapshot(2), NOW) is not None

    with pytest.raises(SnapshotValidationError, match="older"):
        feed.process(snapshot(), NOW)
    with pytest.raises(SnapshotValidationError, match="older"):
        feed.process(snapshot(3), NOW)


def test_simulation_reset_latches_until_new_handshake(tmp_path: Path) -> None:
    feed = SnapshotIngestor(tmp_path, ACCOUNT, INSTRUMENT, "session-a", 1)
    reset = snapshot()
    reset["simulation_reset"] = True
    assert feed.process(reset, NOW) is not None

    invalid_clear = snapshot(2)
    with pytest.raises(SnapshotValidationError, match="cannot clear"):
        feed.process(invalid_clear, NOW)

    latched = snapshot(2)
    latched["simulation_reset"] = True
    assert feed.process(latched, NOW) is not None


def test_blank_vendor_fields_are_transport_valid_but_not_correlation_valid() -> None:
    payload = snapshot()
    payload["orders"][0]["name"] = ""
    payload["orders"][0]["order_id"] = ""
    payload["executions"][0]["name"] = ""
    payload["executions"][0]["order_id"] = ""

    result = validate_snapshot(payload, expected_account=ACCOUNT, expected_instrument=INSTRUMENT)

    assert result.orders[0]["correlation_valid"] is False
    assert result.executions[0]["correlation_valid"] is False


def test_connect_no_data_is_a_disconnect(monkeypatch: pytest.MonkeyPatch) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    operation = _OverlappedOperation(object())

    def no_data(*_: object) -> None:
        raise pywintypes.error(232, "ConnectNamedPipe", "The pipe is being closed.")

    monkeypatch.setattr(win32pipe, "ConnectNamedPipe", no_data)
    try:
        with pytest.raises(EOFError, match="disconnected"):
            operation.connect(None)
    finally:
        operation.close()


def test_close_without_client_is_idempotent(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    server = NamedPipeSnapshotServer(
        ACCOUNT, INSTRUMENT, tmp_path, pipe_name=f"daytrader-close-{id(tmp_path)}"
    )
    with server:
        pass
    server.close()


def test_close_cancels_blocked_accept_from_another_thread(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    server = NamedPipeSnapshotServer(
        ACCOUNT, INSTRUMENT, tmp_path, pipe_name=f"daytrader-cancel-{id(tmp_path)}"
    )
    result: dict[str, object] = {}
    with server:

        def accept() -> None:
            try:
                server.accept()
            except Exception as exc:
                result["cancelled"] = type(exc).__name__

        thread = threading.Thread(target=accept)
        thread.start()
        time.sleep(0.1)
        assert thread.is_alive() is True
        server.close()
        thread.join(timeout=3)

    assert thread.is_alive() is False
    assert result["cancelled"] == "EOFError"


def test_close_cancels_blocked_read_after_handshake(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    server = NamedPipeSnapshotServer(
        ACCOUNT, INSTRUMENT, tmp_path, pipe_name=f"daytrader-read-cancel-{id(tmp_path)}"
    )
    result: dict[str, object] = {}
    with server:

        def client() -> None:
            handle = win32file.CreateFile(
                server.pipe_path,
                win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                0,
                None,
                win32file.OPEN_EXISTING,
                0,
                None,
            )
            try:
                win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
                assert read_pipe_json(handle)["role"] == "read_only"
                write_pipe_json(
                    handle,
                    {
                        "type": "handshake",
                        "version": 1,
                        "session": "pipe-session",
                        "run_epoch": 1,
                        "account": ACCOUNT,
                        "instrument": INSTRUMENT,
                    },
                )
                time.sleep(2)
            finally:
                win32file.CloseHandle(handle)

        client_thread = threading.Thread(target=client)
        client_thread.start()
        assert server.accept() == "pipe-session"

        def receive() -> None:
            try:
                server.receive(NOW)
            except Exception as exc:
                result["cancelled"] = type(exc).__name__

        read_thread = threading.Thread(target=receive)
        read_thread.start()
        time.sleep(0.1)
        assert read_thread.is_alive() is True
        server.close()
        read_thread.join(timeout=3)
        client_thread.join(timeout=3)

    assert read_thread.is_alive() is False
    assert result["cancelled"] == "EOFError"


def test_close_cancels_blocked_hello_write(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    server = NamedPipeSnapshotServer(
        ACCOUNT, INSTRUMENT, tmp_path, pipe_name=f"daytrader-write-cancel-{id(tmp_path)}"
    )
    result: dict[str, object] = {}
    with server:
        client = win32file.CreateFile(
            server.pipe_path,
            win32file.GENERIC_READ | win32file.GENERIC_WRITE,
            0,
            None,
            win32file.OPEN_EXISTING,
            0,
            None,
        )
        try:

            def accept() -> None:
                try:
                    server.accept()
                except Exception as exc:
                    result["cancelled"] = type(exc).__name__

            thread = threading.Thread(target=accept)
            thread.start()
            time.sleep(0.1)
            assert thread.is_alive() is True
            server.close()
            thread.join(timeout=3)
        finally:
            win32file.CloseHandle(client)

    assert thread.is_alive() is False
    assert result["cancelled"] == "EOFError"


def test_fragmented_large_snapshot_round_trip(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None:
        pytest.skip("named-pipe transport requires Windows")
    payload = snapshot(session="pipe-session")
    payload["executions"] = [
        {
            "execution_id": f"execution-{index}",
            "name": "dt1.0123456789abcdef0123456789abcdef.entry",
            "order_id": "vendor-order-1",
            "side": "buy",
            "quantity": 1,
            "price": "5000.25",
            "commission": "0.50",
            "time": "2026-11-23T20:00:00Z",
        }
        for index in range(1500)
    ]
    pipe_name = f"daytrader-fragments-{id(payload)}"
    server = NamedPipeSnapshotServer(ACCOUNT, INSTRUMENT, tmp_path, pipe_name=pipe_name)
    with server:

        def client() -> None:
            handle = win32file.CreateFile(
                server.pipe_path,
                win32file.GENERIC_READ | win32file.GENERIC_WRITE,
                0,
                None,
                win32file.OPEN_EXISTING,
                0,
                None,
            )
            try:
                win32pipe.SetNamedPipeHandleState(handle, win32pipe.PIPE_READMODE_BYTE, None, None)
                assert read_pipe_json(handle)["role"] == "read_only"
                write_pipe_json(
                    handle,
                    {
                        "type": "handshake",
                        "version": 1,
                        "session": "pipe-session",
                        "run_epoch": 1,
                        "account": ACCOUNT,
                        "instrument": INSTRUMENT,
                    },
                )
                data = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
                assert len(data) > 65536
                for offset in range(0, len(data), 997):
                    win32file.WriteFile(handle, data[offset : offset + 997])
                assert read_pipe_json(handle)["type"] == "snapshot_ack"
            finally:
                win32file.CloseHandle(handle)

        thread = threading.Thread(target=client)
        thread.start()
        assert server.accept() == "pipe-session"
        result = server.receive(NOW)
        thread.join(timeout=5)

    assert result is not None
    assert len(result.executions) == 1500
