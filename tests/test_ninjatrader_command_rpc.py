import subprocess
import threading
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.execution import CommandState, build_bracket_intent, build_order_command
from daytrader.execution_store import ExecutionStore
from daytrader.models import Side
from daytrader.ninjatrader_command import (
    PersistentNinjaTraderCommandAdapter,
    ScriptedInMemoryCommandTransport,
)
from daytrader.ninjatrader_command_rpc import NamedPipeCommandServer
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


def prepared(store: ExecutionStore):
    intent = build_bracket_intent(
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        side=Side.BUY,
        entry_limit_price=Decimal("5000.25"),
        stop_price=Decimal("4950.25"),
        target_price=Decimal("5050.25"),
        config_hash="command-rpc-test",
        created_time=NOW,
        decision_time=NOW,
    )
    command = build_order_command(intent.entry, run_epoch=1, created_time=NOW)
    store.record_intent(intent)
    store.approve_intent(intent.intent_id)
    store.prepare_command(command)
    return command


def adapter(store: ExecutionStore, server: NamedPipeCommandServer):
    return PersistentNinjaTraderCommandAdapter(
        store,
        server,
        account_alias=ACCOUNT,
        instrument=INSTRUMENT,
        run_epoch=1,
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
    hello = read_pipe_json(handle)
    assert hello["role"] == "command"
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


def test_real_pipe_submit_and_receipt_persistence(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    store = ExecutionStore(tmp_path / "execution.db")
    command = prepared(store)
    store.close()
    scripted = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    server = NamedPipeCommandServer(
        ACCOUNT,
        INSTRUMENT,
        pipe_name=f"daytrader-command-{id(tmp_path)}",
    )
    errors = []

    def worker() -> None:
        try:
            with server, ExecutionStore(tmp_path / "execution.db") as worker_store:
                server.accept()
                assert adapter(worker_store, server).dispatch(command.command_id) is not None
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    handle = connect(server.pipe_path)
    if errors:
        raise errors[0]
    response = scripted.handle(read_pipe_json(handle))
    write_pipe_json(handle, response)
    win32file.CloseHandle(handle)
    thread.join(timeout=5)

    assert not errors
    assert not thread.is_alive()
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.adapter_receipt(command.command_id) is not None
    assert scripted.side_effect_count == 1


def test_real_pipe_timeout_then_probe_recovers_without_rearm(tmp_path: Path) -> None:
    if win32file is None or win32pipe is None or pywintypes is None:
        pytest.skip("named-pipe transport requires Windows")
    store = ExecutionStore(tmp_path / "execution.db")
    command = prepared(store)
    store.close()
    scripted = ScriptedInMemoryCommandTransport(ACCOUNT, INSTRUMENT)
    pipe_name = f"daytrader-command-recovery-{id(tmp_path)}"
    errors = []

    def dispatch_worker() -> None:
        try:
            with (
                NamedPipeCommandServer(ACCOUNT, INSTRUMENT, pipe_name=pipe_name) as server,
                ExecutionStore(tmp_path / "execution.db") as worker_store,
            ):
                server.accept()
                assert adapter(worker_store, server).dispatch(command.command_id) is None
        except Exception as exc:
            errors.append(exc)

    first = threading.Thread(target=dispatch_worker)
    first.start()
    handle = connect(rf"\\.\pipe\{pipe_name}")
    scripted.handle(read_pipe_json(handle))
    win32file.CloseHandle(handle)
    first.join(timeout=5)
    assert not errors
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.UNKNOWN
    store.close()

    def recovery_worker() -> None:
        try:
            with (
                NamedPipeCommandServer(ACCOUNT, INSTRUMENT, pipe_name=pipe_name) as server,
                ExecutionStore(tmp_path / "execution.db") as worker_store,
            ):
                server.accept()
                assert adapter(worker_store, server).recover(command.command_id) is not None
        except Exception as exc:
            errors.append(exc)

    second = threading.Thread(target=recovery_worker)
    second.start()
    handle = connect(rf"\\.\pipe\{pipe_name}")
    response = scripted.handle(read_pipe_json(handle))
    write_pipe_json(handle, response)
    win32file.CloseHandle(handle)
    second.join(timeout=5)

    assert not errors
    assert not second.is_alive()
    store = ExecutionStore(tmp_path / "execution.db")
    assert store.get_command_state(command.command_id) is CommandState.ACKNOWLEDGED
    assert store.is_paused()
    assert scripted.side_effect_count == 1
    assert [row["direction"] for row in store.command_frame_history(command.command_id)] == [
        "submit",
        "probe",
        "probe_result",
        "submit_receipt",
    ]


def test_command_addon_parses_quoted_and_numeric_limit_prices(tmp_path: Path) -> None:
    csc = Path(r"C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe")
    core = Path(r"C:\Program Files\NinjaTrader 8\bin\NinjaTrader.Core.dll")
    windows_base = Path(r"C:\Windows\Microsoft.NET\Framework64\v4.0.30319\WPF\WindowsBase.dll")
    if not csc.exists() or not core.exists():
        pytest.skip("installed NinjaTrader command AddOn compile harness requires NinjaTrader")
    harness = tmp_path / "ParsingSmoke.cs"
    harness.write_text(
        r"""using System;
using System.IO;
using System.Reflection;

internal static class ParsingSmoke
{
    private static int Main()
    {
        AppDomain.CurrentDomain.AssemblyResolve += (sender, args) =>
        {
            string path = Path.Combine(
                @"C:\Program Files\NinjaTrader 8\bin",
                new AssemblyName(args.Name).Name + ".dll");
            return File.Exists(path) ? Assembly.LoadFrom(path) : null;
        };
        return Run();
    }

    private static int Run()
    {
        Type addon = typeof(NinjaTrader.NinjaScript.AddOns.DaytraderCommandAddOn);
        MethodInfo parser = addon.GetMethod("JsonDoubleField", BindingFlags.NonPublic | BindingFlags.Static);
        double quoted = (double)parser.Invoke(
            null, new object[] { "{\"limit_price\":\"26794.25\"}", "limit_price" });
        double numeric = (double)parser.Invoke(
            null, new object[] { "{\"limit_price\":26794.25}", "limit_price" });
        Console.WriteLine("quoted=" + quoted + "; numeric=" + numeric);
        return quoted == 26794.25 && numeric == 26794.25 ? 0 : 2;
    }
}
""",
        encoding="utf-8",
    )
    executable = tmp_path / "ParsingSmoke.exe"
    compilation = subprocess.run(
        [
            str(csc),
            "/nologo",
            "/target:exe",
            f"/reference:{core}",
            f"/reference:{windows_base}",
            f"/out:{executable}",
            str(harness),
            str(Path("ninjatrader/DaytraderCommandAddOn.cs").resolve()),
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert compilation.returncode == 0, compilation.stdout + compilation.stderr
    result = subprocess.run(
        [str(executable)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
