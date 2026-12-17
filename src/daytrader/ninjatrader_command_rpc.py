from __future__ import annotations

import contextlib
import threading
from typing import Any

from daytrader.ninjatrader_command import CommandTransport, TransportCrash, decode_command_frame
from daytrader.ninjatrader_rpc import (
    DEFAULT_MAX_FRAME_BYTES,
    PROTOCOL_VERSION,
    PipeJsonReader,
    SnapshotValidationError,
    _OverlappedOperation,
    _pipe_security_attributes,
    canonical_json,
    pywintypes,
    win32file,
    win32pipe,
)

COMMAND_PIPE_NAME = "daytrader-command"


class NamedPipeCommandServer(CommandTransport):
    """Current-user command transport; request handling never creates orders by itself."""

    def __init__(
        self,
        account: str,
        instrument: str,
        *,
        pipe_name: str = COMMAND_PIPE_NAME,
        run_epoch: int = 1,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> None:
        if not account or not instrument or run_epoch <= 0 or max_frame_bytes <= 0:
            raise ValueError("command transport identities, epoch, and frame limit are required")
        self.account = account
        self.instrument = instrument
        self.pipe_name = pipe_name
        self.run_epoch = run_epoch
        self.max_frame_bytes = max_frame_bytes
        self._handle: object | None = None
        self._operation: _OverlappedOperation | None = None
        self._reader: PipeJsonReader | None = None
        self._cancel_event = threading.Event()

    @property
    def pipe_path(self) -> str:
        return rf"\\.\pipe\{self.pipe_name}"

    def _open(self) -> None:
        if win32pipe is None:
            raise RuntimeError("pywin32 is required for named-pipe transport")
        self._handle = win32pipe.CreateNamedPipe(
            self.pipe_path,
            win32pipe.PIPE_ACCESS_DUPLEX | win32file.FILE_FLAG_OVERLAPPED,
            win32pipe.PIPE_TYPE_BYTE | win32pipe.PIPE_READMODE_BYTE | win32pipe.PIPE_WAIT,
            1,
            65536,
            65536,
            0,
            _pipe_security_attributes(),
        )

    def __enter__(self) -> NamedPipeCommandServer:
        self._open()
        return self

    def reconnect(self) -> None:
        """Accept a new client connection for an idempotent recovery probe."""
        self.close()
        self._cancel_event = threading.Event()
        self._reader = None
        self._open()
        self.accept()

    def _write_json(self, payload: dict[str, Any]) -> None:
        if self._handle is None:
            raise RuntimeError("command server is not open")
        data = (canonical_json(payload) + "\n").encode("utf-8")
        if len(data) > self.max_frame_bytes:
            raise SnapshotValidationError("command pipe frame exceeds configured maximum")
        operation = _OverlappedOperation(self._handle)
        self._operation = operation
        try:
            operation.write(data, self._cancel_event)
        finally:
            operation.close()
            self._operation = None

    def accept(self) -> None:
        if self._handle is None:
            raise RuntimeError("command server is not open")
        self._operation = _OverlappedOperation(self._handle)
        try:
            self._operation.connect(self._cancel_event)
        finally:
            self._operation.close()
            self._operation = None
        self._reader = PipeJsonReader(
            self._handle,
            max_frame_bytes=self.max_frame_bytes,
            cancel_event=self._cancel_event,
        )
        self._write_json(
            {
                "type": "hello",
                "version": PROTOCOL_VERSION,
                "role": "command",
                "account": self.account,
                "instrument": self.instrument,
                "run_epoch": self.run_epoch,
            }
        )
        handshake = self._reader.read()
        if (
            handshake.get("type") != "handshake"
            or handshake.get("version") != PROTOCOL_VERSION
            or handshake.get("account") != self.account
            or handshake.get("instrument") != self.instrument
            or handshake.get("run_epoch") != self.run_epoch
        ):
            raise SnapshotValidationError("invalid command handshake")

    def handle(self, frame: dict[str, object]) -> dict[str, object]:
        if self._reader is None:
            raise RuntimeError("command client has not completed handshake")
        decode_command_frame(frame)
        try:
            self._write_json(frame)
            return self._reader.read()
        except EOFError as exc:
            raise TransportCrash("pause required: named pipe disconnected") from exc

    def close(self) -> None:
        handle = self._handle
        self._handle = None
        if handle is None or win32pipe is None:
            return
        self._cancel_event.set()
        completed = True
        if self._operation is not None:
            self._operation.cancel()
            completed = self._operation.wait_closed(2) and completed
        if self._reader is not None:
            self._reader.cancel()
            completed = self._reader.wait_closed(2) and completed
        if not completed:
            return
        with contextlib.suppress(pywintypes.error):
            win32file.CloseHandle(handle)

    def __exit__(self, *_: object) -> None:
        self.close()


__all__ = ["COMMAND_PIPE_NAME", "NamedPipeCommandServer"]
