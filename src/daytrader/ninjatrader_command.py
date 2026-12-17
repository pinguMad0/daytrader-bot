from __future__ import annotations

import json
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from daytrader.execution import CommandState, Order, OrderCommand, OrderType, canonical_json, payload_hash
from daytrader.execution_store import ExecutionStore

COMMAND_PROTOCOL_VERSION = 1
COMMAND_ROLE = "command"
READ_ONLY_ROLE = "read_only"

_IDENTITY_FIELDS = ("command_id", "payload_hash", "account_alias", "instrument")
_SUBMIT_FIELDS = frozenset({"version", "operation", "run_epoch", "payload", *_IDENTITY_FIELDS})
_PROBE_FIELDS = frozenset({"version", "operation", "run_epoch", *_IDENTITY_FIELDS})
_RECEIPT_FIELDS = frozenset({"version", "kind", "status", "run_epoch", *_IDENTITY_FIELDS})
_PROBE_RESULT_FIELDS = frozenset({"version", "kind", "status", "run_epoch", "receipt", *_IDENTITY_FIELDS})


class CommandAdapterError(RuntimeError):
    """A fail-closed command error whose reason is suitable for a persistent pause."""

    pause_required = True


class CommandWireError(CommandAdapterError):
    pass


class ConflictingCommandError(CommandWireError):
    pass


class CommandRejected(CommandAdapterError):
    pass


class StaleRunEpoch(CommandRejected):
    pass


class ReadOnlyRoleError(CommandRejected):
    pass


class CommandTransportError(CommandAdapterError):
    pass


class AcknowledgementTimeout(CommandTransportError):
    pass


class TransportCrash(CommandTransportError):
    pass


class CommandOutcomeUnknown(CommandAdapterError):
    def __init__(self, command_id: str, reason: str) -> None:
        self.command_id = command_id
        super().__init__(f"pause required: command {command_id} outcome UNKNOWN: {reason}")


class CommandRecoveryError(CommandAdapterError):
    pass


class BlindResubmissionError(CommandAdapterError):
    pass


def _fail(message: str) -> None:
    raise CommandWireError(f"pause required: {message}")


def _required_string(raw: dict[str, object], field: str) -> str:
    value = raw[field]
    if type(value) is not str or not value:
        _fail(f"{field} must be a non-empty string")
    return value


def _required_epoch(raw: dict[str, object]) -> int:
    value = raw["run_epoch"]
    if type(value) is not int or value <= 0:
        _fail("run_epoch must be a positive integer")
    return value


def _exact_fields(raw: object, expected: frozenset[str]) -> dict[str, object]:
    if type(raw) is not dict or any(type(key) is not str for key in raw):
        _fail("frame must be a JSON object with string keys")
    if frozenset(raw) != expected:
        _fail(f"frame fields must be exactly {sorted(expected)}")
    return raw


def _identity(raw: dict[str, object]) -> tuple[str, str, str, str]:
    identity = tuple(_required_string(raw, field) for field in _IDENTITY_FIELDS)
    if len(identity[1]) != 64 or any(character not in "0123456789abcdef" for character in identity[1]):
        _fail("payload_hash must be lowercase SHA-256 hex")
    return identity


def _validate_version(raw: dict[str, object]) -> None:
    if raw["version"] != COMMAND_PROTOCOL_VERSION or type(raw["version"]) is not int:
        _fail(f"unsupported command protocol version; expected {COMMAND_PROTOCOL_VERSION}")


def _order_from_payload(payload: str) -> Order:
    try:
        raw = json.loads(payload)
        if type(raw) is not dict:
            _fail("order payload must be a JSON object")
        order = Order.from_dict(raw)
    except CommandWireError:
        raise
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise CommandWireError(f"pause required: invalid order payload: {exc}") from exc
    if canonical_json(order.to_dict()) != payload:
        _fail("order payload is not the immutable canonical JSON payload")
    if order.leg != "entry" or order.order_type is not OrderType.LIMIT or order.quantity != 1:
        _fail("only quantity-one Limit entry commands are supported")
    if order.limit_price is None or order.stop_price is not None or order.oco is not None:
        _fail("entry requires one price cap and no stop price or OCO group")
    return order


@dataclass(frozen=True)
class SubmitFrame:
    command_id: str
    payload_hash: str
    account_alias: str
    instrument: str
    run_epoch: int
    payload: str

    def to_dict(self) -> dict[str, object]:
        return {
            "version": COMMAND_PROTOCOL_VERSION,
            "operation": "submit",
            "command_id": self.command_id,
            "payload_hash": self.payload_hash,
            "account_alias": self.account_alias,
            "instrument": self.instrument,
            "run_epoch": self.run_epoch,
            "payload": self.payload,
        }


@dataclass(frozen=True)
class ProbeFrame:
    command_id: str
    payload_hash: str
    account_alias: str
    instrument: str
    run_epoch: int

    def to_dict(self) -> dict[str, object]:
        return {
            "version": COMMAND_PROTOCOL_VERSION,
            "operation": "probe",
            "command_id": self.command_id,
            "payload_hash": self.payload_hash,
            "account_alias": self.account_alias,
            "instrument": self.instrument,
            "run_epoch": self.run_epoch,
        }


@dataclass(frozen=True)
class CommandReceipt:
    command_id: str
    payload_hash: str
    account_alias: str
    instrument: str
    run_epoch: int

    def to_dict(self) -> dict[str, object]:
        return {
            "version": COMMAND_PROTOCOL_VERSION,
            "kind": "command_receipt",
            "status": "accepted",
            "command_id": self.command_id,
            "payload_hash": self.payload_hash,
            "account_alias": self.account_alias,
            "instrument": self.instrument,
            "run_epoch": self.run_epoch,
        }


def build_submit_frame(command: OrderCommand, *, account_alias: str, instrument: str) -> dict[str, object]:
    order = _order_from_payload(command.payload)
    if order.intent_id != command.intent_id or order.client_order_id != command.client_order_id:
        _fail("command identity does not match its order payload")
    if order.account_alias != account_alias or order.instrument != instrument:
        _fail("command account/instrument does not match its order payload")
    return SubmitFrame(
        command.command_id,
        command.payload_hash,
        account_alias,
        instrument,
        command.run_epoch,
        command.payload,
    ).to_dict()


def build_probe_frame(command: OrderCommand, *, account_alias: str, instrument: str) -> dict[str, object]:
    if not account_alias or not instrument:
        _fail("probe account and instrument are required")
    return ProbeFrame(
        command.command_id,
        command.payload_hash,
        account_alias,
        instrument,
        command.run_epoch,
    ).to_dict()


def decode_command_frame(raw: object) -> SubmitFrame | ProbeFrame:
    if type(raw) is dict and raw.get("operation") == "submit":
        fields = _exact_fields(raw, _SUBMIT_FIELDS)
        _validate_version(fields)
        command_id, expected_hash, account, instrument = _identity(fields)
        payload = _required_string(fields, "payload")
        if payload_hash(payload) != expected_hash:
            _fail("payload hash does not match payload")
        order = _order_from_payload(payload)
        if order.account_alias != account or order.instrument != instrument:
            _fail("submit account/instrument does not match its order payload")
        return SubmitFrame(command_id, expected_hash, account, instrument, _required_epoch(fields), payload)
    if type(raw) is dict and raw.get("operation") == "probe":
        fields = _exact_fields(raw, _PROBE_FIELDS)
        _validate_version(fields)
        command_id, expected_hash, account, instrument = _identity(fields)
        return ProbeFrame(command_id, expected_hash, account, instrument, _required_epoch(fields))
    _fail("operation must be exactly submit or probe")


def encode_command_frame(frame: SubmitFrame | ProbeFrame) -> str:
    return canonical_json(frame.to_dict())


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            _fail(f"duplicate JSON field {key}")
        result[key] = value
    return result


def decode_command_json(data: str) -> SubmitFrame | ProbeFrame:
    try:
        raw = json.loads(data, object_pairs_hook=_unique_json_object)
    except CommandWireError:
        raise
    except (json.JSONDecodeError, TypeError) as exc:
        raise CommandWireError(f"pause required: malformed command JSON: {exc}") from exc
    return decode_command_frame(raw)


def _receipt_from_dict(raw: object) -> CommandReceipt:
    fields = _exact_fields(raw, _RECEIPT_FIELDS)
    _validate_version(fields)
    if fields["kind"] != "command_receipt" or fields["status"] != "accepted":
        _fail("invalid command receipt kind or status")
    command_id, expected_hash, account, instrument = _identity(fields)
    return CommandReceipt(command_id, expected_hash, account, instrument, _required_epoch(fields))


def _validate_receipt(receipt: CommandReceipt, request: SubmitFrame | ProbeFrame) -> None:
    expected = (
        request.command_id,
        request.payload_hash,
        request.account_alias,
        request.instrument,
        request.run_epoch,
    )
    actual = (
        receipt.command_id,
        receipt.payload_hash,
        receipt.account_alias,
        receipt.instrument,
        receipt.run_epoch,
    )
    if actual != expected:
        _fail("adapter receipt does not exactly match the command binding")


def _decode_submit_response(raw: object, request: SubmitFrame) -> CommandReceipt:
    receipt = _receipt_from_dict(raw)
    _validate_receipt(receipt, request)
    return receipt


def _decode_probe_response(raw: object, request: ProbeFrame) -> CommandReceipt | None:
    fields = _exact_fields(raw, _PROBE_RESULT_FIELDS)
    _validate_version(fields)
    if fields["kind"] != "probe_result" or fields["status"] not in {"found", "not_found"}:
        _fail("invalid probe result kind or status")
    command_id, expected_hash, account, instrument = _identity(fields)
    binding = ProbeFrame(command_id, expected_hash, account, instrument, _required_epoch(fields))
    if binding != request:
        _fail("probe result does not exactly match the probe binding")
    if fields["status"] == "not_found":
        if fields["receipt"] is not None:
            _fail("NOT_FOUND probe result cannot contain a receipt")
        return None
    if fields["receipt"] is None:
        _fail("found probe result requires a receipt")
    receipt = _receipt_from_dict(fields["receipt"])
    _validate_receipt(receipt, request)
    return receipt


class CommandTransport(Protocol):
    def handle(self, frame: dict[str, object]) -> dict[str, object]: ...


class TransportBehavior(StrEnum):
    ACKNOWLEDGE = "acknowledge"
    TIMEOUT_BEFORE = "timeout_before"
    TIMEOUT_AFTER = "timeout_after"
    CRASH_BEFORE = "crash_before"
    CRASH_AFTER = "crash_after"
    RESPONSE = "response"


@dataclass(frozen=True)
class _Script:
    behavior: TransportBehavior
    response: dict[str, object] | None = None


class ScriptedInMemoryCommandTransport:
    """Protocol test double only; a receipt represents one scripted side effect, never a broker fill."""

    def __init__(
        self,
        account_alias: str,
        instrument: str,
        *,
        run_epoch: int = 1,
        role: str = COMMAND_ROLE,
    ) -> None:
        if not account_alias or not instrument or type(run_epoch) is not int or run_epoch <= 0:
            raise ValueError("transport account, instrument, and positive run epoch are required")
        if role not in {COMMAND_ROLE, READ_ONLY_ROLE}:
            raise ValueError("transport role must be command or read_only")
        self.account_alias = account_alias
        self.instrument = instrument
        self.current_epoch = run_epoch
        self.role = role
        self.side_effect_count = 0
        self._commands: dict[str, SubmitFrame] = {}
        self._receipts: dict[str, CommandReceipt] = {}
        self._scripts: dict[tuple[str, str], _Script] = {}

    def script(
        self,
        command_id: str,
        operation: str,
        behavior: TransportBehavior,
        *,
        response: dict[str, object] | None = None,
    ) -> None:
        if operation not in {"submit", "probe"}:
            raise ValueError("script operation must be submit or probe")
        if behavior is TransportBehavior.RESPONSE and response is None:
            raise ValueError("RESPONSE scripts require a response")
        if behavior is not TransportBehavior.RESPONSE and response is not None:
            raise ValueError("only RESPONSE scripts may supply a response")
        self._scripts[(command_id, operation)] = _Script(behavior, deepcopy(response))

    def restart(self) -> None:
        self.current_epoch += 1

    @staticmethod
    def _before(script: _Script) -> None:
        if script.behavior is TransportBehavior.TIMEOUT_BEFORE:
            raise AcknowledgementTimeout("pause required: scripted timeout before command side effect")
        if script.behavior is TransportBehavior.CRASH_BEFORE:
            raise TransportCrash("pause required: scripted crash before command side effect")

    @staticmethod
    def _after(script: _Script, response: dict[str, object]) -> dict[str, object]:
        if script.behavior is TransportBehavior.TIMEOUT_AFTER:
            raise AcknowledgementTimeout("pause required: scripted timeout after command side effect")
        if script.behavior is TransportBehavior.CRASH_AFTER:
            raise TransportCrash("pause required: scripted crash after command side effect")
        if script.behavior is TransportBehavior.RESPONSE:
            assert script.response is not None
            return deepcopy(script.response)
        return response

    def _scope(self, frame: SubmitFrame | ProbeFrame) -> None:
        if frame.account_alias != self.account_alias or frame.instrument != self.instrument:
            raise CommandRejected("pause required: command account/instrument outside transport scope")
        if frame.run_epoch != self.current_epoch:
            raise StaleRunEpoch("pause required: stale command run epoch")

    def handle(self, frame: dict[str, object]) -> dict[str, object]:
        decoded = decode_command_frame(frame)
        self._scope(decoded)
        script = self._scripts.get(
            (decoded.command_id, "submit" if isinstance(decoded, SubmitFrame) else "probe"),
            _Script(TransportBehavior.ACKNOWLEDGE),
        )
        if isinstance(decoded, SubmitFrame):
            if self.role == READ_ONLY_ROLE:
                raise ReadOnlyRoleError("pause required: read-only transport cannot submit commands")
            existing = self._commands.get(decoded.command_id)
            if existing is not None:
                if existing != decoded:
                    raise ConflictingCommandError(
                        "pause required: command ID reused with different immutable content"
                    )
                return self._receipts[decoded.command_id].to_dict()
            self._before(script)
            receipt = CommandReceipt(
                decoded.command_id,
                decoded.payload_hash,
                decoded.account_alias,
                decoded.instrument,
                decoded.run_epoch,
            )
            self._commands[decoded.command_id] = decoded
            self._receipts[decoded.command_id] = receipt
            self.side_effect_count += 1
            return self._after(script, receipt.to_dict())

        receipt = self._receipts.get(decoded.command_id)
        if receipt is not None:
            existing = self._commands[decoded.command_id]
            expected = ProbeFrame(
                existing.command_id,
                existing.payload_hash,
                existing.account_alias,
                existing.instrument,
                existing.run_epoch,
            )
            if decoded != expected:
                raise ConflictingCommandError("pause required: probe conflicts with durable command binding")
        self._before(script)
        result = {
            "version": COMMAND_PROTOCOL_VERSION,
            "kind": "probe_result",
            "status": "found" if receipt is not None else "not_found",
            "command_id": decoded.command_id,
            "payload_hash": decoded.payload_hash,
            "account_alias": decoded.account_alias,
            "instrument": decoded.instrument,
            "run_epoch": decoded.run_epoch,
            "receipt": receipt.to_dict() if receipt is not None else None,
        }
        return self._after(script, result)


class NinjaTraderCommandAdapter:
    """In-memory client lifecycle for the command wire; it does not persist or route orders."""

    def __init__(
        self,
        transport: CommandTransport,
        *,
        account_alias: str,
        instrument: str,
        run_epoch: int,
    ) -> None:
        if not account_alias or not instrument or type(run_epoch) is not int or run_epoch <= 0:
            raise ValueError("adapter account, instrument, and positive run epoch are required")
        self._transport = transport
        self.account_alias = account_alias
        self.instrument = instrument
        self.run_epoch = run_epoch
        self._commands: dict[str, OrderCommand] = {}
        self._states: dict[str, CommandState] = {}
        self._receipts: dict[str, CommandReceipt] = {}

    def state(self, command_id: str) -> CommandState:
        return self._states.get(command_id, CommandState.PENDING)

    def _remember(self, command: OrderCommand) -> None:
        previous = self._commands.get(command.command_id)
        if previous is not None and previous != command:
            raise ConflictingCommandError(
                "pause required: command ID reused with different immutable command"
            )
        self._commands[command.command_id] = command

    def submit(self, command: OrderCommand) -> CommandReceipt:
        self._remember(command)
        receipt = self._receipts.get(command.command_id)
        if receipt is not None:
            return receipt
        if self.state(command.command_id) is CommandState.UNKNOWN:
            raise BlindResubmissionError(
                f"pause required: command {command.command_id} is UNKNOWN; "
                "only an idempotent probe is allowed"
            )
        if command.run_epoch != self.run_epoch:
            raise StaleRunEpoch("pause required: command run epoch does not match adapter ownership run")
        request = decode_command_frame(
            build_submit_frame(
                command,
                account_alias=self.account_alias,
                instrument=self.instrument,
            )
        )
        assert isinstance(request, SubmitFrame)
        self._states[command.command_id] = CommandState.DISPATCHING
        try:
            response = self._transport.handle(request.to_dict())
            receipt = _decode_submit_response(response, request)
        except CommandRejected:
            self._states[command.command_id] = CommandState.PENDING
            raise
        except (CommandTransportError, CommandWireError) as exc:
            self._states[command.command_id] = CommandState.UNKNOWN
            raise CommandOutcomeUnknown(command.command_id, str(exc)) from exc
        self._receipts[command.command_id] = receipt
        self._states[command.command_id] = CommandState.ACKNOWLEDGED
        return receipt

    def restore_unknown(self, command: OrderCommand) -> None:
        self._remember(command)
        if self.state(command.command_id) not in {
            CommandState.PENDING,
            CommandState.ACKNOWLEDGED,
            CommandState.DISPATCHING,
        }:
            raise CommandRecoveryError("pause required: only an unrestored command can be marked UNKNOWN")
        self._states[command.command_id] = CommandState.UNKNOWN

    def probe(self, command: OrderCommand) -> CommandReceipt | None:
        self._remember(command)
        if self.state(command.command_id) is not CommandState.UNKNOWN:
            raise CommandRecoveryError("pause required: only an UNKNOWN command may be receipt-probed")
        if command.run_epoch != self.run_epoch:
            raise StaleRunEpoch("pause required: probe run epoch does not match adapter ownership run")
        decoded = decode_command_frame(
            build_probe_frame(
                command,
                account_alias=self.account_alias,
                instrument=self.instrument,
            )
        )
        assert isinstance(decoded, ProbeFrame)
        try:
            response = self._transport.handle(decoded.to_dict())
            receipt = _decode_probe_response(response, decoded)
        except CommandRejected:
            raise
        except (CommandTransportError, CommandWireError) as exc:
            self._states[command.command_id] = CommandState.UNKNOWN
            raise CommandRecoveryError(
                f"pause required: recovery for command {command.command_id} remains UNKNOWN: {exc}"
            ) from exc
        if receipt is not None:
            self._receipts[command.command_id] = receipt
            self._states[command.command_id] = CommandState.ACKNOWLEDGED
        return receipt


class PersistentNinjaTraderCommandAdapter:
    """Coordinate the command wire with the durable store; never connects to NinjaTrader itself."""

    def __init__(
        self,
        store: ExecutionStore,
        transport: CommandTransport,
        *,
        account_alias: str,
        instrument: str,
        run_epoch: int,
    ) -> None:
        self.store = store
        self.client = NinjaTraderCommandAdapter(
            transport,
            account_alias=account_alias,
            instrument=instrument,
            run_epoch=run_epoch,
        )

    def dispatch(
        self,
        command_id: str,
        *,
        approval_digest: str | None = None,
        received_time: datetime | None = None,
        validate: Callable[[], None] | None = None,
    ) -> CommandReceipt | None:
        command = self.store.get_command(command_id)
        submit_frame = build_submit_frame(
            command,
            account_alias=self.client.account_alias,
            instrument=self.client.instrument,
        )
        self.store.mark_dispatching(
            command_id,
            submit_frame,
            received_time,
            approval_digest,
            validate,
        )
        try:
            receipt = self.client.submit(command)
            self.store.mark_acknowledged(command_id, receipt.run_epoch, receipt.to_dict())
            return receipt
        except Exception as exc:
            if self.store.get_command_state(command_id) is CommandState.DISPATCHING:
                self.store.mark_unknown(command_id)
            self.store.pause(f"command dispatch failed; outcome unknown: {exc}")
            return None

    def recover(self, command_id: str) -> CommandReceipt | None:
        state = self.store.get_command_state(command_id)
        if state not in {CommandState.DISPATCHING, CommandState.UNKNOWN}:
            raise ValueError("only a persisted uncertain command requires recovery")
        command = self.store.get_command(command_id)
        if self.client.state(command_id) in {CommandState.PENDING, CommandState.ACKNOWLEDGED}:
            self.client.restore_unknown(command)
        probe_frame = build_probe_frame(
            command,
            account_alias=self.client.account_alias,
            instrument=self.client.instrument,
        )
        self.store.record_command_frame(command_id, "probe", probe_frame)
        try:
            receipt = self.client.probe(command)
        except Exception as exc:
            self.store.pause(f"command recovery failed; outcome remains unknown: {exc}")
            return None
        result_frame = {
            "version": COMMAND_PROTOCOL_VERSION,
            "kind": "probe_result",
            "status": "found" if receipt is not None else "not_found",
            "command_id": command.command_id,
            "payload_hash": command.payload_hash,
            "account_alias": self.client.account_alias,
            "instrument": self.client.instrument,
            "run_epoch": command.run_epoch,
            "receipt": receipt.to_dict() if receipt is not None else None,
        }
        self.store.record_command_frame(command_id, "probe_result", result_frame)
        if receipt is not None:
            self.store.resolve_command(command_id, receipt.run_epoch, receipt.to_dict())
            if self.store.pause_reason is None:
                self.store.pause("command recovered; deliberate operator rearm required")
        return receipt
