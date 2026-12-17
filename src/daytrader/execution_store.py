from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path

from daytrader.execution import (
    DECIMAL_QUANTUM,
    BracketIntent,
    CommandState,
    ExecutionEvent,
    ExecutionOperation,
    IntentState,
    NativeAtmTemplate,
    OrderCommand,
    OrderEvent,
    OrderState,
    Snapshot,
    SnapshotResult,
    canonical_json,
    payload_hash,
)
from daytrader.models import Side


class RearmCandidateStateError(ValueError):
    """The requested operator-rearm candidate is missing or no longer pending."""


class ExecutionStore:
    """Transactional intent/event store with execution-derived positions."""

    def __init__(self, path: Path | str) -> None:
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(str(path))
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA foreign_keys = ON")
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._connection.execute("PRAGMA synchronous = FULL")
        self._connection.execute("PRAGMA busy_timeout = 0")
        self._create_schema()

    def _create_schema(self) -> None:
        history_exists = self._connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'execution_gate_history'"
        ).fetchone()
        with self._connection:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS intents (
                    intent_id TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS commands (
                    command_id TEXT PRIMARY KEY,
                    intent_id TEXT NOT NULL,
                    client_order_id TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    run_epoch INTEGER NOT NULL,
                    created_time TEXT NOT NULL,
                    receipt_epoch INTEGER,
                    state TEXT NOT NULL,
                    FOREIGN KEY (intent_id) REFERENCES intents(intent_id)
                );
                CREATE TABLE IF NOT EXISTS command_frames (
                    frame_sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    command_id TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    received_time TEXT NOT NULL,
                    FOREIGN KEY (command_id) REFERENCES commands(command_id),
                    UNIQUE(command_id, direction, payload_hash)
                );
                CREATE TABLE IF NOT EXISTS adapter_receipts (
                    command_id TEXT PRIMARY KEY,
                    payload_hash TEXT NOT NULL,
                    account_alias TEXT NOT NULL,
                    instrument TEXT NOT NULL,
                    run_epoch INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    received_time TEXT NOT NULL,
                    FOREIGN KEY (command_id) REFERENCES commands(command_id)
                );
                CREATE TABLE IF NOT EXISTS command_approvals (
                    digest TEXT PRIMARY KEY,
                    command_id TEXT NOT NULL,
                    run_identity TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    issued_time TEXT NOT NULL,
                    expires_time TEXT NOT NULL,
                    state TEXT NOT NULL,
                    transition_time TEXT,
                    FOREIGN KEY (command_id) REFERENCES commands(command_id)
                );
                CREATE TABLE IF NOT EXISTS orders (
                    client_order_id TEXT PRIMARY KEY,
                    intent_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL,
                    filled_quantity INTEGER NOT NULL DEFAULT 0,
                    average_fill_price TEXT,
                    last_order_time TEXT,
                    vendor_order_id TEXT,
                    FOREIGN KEY (intent_id) REFERENCES intents(intent_id)
                );
                CREATE TABLE IF NOT EXISTS executions (
                    account_alias TEXT NOT NULL,
                    execution_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (account_alias, execution_id)
                );
                CREATE TABLE IF NOT EXISTS positions (
                    account_alias TEXT NOT NULL,
                    instrument TEXT NOT NULL,
                    signed_quantity INTEGER NOT NULL,
                    PRIMARY KEY (account_alias, instrument)
                );
                CREATE TABLE IF NOT EXISTS raw_events (
                    event_id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    stream_sequence INTEGER NOT NULL UNIQUE,
                    payload_hash TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS native_event_envelopes (
                    event_id TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    disposition TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS snapshots (
                    watermark INTEGER PRIMARY KEY,
                    payload_hash TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS account_observations (
                    account_alias TEXT NOT NULL,
                    instrument TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    sequence INTEGER NOT NULL,
                    run_epoch INTEGER NOT NULL,
                    payload_hash TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL,
                    reasons TEXT NOT NULL,
                    received_time TEXT NOT NULL,
                    PRIMARY KEY (account_alias, instrument, session_id, sequence)
                );
                CREATE TABLE IF NOT EXISTS metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pause_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    reason TEXT
                );
                CREATE TABLE IF NOT EXISTS execution_gate_history (
                    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_type TEXT NOT NULL,
                    occurred_time TEXT,
                    payload_hash TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS operator_rearm_candidates (
                    digest TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL,
                    run_identity TEXT NOT NULL,
                    requested_time TEXT NOT NULL,
                    expires_time TEXT NOT NULL,
                    transition_time TEXT
                );
                INSERT OR IGNORE INTO metadata(key, value) VALUES ('last_sequence', '0');
                INSERT OR IGNORE INTO metadata(key, value) VALUES ('last_snapshot', '-1');
                INSERT OR IGNORE INTO metadata(key, value) VALUES ('evidence_revision', '0');
                INSERT OR IGNORE INTO pause_state(id, reason) VALUES (1, NULL);
                """
            )
        if history_exists is None:
            legacy_reason = self.pause_reason
            if legacy_reason is not None:
                with self._connection:
                    self._append_gate_history(
                        "legacy_pause",
                        {
                            "reason": legacy_reason,
                            "history_complete": False,
                            "transitions_reconstructed": False,
                        },
                        None,
                    )
        self._abort_restart_candidates()

    def bind_native_stream(self, stream_id: str, account_alias: str, instrument: str) -> None:
        if not stream_id.strip() or not account_alias or not instrument:
            raise ValueError("native stream, account, and instrument identities are required")
        identity = canonical_json(
            {
                "stream_id": stream_id,
                "account_alias": account_alias,
                "instrument": instrument,
            }
        )
        with self._connection:
            row = self._connection.execute(
                "SELECT value FROM metadata WHERE key = 'native_stream'"
            ).fetchone()
            if row is not None:
                if row["value"] != identity:
                    raise ValueError("native stream identity does not match the execution ledger")
                return
            if self.last_sequence() != 0:
                raise ValueError("cannot bind a native stream over unbound event history")
            self._connection.execute(
                "INSERT INTO metadata(key, value) VALUES ('native_stream', ?)", (identity,)
            )

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> ExecutionStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @staticmethod
    def _intent_payload(intent: BracketIntent) -> str:
        return canonical_json(
            {
                "intent_id": intent.intent_id,
                "config_hash": intent.config_hash,
                "created_time": intent.created_time,
                "decision_time": intent.decision_time,
                "orders": [order.to_dict() for order in intent.orders()],
            }
        )

    def record_intent(
        self,
        intent: BracketIntent,
        *,
        atm_template: NativeAtmTemplate | None = None,
    ) -> None:
        with self._connection:
            self._connection.execute(
                "INSERT INTO intents(intent_id, payload, state) VALUES (?, ?, ?)",
                (intent.intent_id, self._intent_payload(intent), IntentState.RECORDED.value),
            )
            for order in intent.orders():
                self._connection.execute(
                    "INSERT INTO orders(client_order_id, intent_id, payload, state) VALUES (?, ?, ?, ?)",
                    (
                        order.client_order_id,
                        intent.intent_id,
                        canonical_json(order.to_dict()),
                        OrderState.NOT_SENT.value,
                    ),
                )
            if atm_template is not None:
                self._connection.execute(
                    "INSERT INTO metadata(key, value) VALUES (?, ?)",
                    (
                        f"native_atm_template:{intent.intent_id}",
                        canonical_json(atm_template.to_dict()),
                    ),
                )

    def _intent_state(self, intent_id: str) -> IntentState:
        row = self._connection.execute(
            "SELECT state FROM intents WHERE intent_id = ?", (intent_id,)
        ).fetchone()
        if row is None:
            raise ValueError("unknown intent")
        return IntentState(row["state"])

    def get_intent_state(self, intent_id: str) -> IntentState:
        return self._intent_state(intent_id)

    def approve_intent(self, intent_id: str) -> None:
        if self.is_paused():
            raise RuntimeError("cannot approve intent while execution is paused")
        with self._connection:
            if self._intent_state(intent_id) is not IntentState.RECORDED:
                raise ValueError("only a recorded intent can receive single-use risk approval")
            self._connection.execute(
                "UPDATE intents SET state = ? WHERE intent_id = ?",
                (IntentState.RISK_APPROVED.value, intent_id),
            )

    def prepare_command(self, command: OrderCommand) -> None:
        if self.is_paused():
            raise RuntimeError("cannot prepare command while execution is paused")
        with self._connection:
            if self._intent_state(command.intent_id) is not IntentState.RISK_APPROVED:
                raise ValueError("command requires fresh single-use risk approval")
            order = self._connection.execute(
                "SELECT intent_id FROM orders WHERE client_order_id = ?", (command.client_order_id,)
            ).fetchone()
            if order is None or order["intent_id"] != command.intent_id:
                raise ValueError("command order does not belong to its intent")
            if canonical_json(self._order_payload(command.client_order_id)) != command.payload:
                raise ValueError("command payload does not match the approved order")
            self._connection.execute(
                "INSERT INTO commands(command_id, intent_id, client_order_id, payload_hash, payload, "
                "run_epoch, created_time, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    command.command_id,
                    command.intent_id,
                    command.client_order_id,
                    command.payload_hash,
                    command.payload,
                    command.run_epoch,
                    command.created_time.isoformat(),
                    CommandState.PENDING.value,
                ),
            )
            self._connection.execute(
                "UPDATE intents SET state = ? WHERE intent_id = ?",
                (IntentState.DISPATCH_PENDING.value, command.intent_id),
            )

    def _insert_command_frame(
        self,
        command_id: str,
        direction: str,
        frame: dict[str, object],
        received_time: datetime | None,
    ) -> None:
        if direction not in {"submit", "submit_receipt", "probe", "probe_result"}:
            raise ValueError("unsupported command frame direction")
        canonical = canonical_json(frame)
        self._connection.execute(
            "INSERT OR IGNORE INTO command_frames("
            "command_id, direction, payload_hash, payload, received_time"
            ") VALUES (?, ?, ?, ?, ?)",
            (command_id, direction, payload_hash(canonical), canonical, self._gate_time(received_time)),
        )
        self._touch_evidence()

    def record_command_frame(
        self,
        command_id: str,
        direction: str,
        frame: dict[str, object],
        received_time: datetime | None = None,
    ) -> None:
        with self._connection:
            if (
                self._connection.execute(
                    "SELECT 1 FROM commands WHERE command_id = ?", (command_id,)
                ).fetchone()
                is None
            ):
                raise ValueError("command frame requires a persisted command")
            self._insert_command_frame(command_id, direction, frame, received_time)

    def command_frame_history(self, command_id: str) -> list[dict[str, object]]:
        rows = self._connection.execute(
            "SELECT frame_sequence, command_id, direction, payload_hash, payload, received_time "
            "FROM command_frames WHERE command_id = ? ORDER BY frame_sequence",
            (command_id,),
        ).fetchall()
        return [dict(row) for row in rows]

    def _record_adapter_receipt(
        self,
        command_id: str,
        frame: dict[str, object],
        received_time: datetime | None,
    ) -> None:
        command = self._connection.execute(
            "SELECT payload_hash, run_epoch FROM commands WHERE command_id = ?", (command_id,)
        ).fetchone()
        order = self._connection.execute(
            "SELECT payload FROM orders WHERE client_order_id = "
            "(SELECT client_order_id FROM commands WHERE command_id = ?)",
            (command_id,),
        ).fetchone()
        if command is None or order is None:
            raise ValueError("adapter receipt requires persisted command and order")
        order_payload = json.loads(order["payload"])
        if (
            frame.get("command_id") != command_id
            or frame.get("payload_hash") != command["payload_hash"]
            or frame.get("run_epoch") != int(command["run_epoch"])
            or frame.get("account_alias") != order_payload["account_alias"]
            or frame.get("instrument") != order_payload["instrument"]
        ):
            raise ValueError("adapter receipt does not match persisted command/order identity")
        canonical = canonical_json(frame)
        self._connection.execute(
            "INSERT INTO adapter_receipts("
            "command_id, payload_hash, account_alias, instrument, run_epoch, payload, received_time"
            ") VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                command_id,
                command["payload_hash"],
                order_payload["account_alias"],
                order_payload["instrument"],
                command["run_epoch"],
                canonical,
                self._gate_time(received_time),
            ),
        )

    def adapter_receipt(self, command_id: str) -> dict[str, object] | None:
        row = self._connection.execute(
            "SELECT command_id, payload_hash, account_alias, instrument, run_epoch, payload, received_time "
            "FROM adapter_receipts WHERE command_id = ?",
            (command_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def issue_command_approval(
        self,
        command_id: str,
        run_identity: str,
        config_hash: str,
        issued_time: datetime,
        expires_time: datetime,
    ) -> str:
        issued = self._gate_time(issued_time)
        expires = self._gate_time(expires_time)
        if datetime.fromisoformat(expires) <= datetime.fromisoformat(issued):
            raise ValueError("command approval expiry must follow its issue time")
        command = self._connection.execute(
            "SELECT payload, payload_hash FROM commands WHERE command_id = ?", (command_id,)
        ).fetchone()
        if command is None:
            raise ValueError("command approval requires a persisted command")
        payload = canonical_json(
            {
                "command_id": command_id,
                "payload_hash": command["payload_hash"],
                "run_identity": run_identity,
                "config_hash": config_hash,
                "issued_time": issued,
                "expires_time": expires,
            }
        )
        digest = payload_hash(payload)
        with self._connection:
            self._connection.execute(
                "INSERT INTO command_approvals("
                "digest, command_id, run_identity, config_hash, issued_time, expires_time, state"
                ") VALUES (?, ?, ?, ?, ?, ?, 'pending')",
                (digest, command_id, run_identity, config_hash, issued, expires),
            )
            self._append_gate_history(
                "command_approval_issue",
                {"digest": digest, "command_id": command_id, "run_identity": run_identity},
                issued_time,
            )
        return digest

    def abort_command_approvals(self, reason: str, occurred_time: datetime | None = None) -> None:
        if not reason.strip():
            raise ValueError("command approval abort reason is required")
        rows = self._connection.execute(
            "SELECT digest, command_id, run_identity FROM command_approvals WHERE state = 'pending'"
        ).fetchall()
        with self._connection:
            for row in rows:
                transition = self._gate_time(occurred_time)
                self._connection.execute(
                    "UPDATE command_approvals SET state = 'aborted', transition_time = ? "
                    "WHERE digest = ? AND state = 'pending'",
                    (transition, row["digest"]),
                )
                self._append_gate_history(
                    "command_approval_abort",
                    {
                        "digest": row["digest"],
                        "command_id": row["command_id"],
                        "run_identity": row["run_identity"],
                        "reason": reason,
                    },
                    occurred_time,
                )

    def command_approvals(self, command_id: str | None = None) -> list[dict[str, object]]:
        if command_id is None:
            rows = self._connection.execute(
                "SELECT digest, command_id, run_identity, config_hash, issued_time, expires_time, "
                "state, transition_time "
                "FROM command_approvals ORDER BY issued_time, digest"
            ).fetchall()
        else:
            rows = self._connection.execute(
                "SELECT digest, command_id, run_identity, config_hash, issued_time, expires_time, "
                "state, transition_time "
                "FROM command_approvals WHERE command_id = ? ORDER BY issued_time, digest",
                (command_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def mark_dispatching(
        self,
        command_id: str,
        submit_frame: dict[str, object] | None = None,
        received_time: datetime | None = None,
        approval_digest: str | None = None,
        validate: Callable[[], None] | None = None,
    ) -> None:
        if self.is_paused():
            raise RuntimeError("cannot dispatch while execution is paused")
        with self._connection:
            row = self._connection.execute(
                "SELECT intent_id, client_order_id, state FROM commands WHERE command_id = ?", (command_id,)
            ).fetchone()
            if row is None or CommandState(row["state"]) is not CommandState.PENDING:
                raise ValueError("only a pending command can enter dispatching")
            if approval_digest is not None:
                approval = self._connection.execute(
                    "SELECT command_id, expires_time, state FROM command_approvals WHERE digest = ?",
                    (approval_digest,),
                ).fetchone()
                if (
                    approval is None
                    or approval["state"] != "pending"
                    or approval["command_id"] != command_id
                    or datetime.fromisoformat(approval["expires_time"])
                    < datetime.fromisoformat(self._gate_time(received_time))
                ):
                    raise ValueError("command approval is missing, consumed, or expired")
                if validate is not None:
                    validate()
                transition = self._gate_time(received_time)
                changed = self._connection.execute(
                    "UPDATE command_approvals SET state = 'consumed', transition_time = ? "
                    "WHERE digest = ? AND state = 'pending'",
                    (transition, approval_digest),
                ).rowcount
                if changed != 1:
                    raise ValueError("command approval was already consumed")
                self._append_gate_history(
                    "command_approval_consume",
                    {"digest": approval_digest, "command_id": command_id},
                    received_time,
                )
            elif validate is not None:
                validate()
            self._connection.execute(
                "UPDATE commands SET state = ? WHERE command_id = ?",
                (CommandState.DISPATCHING.value, command_id),
            )
            self._connection.execute(
                "UPDATE intents SET state = ? WHERE intent_id = ?",
                (IntentState.DISPATCHING.value, row["intent_id"]),
            )
            self._connection.execute(
                "UPDATE orders SET state = ? WHERE client_order_id = ?",
                (OrderState.DISPATCHING.value, row["client_order_id"]),
            )
            if submit_frame is not None:
                self._insert_command_frame(command_id, "submit", submit_frame, received_time)

    def get_command(self, command_id: str) -> OrderCommand:
        row = self._connection.execute(
            "SELECT command_id, intent_id, client_order_id, payload, payload_hash, run_epoch, created_time "
            "FROM commands WHERE command_id = ?",
            (command_id,),
        ).fetchone()
        if row is None:
            raise ValueError("unknown command")
        return OrderCommand(
            command_id=row["command_id"],
            intent_id=row["intent_id"],
            client_order_id=row["client_order_id"],
            run_epoch=int(row["run_epoch"]),
            created_time=datetime.fromisoformat(row["created_time"]),
            payload=row["payload"],
            payload_hash=row["payload_hash"],
        )

    def _set_command_state(self, command_id: str, expected: CommandState, state: CommandState) -> None:
        with self._connection:
            row = self._connection.execute(
                "SELECT state FROM commands WHERE command_id = ?", (command_id,)
            ).fetchone()
            if row is None or CommandState(row["state"]) is not expected:
                raise ValueError("invalid command state transition")
            self._connection.execute(
                "UPDATE commands SET state = ? WHERE command_id = ?", (state.value, command_id)
            )

    def mark_acknowledged(
        self,
        command_id: str,
        receipt_epoch: int,
        receipt_frame: dict[str, object] | None = None,
        received_time: datetime | None = None,
    ) -> None:
        with self._connection:
            row = self._connection.execute(
                "SELECT run_epoch, state FROM commands WHERE command_id = ?", (command_id,)
            ).fetchone()
            if row is None or CommandState(row["state"]) is not CommandState.DISPATCHING:
                raise ValueError("invalid command state transition")
            if int(row["run_epoch"]) != receipt_epoch:
                raise ValueError("receipt run epoch does not match the persisted command")
            self._connection.execute(
                "UPDATE commands SET state = ?, receipt_epoch = ? WHERE command_id = ?",
                (CommandState.ACKNOWLEDGED.value, receipt_epoch, command_id),
            )
            if receipt_frame is not None:
                self._record_adapter_receipt(command_id, receipt_frame, received_time)
                self._insert_command_frame(command_id, "submit_receipt", receipt_frame, received_time)

    def mark_unknown(self, command_id: str) -> None:
        self._set_command_state(command_id, CommandState.DISPATCHING, CommandState.UNKNOWN)

    def resolve_command(
        self,
        command_id: str,
        receipt_epoch: int,
        receipt_frame: dict[str, object] | None = None,
        received_time: datetime | None = None,
    ) -> None:
        with self._connection:
            row = self._connection.execute(
                "SELECT run_epoch, state FROM commands WHERE command_id = ?", (command_id,)
            ).fetchone()
            if row is None or CommandState(row["state"]) not in {
                CommandState.DISPATCHING,
                CommandState.UNKNOWN,
            }:
                raise ValueError("only an uncertain command can be resolved")
            if int(row["run_epoch"]) != receipt_epoch:
                raise ValueError("receipt run epoch does not match the persisted command")
            self._connection.execute(
                "UPDATE commands SET state = ?, receipt_epoch = ? WHERE command_id = ?",
                (CommandState.ACKNOWLEDGED.value, receipt_epoch, command_id),
            )
            if receipt_frame is not None:
                self._record_adapter_receipt(command_id, receipt_frame, received_time)
                self._insert_command_frame(command_id, "submit_receipt", receipt_frame, received_time)

    def get_command_state(self, command_id: str) -> CommandState:
        row = self._connection.execute(
            "SELECT state FROM commands WHERE command_id = ?", (command_id,)
        ).fetchone()
        if row is None:
            raise ValueError("unknown command")
        return CommandState(row["state"])

    @staticmethod
    def _gate_time(value: datetime | None) -> str:
        timestamp = value if value is not None else datetime.now(UTC)
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("execution-gate history time must be timezone-aware")
        return timestamp.astimezone(UTC).isoformat()

    def _append_gate_history(
        self,
        event_type: str,
        payload: dict[str, object],
        occurred_time: datetime | None,
    ) -> None:
        canonical = canonical_json(payload)
        self._connection.execute(
            "INSERT INTO execution_gate_history(event_type, occurred_time, payload_hash, payload) "
            "VALUES (?, ?, ?, ?)",
            (
                event_type,
                self._gate_time(occurred_time)
                if occurred_time is not None or event_type != "legacy_pause"
                else None,
                payload_hash(canonical),
                canonical,
            ),
        )

    def _touch_evidence(self) -> None:
        self._connection.execute(
            "UPDATE metadata SET value = CAST(value AS INTEGER) + 1 WHERE key = 'evidence_revision'"
        )

    def evidence_revision(self) -> int:
        row = self._connection.execute(
            "SELECT value FROM metadata WHERE key = 'evidence_revision'"
        ).fetchone()
        return int(row["value"])

    def _set_pause(
        self,
        reason: str | None,
        *,
        occurred_time: datetime | None = None,
        source: str = "execution_store",
        candidate_digest: str | None = None,
    ) -> None:
        previous = self.pause_reason
        if reason is None and previous is None:
            return
        self._connection.execute("UPDATE pause_state SET reason = ? WHERE id = 1", (reason,))
        self._touch_evidence()
        payload: dict[str, object] = {
            "previous_reason": previous,
            "reason": reason,
            "source": source,
        }
        if candidate_digest is not None:
            payload["candidate_digest"] = candidate_digest
        self._append_gate_history("pause" if reason is not None else "clear", payload, occurred_time)

    def pause(self, reason: str) -> None:
        if not reason.strip():
            raise ValueError("pause reason is required")
        if self._connection.in_transaction:
            self._set_pause(reason)
            return
        with self._connection:
            self._set_pause(reason)

    @property
    def pause_reason(self) -> str | None:
        row = self._connection.execute("SELECT reason FROM pause_state WHERE id = 1").fetchone()
        return row["reason"]

    def is_paused(self) -> bool:
        return self.pause_reason is not None

    def clear_pause(self) -> None:
        if self._connection.in_transaction:
            self._set_pause(None)
            return
        with self._connection:
            self._set_pause(None)

    def execution_gate_history(self) -> list[dict[str, object]]:
        rows = self._connection.execute(
            "SELECT history_id, event_type, occurred_time, payload_hash, payload "
            "FROM execution_gate_history ORDER BY history_id"
        ).fetchall()
        return [dict(row) for row in rows]

    def prepare_rearm_candidate(
        self,
        candidate: dict[str, object],
        *,
        validate: Callable[[], None],
    ) -> str:
        canonical = canonical_json(candidate)
        digest = payload_hash(canonical)
        try:
            with self._connection:
                validate()
                pending = self._connection.execute(
                    "SELECT COUNT(*) AS count FROM operator_rearm_candidates WHERE state = 'pending'"
                ).fetchone()["count"]
                if pending:
                    raise RearmCandidateStateError("another operator-rearm candidate is already pending")
                self._connection.execute(
                    "INSERT INTO operator_rearm_candidates("
                    "digest, payload, state, run_identity, requested_time, expires_time"
                    ") VALUES (?, ?, 'pending', ?, ?, ?)",
                    (
                        digest,
                        canonical,
                        candidate["run_identity"],
                        candidate["requested_time"],
                        candidate["expires_time"],
                    ),
                )
                self._append_gate_history(
                    "rearm_prepare",
                    {"candidate_digest": digest, "candidate": candidate},
                    None,
                )
            return digest
        except Exception as exc:
            with self._connection:
                self._append_gate_history(
                    "rearm_reject",
                    {
                        "candidate_digest": digest,
                        "candidate": candidate,
                        "reason": str(exc),
                    },
                    None,
                )
            raise

    def apply_rearm_candidate(
        self,
        digest: str,
        *,
        approval_time: datetime,
        run_identity: str,
        validate: Callable[[dict[str, object]], None],
    ) -> None:
        if approval_time.tzinfo is None or approval_time.utcoffset() is None:
            raise ValueError("rearm approval time must be timezone-aware")
        try:
            with self._connection:
                row = self._connection.execute(
                    "SELECT payload, run_identity, state FROM operator_rearm_candidates WHERE digest = ?",
                    (digest,),
                ).fetchone()
                if row is None or row["state"] != "pending":
                    raise RearmCandidateStateError("rearm candidate is missing or no longer pending")
                if row["run_identity"] != run_identity:
                    raise RearmCandidateStateError("rearm candidate belongs to a different ownership run")
                candidate = json.loads(row["payload"])
                validate(candidate)
                changed = self._connection.execute(
                    "UPDATE operator_rearm_candidates SET state = 'applied', transition_time = ? "
                    "WHERE digest = ? AND state = 'pending'",
                    (approval_time.astimezone(UTC).isoformat(), digest),
                ).rowcount
                if changed != 1:
                    raise RearmCandidateStateError("rearm candidate was already consumed")
                self._append_gate_history(
                    "rearm_apply",
                    {
                        "candidate_digest": digest,
                        "candidate": candidate,
                        "operator_approval_time": self._gate_time(approval_time),
                    },
                    approval_time,
                )
                self._set_pause(
                    None,
                    occurred_time=approval_time,
                    source="deliberate_operator_rearm",
                    candidate_digest=digest,
                )
        except Exception as exc:
            with self._connection:
                current = self._connection.execute(
                    "SELECT payload, state FROM operator_rearm_candidates WHERE digest = ?",
                    (digest,),
                ).fetchone()
                if current is not None and current["state"] == "pending":
                    self._connection.execute(
                        "UPDATE operator_rearm_candidates SET state = 'aborted', transition_time = ? "
                        "WHERE digest = ? AND state = 'pending'",
                        (datetime.now(UTC).isoformat(), digest),
                    )
                self._append_gate_history(
                    "rearm_abort",
                    {
                        "candidate_digest": digest,
                        "candidate": json.loads(current["payload"]) if current is not None else None,
                        "run_identity": run_identity,
                        "reason": str(exc),
                    },
                    None,
                )
            raise

    def operator_rearm_candidates(self) -> list[dict[str, object]]:
        rows = self._connection.execute(
            "SELECT digest, payload, state, run_identity, requested_time, expires_time, transition_time "
            "FROM operator_rearm_candidates ORDER BY requested_time, digest"
        ).fetchall()
        return [dict(row) for row in rows]

    def abort_operator_rearm_candidates(
        self,
        reason: str,
        occurred_time: datetime | None = None,
    ) -> None:
        if not reason.strip():
            raise ValueError("rearm abort reason is required")
        rows = self._connection.execute(
            "SELECT digest, payload, run_identity FROM operator_rearm_candidates WHERE state = 'pending'"
        ).fetchall()
        if not rows:
            return
        with self._connection:
            for row in rows:
                aborted_time = self._gate_time(occurred_time)
                self._connection.execute(
                    "UPDATE operator_rearm_candidates SET state = 'aborted', transition_time = ? "
                    "WHERE digest = ? AND state = 'pending'",
                    (aborted_time, row["digest"]),
                )
                self._append_gate_history(
                    "rearm_abort",
                    {
                        "candidate_digest": row["digest"],
                        "candidate": json.loads(row["payload"]),
                        "run_identity": row["run_identity"],
                        "reason": reason,
                    },
                    occurred_time,
                )

    def _abort_restart_candidates(self) -> None:
        self.abort_operator_rearm_candidates("store restart")
        self.abort_command_approvals("store restart")

    def last_sequence(self) -> int:
        row = self._connection.execute("SELECT value FROM metadata WHERE key = 'last_sequence'").fetchone()
        return int(row["value"])

    def _begin_event(self, event_type: str, event_id: str, sequence: int, payload: str) -> bool:
        digest = payload_hash(payload)
        existing = self._connection.execute(
            "SELECT payload_hash FROM raw_events WHERE event_id = ?", (event_id,)
        ).fetchone()
        if existing is not None:
            if existing["payload_hash"] != digest:
                raise ValueError("event ID was reused with different content")
            return False
        expected = self.last_sequence() + 1
        if sequence != expected:
            raise ValueError(f"event stream gap or reorder: expected {expected}, received {sequence}")
        self._connection.execute(
            "INSERT INTO raw_events(event_id, event_type, stream_sequence, payload_hash, payload) "
            "VALUES (?, ?, ?, ?, ?)",
            (event_id, event_type, sequence, digest, payload),
        )
        self._connection.execute(
            "UPDATE metadata SET value = ? WHERE key = 'last_sequence'", (str(sequence),)
        )
        self._touch_evidence()
        return True

    def find_order(self, client_order_id: str) -> dict[str, object] | None:
        row = self._connection.execute(
            "SELECT payload FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        return json.loads(row["payload"]) if row is not None else None

    def bracket_orders(self, intent_id: str) -> list[dict[str, object]]:
        rows = self._connection.execute(
            "SELECT payload FROM orders WHERE intent_id = ?",
            (intent_id,),
        ).fetchall()
        return [json.loads(row["payload"]) for row in rows]

    def native_order_binding(self, client_order_id: str) -> dict[str, object] | None:
        rows = self._connection.execute(
            "SELECT event_type, stream_sequence, payload FROM raw_events "
            "WHERE event_type IN ('order', 'blocked_order') ORDER BY stream_sequence DESC"
        ).fetchall()
        for row in rows:
            payload = json.loads(row["payload"])
            if row["event_type"] == "order":
                if payload["client_order_id"] == client_order_id:
                    return {
                        "sequence": int(row["stream_sequence"]),
                        "terms_valid": True,
                        "vendor_order_id": payload["vendor_order_id"],
                        "reason": None,
                    }
                continue
            frame = json.loads(payload["payload"])
            if frame.get("order", {}).get("name") == client_order_id:
                return {
                    "sequence": int(row["stream_sequence"]),
                    "terms_valid": False,
                    "vendor_order_id": frame["order"].get("order_id") or None,
                    "reason": payload["block_reason"],
                }
        return None

    def _record_native_envelope(self, event_id: str, payload: str, disposition: str) -> None:
        self._connection.execute(
            "INSERT INTO native_event_envelopes(event_id, payload, disposition) VALUES (?, ?, ?)",
            (event_id, payload, disposition),
        )

    def native_replay_disposition(
        self,
        *,
        kind: str,
        event_id: str,
        sequence: int,
        payload: str,
        event: OrderEvent | ExecutionEvent | None,
    ) -> str | None:
        if kind not in {"order", "execution"}:
            raise ValueError("native replay kind must be order or execution")
        row = self._connection.execute(
            "SELECT event_type, stream_sequence, payload FROM raw_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if row is None:
            return None
        if int(row["stream_sequence"]) != sequence:
            raise ValueError("event ID was reused with a different sequence")
        native = self._connection.execute(
            "SELECT payload, disposition FROM native_event_envelopes WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if native is not None:
            if native["payload"] != payload:
                raise ValueError("event ID was reused with different content")
            return str(native["disposition"])
        if row["event_type"] == kind:
            if event is None:
                raise ValueError("projected event ID was reused as blocked evidence")
            expected = (
                self._order_event_payload(event)
                if isinstance(event, OrderEvent)
                else self._execution_payload(event)
            )
            if row["payload"] != expected:
                raise ValueError("event ID was reused with different content")
            return None
        if row["event_type"] == f"blocked_{kind}":
            blocked = json.loads(row["payload"])
            reason = blocked["block_reason"]
            expected = canonical_json(
                {
                    "event_id": event_id,
                    "sequence": sequence,
                    "kind": kind,
                    "payload": payload,
                    "block_reason": reason,
                }
            )
            if row["payload"] != expected:
                raise ValueError("event ID was reused with different content")
            return f"blocked:{reason}"
        raise ValueError("event ID was reused with different content")

    def native_atm_template(self, intent_id: str) -> NativeAtmTemplate | None:
        row = self._connection.execute(
            "SELECT value FROM metadata WHERE key = ?",
            (f"native_atm_template:{intent_id}",),
        ).fetchone()
        return NativeAtmTemplate.from_dict(json.loads(row["value"])) if row is not None else None

    def native_atm_oco(self, intent_id: str) -> str | None:
        row = self._connection.execute(
            "SELECT value FROM metadata WHERE key = ?",
            (f"native_atm_oco:{intent_id}",),
        ).fetchone()
        return str(row["value"]) if row is not None else None

    def native_execution_vendor_order_ids(self, client_order_id: str) -> set[str]:
        rows = self._connection.execute("SELECT payload FROM executions").fetchall()
        identities = set()
        for row in rows:
            payload = json.loads(row["payload"])
            if payload["client_order_id"] != client_order_id:
                continue
            vendor_order_id = payload.get("vendor_order_id")
            if isinstance(vendor_order_id, str) and vendor_order_id:
                identities.add(vendor_order_id)
        return identities

    def _order_payload(self, client_order_id: str) -> dict[str, object]:
        order = self.find_order(client_order_id)
        if order is None:
            raise ValueError("unknown client order ID")
        return order

    def record_blocked_native_event(
        self,
        *,
        kind: str,
        event_id: str,
        sequence: int,
        payload: str,
        reason: str,
    ) -> bool:
        if kind not in {"order", "execution"} or not event_id or not payload or not reason.strip():
            raise ValueError("blocked native event kind, identity, payload, and reason are required")
        canonical = canonical_json(
            {
                "event_id": event_id,
                "sequence": sequence,
                "kind": kind,
                "payload": payload,
                "block_reason": reason,
            }
        )
        try:
            with self._connection:
                if not self._begin_event(f"blocked_{kind}", event_id, sequence, canonical):
                    return False
                self._record_native_envelope(event_id, payload, f"blocked:{reason}")
                self._set_pause(f"native event blocked: {reason}")
                return True
        except Exception as exc:
            self.pause(f"blocked native event rejected: {exc}")
            raise

    @staticmethod
    def _order_event_payload(event: OrderEvent) -> str:
        return canonical_json(
            {
                "event_id": event.event_id,
                "sequence": event.sequence,
                "client_order_id": event.client_order_id,
                "state": event.state.value,
                "order_time": event.order_time,
                "received_time": event.received_time,
                "vendor_order_id": event.vendor_order_id,
            }
        )

    @staticmethod
    def _execution_payload(event: ExecutionEvent) -> str:
        return canonical_json(
            {
                "event_id": event.event_id,
                "sequence": event.sequence,
                "execution_id": event.execution_id,
                "account_alias": event.account_alias,
                "client_order_id": event.client_order_id,
                "side": event.side.value,
                "quantity": event.quantity,
                "price": event.price,
                "commission": event.commission,
                "event_time": event.event_time,
                "received_time": event.received_time,
                "operation": event.operation.value,
                "vendor_order_id": event.vendor_order_id,
            }
        )

    @staticmethod
    def _execution_identity_payload(event: ExecutionEvent) -> str:
        return canonical_json(
            {
                "execution_id": event.execution_id,
                "account_alias": event.account_alias,
                "client_order_id": event.client_order_id,
                "side": event.side.value,
                "quantity": event.quantity,
                "price": event.price,
                "commission": event.commission,
                "event_time": event.event_time,
                "operation": event.operation.value,
                "vendor_order_id": event.vendor_order_id,
            }
        )

    @staticmethod
    def _utc_text(timestamp: datetime) -> str:
        return timestamp.astimezone(UTC).isoformat()

    @staticmethod
    def _order_update_allowed(
        current_state: OrderState,
        current_time: str | None,
        new_state: OrderState,
        new_time: datetime,
    ) -> bool:
        if current_time is None:
            return True
        current_instant = datetime.fromisoformat(current_time).astimezone(UTC)
        new_instant = new_time.astimezone(UTC)
        if new_instant < current_instant:
            return False
        if new_instant == current_instant:
            terminal = {OrderState.FILLED, OrderState.CANCELLED, OrderState.REJECTED}
            if current_state in terminal and new_state not in terminal:
                return False
        if current_state is OrderState.FILLED and new_state is OrderState.REJECTED:
            return False
        if current_state in {OrderState.FILLED, OrderState.CANCELLED, OrderState.REJECTED}:
            return new_state in {OrderState.FILLED, OrderState.CANCELLED, OrderState.REJECTED}
        return True

    def _update_order_state(
        self,
        client_order_id: str,
        state: OrderState,
        order_time: datetime,
        vendor_order_id: str | None,
    ) -> None:
        row = self._connection.execute(
            "SELECT state, last_order_time FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if row is None:
            raise ValueError("order event references an unknown client order")
        if not self._order_update_allowed(
            OrderState(row["state"]), row["last_order_time"], state, order_time
        ):
            return
        self._connection.execute(
            "UPDATE orders SET state = ?, last_order_time = ?, "
            "vendor_order_id = COALESCE(?, vendor_order_id) WHERE client_order_id = ?",
            (state.value, self._utc_text(order_time), vendor_order_id, client_order_id),
        )

    def _align_native_atm_exits(
        self,
        entry: dict[str, object],
        average_fill_price: Decimal,
    ) -> None:
        template = self.native_atm_template(str(entry["intent_id"]))
        if template is None or entry["leg"] != "entry":
            return
        direction = Side(str(entry["side"])).direction
        prices = {
            "stop": average_fill_price - template.stop_distance * direction,
            "target": average_fill_price + template.target_distance * direction,
        }
        if any(price <= 0 for price in prices.values()):
            self._set_pause("ATM fill price produces invalid bracket exit prices")
            return
        for leg, price in prices.items():
            row = self._connection.execute(
                "SELECT payload FROM orders WHERE intent_id = ? AND client_order_id != ?",
                (entry["intent_id"], entry["client_order_id"]),
            )
            for order_row in row:
                order = json.loads(order_row["payload"])
                if order["leg"] != leg:
                    continue
                field = "stop_price" if leg == "stop" else "limit_price"
                order[field] = format(price.normalize(), "f")
                self._connection.execute(
                    "UPDATE orders SET payload = ? WHERE client_order_id = ?",
                    (canonical_json(order), order["client_order_id"]),
                )
        intent_row = self._connection.execute(
            "SELECT payload FROM intents WHERE intent_id = ?",
            (entry["intent_id"],),
        ).fetchone()
        intent_payload = json.loads(intent_row["payload"])
        for order in intent_payload["orders"]:
            if order["leg"] in prices:
                field = "stop_price" if order["leg"] == "stop" else "limit_price"
                order[field] = format(prices[order["leg"]].normalize(), "f")
        self._connection.execute(
            "UPDATE intents SET payload = ? WHERE intent_id = ?",
            (canonical_json(intent_payload), entry["intent_id"]),
        )

    def _bind_native_atm_oco(self, order: dict[str, object], oco: str | None) -> None:
        if oco is None:
            return
        if (
            order["leg"] not in {"stop", "target"}
            or self.native_atm_template(str(order["intent_id"])) is None
            or not oco.strip()
        ):
            raise ValueError("invalid native ATM child binding")
        existing = self.native_atm_oco(str(order["intent_id"]))
        if existing is not None:
            if existing != oco:
                raise ValueError("native ATM OCO identity changed")
            return
        entry_row = self._connection.execute(
            "SELECT client_order_id, payload, filled_quantity FROM orders WHERE intent_id = ?",
            (order["intent_id"],),
        ).fetchall()
        for candidate in entry_row:
            payload = json.loads(candidate["payload"])
            if payload["leg"] != "entry":
                continue
            binding = self.native_order_binding(candidate["client_order_id"])
            if int(candidate["filled_quantity"]) <= 0 or binding is None or not binding["terms_valid"]:
                raise ValueError("native ATM entry is not filled and terms-valid")
            self._connection.execute(
                "INSERT INTO metadata(key, value) VALUES (?, ?)",
                (f"native_atm_oco:{order['intent_id']}", oco),
            )
            return
        raise ValueError("native ATM entry is missing")

    def apply_order_event(
        self,
        event: OrderEvent,
        *,
        atm_oco: str | None = None,
        native_payload: str | None = None,
    ) -> bool:
        payload = self._order_event_payload(event)
        try:
            with self._connection:
                if not self._begin_event("order", event.event_id, event.sequence, payload):
                    return False
                if native_payload is not None:
                    self._record_native_envelope(event.event_id, native_payload, "projected")
                self._bind_native_atm_oco(self._order_payload(event.client_order_id), atm_oco)
                current = self.get_order_projection(event.client_order_id)
                if current["state"] is OrderState.FILLED and event.state is OrderState.REJECTED:
                    self.pause("terminal conflict: executed order later became rejected")
                    return False
                if event.state in {OrderState.PARTIALLY_FILLED, OrderState.FILLED}:
                    filled = current["filled_quantity"]
                    if filled == 0:
                        self.pause("fill status arrived without execution evidence")
                        return False
                    ordered = self._order_payload(event.client_order_id)
                    if event.state is OrderState.FILLED and filled < int(ordered["quantity"]):
                        self.pause("fill event state is inconsistent with its execution quantity")
                        return False
                    if event.state is OrderState.PARTIALLY_FILLED and filled >= int(ordered["quantity"]):
                        self.pause("partial event state is inconsistent with its execution quantity")
                        return False
                self._update_order_state(
                    event.client_order_id, event.state, event.order_time, event.vendor_order_id
                )
                return True
        except Exception as exc:
            self.pause(f"order event rejected: {exc}")
            raise

    def apply_execution(self, event: ExecutionEvent, *, native_payload: str | None = None) -> bool:
        payload = self._execution_payload(event)
        identity_payload = self._execution_identity_payload(event)
        try:
            with self._connection:
                if not self._begin_event("execution", event.event_id, event.sequence, payload):
                    return False
                if native_payload is not None:
                    self._record_native_envelope(event.event_id, native_payload, "projected")
                order = self._order_payload(event.client_order_id)
                if order["account_alias"] != event.account_alias:
                    self.pause("execution account does not match its order")
                    return False
                if order["side"] != event.side.value:
                    self.pause("execution side does not match its approved order")
                    return False
                if event.operation is not ExecutionOperation.NEW:
                    self.pause("unsupported execution amendment/removal")
                    return False
                existing = self._connection.execute(
                    "SELECT payload FROM executions WHERE account_alias = ? AND execution_id = ?",
                    (event.account_alias, event.execution_id),
                ).fetchone()
                if existing is not None:
                    if existing["payload"] != identity_payload:
                        self.pause("execution ID reused with different content")
                        return False
                    return True
                self._connection.execute(
                    "INSERT INTO executions(account_alias, execution_id, payload) VALUES (?, ?, ?)",
                    (event.account_alias, event.execution_id, identity_payload),
                )
                row = self._connection.execute(
                    "SELECT filled_quantity, average_fill_price, state, last_order_time FROM orders "
                    "WHERE client_order_id = ?",
                    (event.client_order_id,),
                ).fetchone()
                previous_quantity = int(row["filled_quantity"])
                new_quantity = previous_quantity + event.quantity
                previous_average = (
                    Decimal(row["average_fill_price"])
                    if row["average_fill_price"] is not None
                    else Decimal("0")
                )
                average = (
                    (previous_average * previous_quantity + event.price * event.quantity) / new_quantity
                ).quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN)
                current_state = OrderState(row["state"])
                state = (
                    current_state
                    if current_state in {OrderState.CANCELLED, OrderState.REJECTED}
                    else OrderState.FILLED
                    if new_quantity >= int(order["quantity"])
                    else OrderState.PARTIALLY_FILLED
                )
                last_order_time = row["last_order_time"]
                if last_order_time is None or event.event_time.astimezone(UTC) > datetime.fromisoformat(
                    last_order_time
                ).astimezone(UTC):
                    last_order_time = self._utc_text(event.event_time)
                self._connection.execute(
                    "UPDATE orders SET filled_quantity = ?, average_fill_price = ?, state = ?, "
                    "last_order_time = ? WHERE client_order_id = ?",
                    (new_quantity, str(average), state.value, last_order_time, event.client_order_id),
                )
                if previous_quantity < int(order["quantity"]) and new_quantity == int(order["quantity"]):
                    self._align_native_atm_exits(order, average)
                signed_delta = event.quantity * event.side.direction
                self._connection.execute(
                    "INSERT INTO positions(account_alias, instrument, signed_quantity) VALUES (?, ?, ?) "
                    "ON CONFLICT(account_alias, instrument) DO UPDATE SET "
                    "signed_quantity = positions.signed_quantity + ?",
                    (event.account_alias, order["instrument"], signed_delta, signed_delta),
                )
                if new_quantity > int(order["quantity"]):
                    self.pause("overfill recorded from authoritative executions")
                limit_price = Decimal(str(order["limit_price"])) if order["limit_price"] is not None else None
                if limit_price is not None and (
                    (event.side is Side.BUY and event.price > limit_price)
                    or (event.side is Side.SELL and event.price < limit_price)
                ):
                    self.pause("execution price violates the approved limit price")
                if order["leg"] in {"stop", "target"}:
                    other_exits = self._connection.execute(
                        "SELECT payload, filled_quantity FROM orders "
                        "WHERE intent_id = ? AND client_order_id != ?",
                        (order["intent_id"], event.client_order_id),
                    ).fetchall()
                    for other_exit in other_exits:
                        other_order = json.loads(other_exit["payload"])
                        if (
                            other_order["leg"] in {"stop", "target"}
                            and int(other_exit["filled_quantity"]) > 0
                        ):
                            self.pause("both bracket exits have execution evidence")
                            break
                return True
        except Exception as exc:
            self.pause(f"execution rejected: {exc}")
            raise

    def get_position(self, account_alias: str, instrument: str) -> int:
        row = self._connection.execute(
            "SELECT signed_quantity FROM positions WHERE account_alias = ? AND instrument = ?",
            (account_alias, instrument),
        ).fetchone()
        return int(row["signed_quantity"]) if row is not None else 0

    def get_position_average_price(self, account_alias: str, instrument: str) -> Decimal | None:
        """Reduce unique executions into current exposure's volume-weighted average cost."""
        orders = {
            row["client_order_id"]: json.loads(row["payload"])
            for row in self._connection.execute("SELECT client_order_id, payload FROM orders")
        }
        events = self._connection.execute(
            "SELECT payload FROM raw_events WHERE event_type = 'execution' ORDER BY stream_sequence"
        ).fetchall()
        seen: set[tuple[str, str]] = set()
        quantity = 0
        average: Decimal | None = None
        for row in events:
            event = json.loads(row["payload"])
            identity = (event["account_alias"], event["execution_id"])
            if identity in seen:
                continue
            seen.add(identity)
            order = orders.get(event["client_order_id"])
            if event["account_alias"] != account_alias or order is None or order["instrument"] != instrument:
                continue
            signed_delta = int(event["quantity"]) * Side(event["side"]).direction
            price = Decimal(str(event["price"]))
            if quantity == 0:
                average = price
            elif quantity * signed_delta > 0:
                average = (average * abs(quantity) + price * abs(signed_delta)) / abs(quantity + signed_delta)
            elif quantity + signed_delta == 0:
                average = None
            elif (quantity + signed_delta) * quantity < 0:
                average = price
            quantity += signed_delta
        return average.quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN) if average is not None else None

    def get_order_projection(self, client_order_id: str) -> dict[str, object]:
        row = self._connection.execute(
            "SELECT state, filled_quantity, average_fill_price FROM orders WHERE client_order_id = ?",
            (client_order_id,),
        ).fetchone()
        if row is None:
            raise ValueError("unknown client order ID")
        return {
            "state": OrderState(row["state"]),
            "filled_quantity": int(row["filled_quantity"]),
            "average_fill_price": (
                Decimal(row["average_fill_price"]) if row["average_fill_price"] is not None else None
            ),
        }

    def apply_snapshot(self, snapshot: Snapshot) -> SnapshotResult:
        payload = canonical_json(
            {
                "watermark": snapshot.watermark,
                "account_alias": snapshot.account_alias,
                "instrument": snapshot.instrument,
                "signed_position": snapshot.signed_position,
                "orders": [
                    {
                        "client_order_id": order.client_order_id,
                        "state": order.state.value,
                        "filled_quantity": order.filled_quantity,
                        "average_fill_price": order.average_fill_price,
                        "order_time": self._utc_text(order.order_time),
                    }
                    for order in snapshot.orders
                ],
            }
        )
        digest = payload_hash(payload)
        try:
            with self._connection:
                previous_snapshot = int(
                    self._connection.execute(
                        "SELECT value FROM metadata WHERE key = 'last_snapshot'"
                    ).fetchone()["value"]
                )
                existing = self._connection.execute(
                    "SELECT payload_hash FROM snapshots WHERE watermark = ?", (snapshot.watermark,)
                ).fetchone()
                if existing is not None:
                    if existing["payload_hash"] != digest:
                        raise ValueError("snapshot watermark reused with different content")
                    if snapshot.watermark == self.last_sequence():
                        return SnapshotResult.DUPLICATE_CLEAN
                    return SnapshotResult.STALE
                if snapshot.watermark <= previous_snapshot or snapshot.watermark < self.last_sequence():
                    return SnapshotResult.STALE
                if snapshot.watermark > self.last_sequence():
                    self.pause("snapshot watermark exceeds processed event history")
                    return SnapshotResult.REJECTED
                position = self.get_position(snapshot.account_alias, snapshot.instrument)
                if position != snapshot.signed_position:
                    self.pause(
                        f"snapshot position mismatch: local={position}, vendor={snapshot.signed_position}"
                    )
                    return SnapshotResult.REJECTED

                allowed_orders = []
                for order in snapshot.orders:
                    current = self.get_order_projection(order.client_order_id)
                    if current["state"] is OrderState.FILLED and order.state is OrderState.REJECTED:
                        self.pause("snapshot terminal conflict: executed order later became rejected")
                        return SnapshotResult.REJECTED
                    if current["filled_quantity"] != order.filled_quantity:
                        self.pause("snapshot filled quantity does not match execution projection")
                        return SnapshotResult.REJECTED
                    if order.state in {OrderState.PARTIALLY_FILLED, OrderState.FILLED}:
                        if order.filled_quantity == 0:
                            self.pause("snapshot fill status lacks execution evidence")
                            return SnapshotResult.REJECTED
                        ordered = self._order_payload(order.client_order_id)
                        if order.state is OrderState.FILLED and order.filled_quantity < int(
                            ordered["quantity"]
                        ):
                            self.pause("snapshot filled state is inconsistent with its quantity")
                            return SnapshotResult.REJECTED
                        if order.state is OrderState.PARTIALLY_FILLED and order.filled_quantity >= int(
                            ordered["quantity"]
                        ):
                            self.pause("snapshot partial state is inconsistent with its quantity")
                            return SnapshotResult.REJECTED
                    current_average = current["average_fill_price"]
                    if (current_average is None) != (order.average_fill_price is None):
                        self.pause("snapshot average fill price does not match execution projection")
                        return SnapshotResult.REJECTED
                    if current_average is not None and order.average_fill_price is not None:
                        expected = current_average.quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN)
                        actual = order.average_fill_price.quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN)
                        if expected != actual:
                            self.pause("snapshot average fill price does not match execution projection")
                            return SnapshotResult.REJECTED
                    row = self._connection.execute(
                        "SELECT state, last_order_time FROM orders WHERE client_order_id = ?",
                        (order.client_order_id,),
                    ).fetchone()
                    if self._order_update_allowed(
                        OrderState(row["state"]), row["last_order_time"], order.state, order.order_time
                    ):
                        allowed_orders.append(order)

                for order in allowed_orders:
                    self._update_order_state(order.client_order_id, order.state, order.order_time, None)
                self._connection.execute(
                    "INSERT INTO snapshots(watermark, payload_hash, payload) VALUES (?, ?, ?)",
                    (snapshot.watermark, digest, payload),
                )
                self._connection.execute(
                    "UPDATE metadata SET value = ? WHERE key = 'last_snapshot'", (str(snapshot.watermark),)
                )
                self._touch_evidence()
                return SnapshotResult.APPLIED
        except Exception as exc:
            self.pause(f"snapshot rejected: {exc}")
            raise

    def record_account_observation(
        self,
        *,
        account_alias: str,
        instrument: str,
        session_id: str,
        run_epoch: int,
        sequence: int,
        payload: str,
        status: str,
        reasons: tuple[str, ...],
        received_time: datetime,
    ) -> None:
        if not account_alias or not instrument or not session_id or not payload:
            raise ValueError("account observation identities and payload are required")
        if run_epoch <= 0 or sequence <= 0:
            raise ValueError("account observation epoch and sequence must be positive")
        if status not in {"clean", "mismatch"}:
            raise ValueError("unsupported account observation status")
        if status == "mismatch" and not reasons:
            raise ValueError("account observation mismatch requires reasons")
        if any(not reason for reason in reasons):
            raise ValueError("account observation reasons must be non-empty")
        if received_time.tzinfo is None or received_time.utcoffset() is None:
            raise ValueError("account observation time must be timezone-aware")
        digest = payload_hash(canonical_json({"payload": payload, "status": status, "reasons": reasons}))
        try:
            with self._connection:
                existing = self._connection.execute(
                    "SELECT payload_hash FROM account_observations "
                    "WHERE account_alias = ? AND instrument = ? AND session_id = ? AND sequence = ?",
                    (account_alias, instrument, session_id, sequence),
                ).fetchone()
                if existing is not None:
                    if existing["payload_hash"] != digest:
                        raise ValueError("account observation identity was reused with different content")
                    self._touch_evidence()
                    if status == "mismatch":
                        self._set_pause("account reconciliation: " + ", ".join(reasons))
                    return
                self._connection.execute(
                    "INSERT INTO account_observations(account_alias, instrument, session_id, sequence, "
                    "run_epoch, payload_hash, payload, status, reasons, received_time) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        account_alias,
                        instrument,
                        session_id,
                        sequence,
                        run_epoch,
                        digest,
                        payload,
                        status,
                        canonical_json(reasons),
                        self._utc_text(received_time),
                    ),
                )
                self._touch_evidence()
                if status == "mismatch":
                    self._set_pause("account reconciliation: " + ", ".join(reasons))
        except Exception as exc:
            self.pause(f"account observation rejected: {exc}")
            raise

    def replay_events(self) -> list[tuple[str, str]]:
        rows = self._connection.execute(
            "SELECT event_type, payload FROM raw_events ORDER BY stream_sequence"
        ).fetchall()
        return [(row["event_type"], row["payload"]) for row in rows]

    def snapshot_history(self) -> list[str]:
        rows = self._connection.execute("SELECT payload FROM snapshots ORDER BY watermark").fetchall()
        return [row["payload"] for row in rows]

    def last_snapshot(self) -> int:
        row = self._connection.execute("SELECT value FROM metadata WHERE key = 'last_snapshot'").fetchone()
        return int(row["value"])

    def canonical_state(self) -> dict[str, object]:
        return {
            "intents": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT intent_id, payload, state FROM intents ORDER BY intent_id"
                )
            ],
            "commands": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT command_id, intent_id, client_order_id, payload_hash, payload, run_epoch, "
                    "created_time, receipt_epoch, state FROM commands ORDER BY command_id"
                )
            ],
            "orders": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT client_order_id, intent_id, payload, state, filled_quantity, average_fill_price, "
                    "last_order_time, vendor_order_id FROM orders ORDER BY client_order_id"
                )
            ],
            "executions": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT account_alias, execution_id, payload FROM executions "
                    "ORDER BY account_alias, execution_id"
                )
            ],
            "raw_events": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT event_id, event_type, stream_sequence, payload_hash, payload FROM raw_events "
                    "ORDER BY stream_sequence"
                )
            ],
            "snapshots": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT watermark, payload_hash, payload FROM snapshots ORDER BY watermark"
                )
            ],
            "account_observations": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT * FROM account_observations "
                    "ORDER BY account_alias, instrument, session_id, sequence"
                )
            ],
            "positions": [
                dict(row)
                for row in self._connection.execute(
                    "SELECT * FROM positions ORDER BY account_alias, instrument"
                )
            ],
            "last_sequence": self.last_sequence(),
            "last_snapshot": self.last_snapshot(),
            "pause_reason": self.pause_reason,
        }
