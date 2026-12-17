from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta

from daytrader.contracts import CME_MNQ_CONTRACTS
from daytrader.execution import (
    CommandState,
    Order,
    OrderType,
    SnapshotResult,
    canonical_json,
    payload_hash,
)
from daytrader.execution_store import ExecutionStore
from daytrader.models import MNQ, Quote, Side
from daytrader.ninjatrader_command import CommandReceipt, PersistentNinjaTraderCommandAdapter
from daytrader.ninjatrader_service import LifecycleState, ServiceHealth
from daytrader.sessions import CME_EQUITY_INDEX_CALENDAR

ACTIVE_ORDER_STATES = {"dispatching", "working", "partially_filled", "cancel_pending", "unknown"}


class DispatchGateError(ValueError):
    pass


@dataclass(frozen=True)
class CommandApproval:
    digest: str
    command_id: str
    run_identity: str
    expires_time: datetime


@dataclass(frozen=True)
class DispatchEvidence:
    health: ServiceHealth
    native_stream_id: str
    native_session_id: str
    run_epoch: int
    account_alias: str
    instrument: str
    config_hash: str
    quote: Quote
    simulation_account: bool
    risk_capacity_available: bool
    native_flat_position: bool
    native_working_order_count: int


class OperationalCommandSupervisor:
    """Single-use operator approval plus deterministic pre-dispatch validation."""

    def __init__(
        self,
        store: ExecutionStore,
        adapter: PersistentNinjaTraderCommandAdapter,
        *,
        account_alias: str,
        instrument: str,
        config_hash: str,
        approval_ttl_seconds: int = 5,
        max_quote_age: timedelta = timedelta(seconds=2),
    ) -> None:
        if not account_alias or not instrument or not config_hash:
            raise ValueError("supervisor account, instrument, and config identity are required")
        if approval_ttl_seconds <= 0 or max_quote_age <= timedelta(0):
            raise ValueError("approval TTL and maximum quote age must be positive")
        self.store = store
        self.adapter = adapter
        self.account_alias = account_alias
        self.instrument = instrument
        self.config_hash = config_hash
        self.approval_ttl_seconds = approval_ttl_seconds
        self.max_quote_age = max_quote_age
        self.run_identity = uuid.uuid4().hex

    def issue_approval(self, command_id: str, issued_time: datetime) -> CommandApproval:
        command = self.store.get_command(command_id)
        order = Order.from_dict(json.loads(command.payload))
        if order.account_alias != self.account_alias or order.instrument != self.instrument:
            raise DispatchGateError("command account or instrument is outside supervisor scope")
        expires = issued_time + timedelta(seconds=self.approval_ttl_seconds)
        digest = self.store.issue_command_approval(
            command_id,
            self.run_identity,
            self.config_hash,
            issued_time,
            expires,
        )
        return CommandApproval(digest, command_id, self.run_identity, expires)

    @staticmethod
    def _require(condition: bool, reason: str) -> None:
        if not condition:
            raise DispatchGateError(reason)

    def _validate_dispatch(
        self,
        approval: CommandApproval,
        evidence: DispatchEvidence,
        now: datetime,
    ) -> None:
        command = self.store.get_command(approval.command_id)
        order = Order.from_dict(json.loads(command.payload))
        self._require(now.tzinfo is not None and now.utcoffset() is not None, "dispatch time must be aware")
        self._require(now <= approval.expires_time, "command approval expired")
        self._require(self.store.pause_reason is None, "execution is paused")
        self._require(
            self.store.get_command_state(command.command_id) is CommandState.PENDING, "command is not pending"
        )
        self._require(
            evidence.account_alias == self.account_alias and evidence.instrument == self.instrument,
            "native account or instrument mismatch",
        )
        self._require(evidence.config_hash == self.config_hash, "effective config changed")
        self._require(evidence.run_epoch == command.run_epoch, "native run epoch mismatch")
        self._require(evidence.native_stream_id.strip() != "", "native stream identity is missing")
        self._require(evidence.native_session_id.strip() != "", "native session identity is missing")
        self._require(evidence.simulation_account, "account is not an approved simulation account")
        self._require(evidence.risk_capacity_available, "deterministic risk capacity is unavailable")
        health = evidence.health
        self._require(health.state is LifecycleState.OBSERVING, "native lifecycle is not observing")
        self._require(health.account_view_fresh, "native account view is stale")
        self._require(
            health.latest_snapshot_result in {SnapshotResult.APPLIED, SnapshotResult.DUPLICATE_CLEAN},
            "latest native snapshot is not an accepted merge",
        )
        self._require(
            health.native_high_water is not None and health.native_high_water == health.event_cursor,
            "native baseline is incomplete",
        )
        self._require(health.poll_sequence > 0, "native poll baseline is missing")
        self._require(evidence.native_flat_position, "vendor position is not flat")
        self._require(evidence.native_working_order_count == 0, "vendor working orders remain")
        self._require(
            self.store.get_position(self.account_alias, self.instrument) == 0, "owned position is not flat"
        )
        active_orders = self.store._connection.execute(
            "SELECT COUNT(*) AS count FROM orders WHERE state IN (?, ?, ?, ?, ?)",
            tuple(sorted(ACTIVE_ORDER_STATES)),
        ).fetchone()["count"]
        self._require(active_orders == 0, "owned working or unknown orders remain")
        unresolved = self.store._connection.execute(
            "SELECT COUNT(*) AS count FROM commands WHERE state IN ('dispatching', 'unknown')",
        ).fetchone()["count"]
        self._require(unresolved == 0, "another command has an unresolved outcome")
        self._require(
            order.leg == "entry" and order.order_type is OrderType.LIMIT, "only Limit entry is allowed"
        )
        self._require(order.quantity == 1, "only quantity-one entry is allowed")
        self._require(order.limit_price is not None, "Limit entry requires a price cap")
        MNQ.validate_price(order.limit_price)
        CME_MNQ_CONTRACTS.resolve(order.instrument, as_of=now)
        self._require(CME_EQUITY_INDEX_CALENDAR.status(now).is_open, "CME session is closed")
        self._require(order.account_alias == self.account_alias, "order account mismatch")
        self._require(order.instrument == self.instrument, "order instrument mismatch")
        self._require(order.client_order_id == command.client_order_id, "order identity mismatch")
        self._require(order.intent_id == command.intent_id, "intent identity mismatch")
        self._require(order.side in {Side.BUY, Side.SELL}, "unsupported entry side")
        quote = evidence.quote
        self._require(quote.symbol == MNQ.symbol, "quote root mismatch")
        age = now - quote.received_time
        self._require(timedelta(0) <= age <= self.max_quote_age, "quote is stale or from the future")
        self._require(quote.event_time <= quote.received_time, "quote event time exceeds receipt time")
        if order.side is Side.BUY:
            self._require(order.limit_price >= quote.ask, "Buy Limit is not marketable at the current ask")
        else:
            self._require(order.limit_price <= quote.bid, "Sell Limit is not marketable at the current bid")
        approval_row = self.store._connection.execute(
            "SELECT run_identity, config_hash FROM command_approvals WHERE digest = ?",
            (approval.digest,),
        ).fetchone()
        self._require(
            approval_row is not None and approval_row["run_identity"] == approval.run_identity,
            "approval ownership run mismatch",
        )
        self._require(
            approval_row["config_hash"] == self.config_hash,
            "approval config identity mismatch",
        )

    def dispatch(
        self,
        approval: CommandApproval,
        evidence: DispatchEvidence,
        now: datetime,
    ) -> CommandReceipt | None:
        try:
            return self.adapter.dispatch(
                approval.command_id,
                approval_digest=approval.digest,
                received_time=now,
                validate=lambda: self._validate_dispatch(approval, evidence, now),
            )
        except Exception as exc:
            self.store.abort_command_approvals(f"dispatch gate rejected: {exc}", now)
            if self.store.pause_reason is None:
                self.store.pause(f"dispatch gate rejected: {exc}")
            raise DispatchGateError(str(exc)) from exc

    def abort_pending(self, reason: str, occurred_time: datetime | None = None) -> None:
        self.store.abort_command_approvals(reason, occurred_time)


def supervisor_config_hash(
    *,
    account_alias: str,
    instrument: str,
    native_stream_id: str,
    native_session_id: str,
    run_epoch: int,
    atm_template: str = "",
) -> str:
    return payload_hash(
        canonical_json(
            {
                "account_alias": account_alias,
                "instrument": instrument,
                "native_stream_id": native_stream_id,
                "native_session_id": native_session_id,
                "run_epoch": run_epoch,
                "atm_template": atm_template,
            }
        )
    )
