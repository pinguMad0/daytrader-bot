from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from daytrader.journal import JsonlJournal
from daytrader.models import MNQ, BracketOrder, Fill, Instrument, Position, Quote, RiskLimits, Side


class PaperEngine:
    """Conservative market/bracket simulator, not a full exchange or margin model."""

    def __init__(
        self,
        journal_path: Path,
        instrument: Instrument = MNQ,
        initial_cash: Decimal = Decimal("5000"),
        risk_limits: RiskLimits | None = None,
        commission_per_contract_side: Decimal = Decimal("0.50"),
        slippage_ticks: int = 1,
    ) -> None:
        if initial_cash <= 0 or commission_per_contract_side < 0 or slippage_ticks < 0:
            raise ValueError("invalid paper-engine configuration")
        self.instrument = instrument
        self.risk_limits = risk_limits or RiskLimits()
        self.commission_per_contract_side = commission_per_contract_side
        self.slippage_ticks = slippage_ticks
        self.slippage = instrument.tick_size * slippage_ticks
        self.run_id = uuid.uuid4().hex
        self.initial_cash = initial_cash
        self.cash = initial_cash
        self.position: Position | None = None
        self.fills: list[Fill] = []
        self.locked = False
        self.kill_switch_active = False
        self.data_healthy = True
        self._feed_healthy = True
        self.trades_today = 0
        self._daily_start_cash = initial_cash
        self._day = None
        self._seen_order_ids: set[str] = set()
        self._journal = JsonlJournal(journal_path)
        self.config_hash = self._config_hash()
        self.recovered_legacy = False
        self._active_manifest_run_id: str | None = None
        self._saw_manifest = False
        self._saw_state_event = False
        self._legacy_prefix = False
        self._legacy_attested = False

    def _configuration(self) -> dict[str, object]:
        return {
            "instrument": self.instrument.symbol,
            "tick_size": self.instrument.tick_size,
            "tick_value": self.instrument.tick_value,
            "point_value": self.instrument.point_value,
            "initial_cash": self.initial_cash,
            "commission_per_contract_side": self.commission_per_contract_side,
            "slippage_ticks": self.slippage_ticks,
            "max_quantity": self.risk_limits.max_quantity,
            "max_loss_per_trade": self.risk_limits.max_loss_per_trade,
            "max_daily_loss": self.risk_limits.max_daily_loss,
            "max_trades_per_day": self.risk_limits.max_trades_per_day,
            "max_quote_age_ms": int(self.risk_limits.max_quote_age.total_seconds() * 1000),
        }

    def _canonical_configuration(self) -> str:
        return json.dumps(self._configuration(), sort_keys=True, default=str, separators=(",", ":"))

    def _config_hash(self) -> str:
        return hashlib.sha256(self._canonical_configuration().encode("utf-8")).hexdigest()

    def record_run_start(self, timestamp: datetime, *, attest_legacy_prefix: bool = False) -> None:
        """Attach a new run ID and the complete effective config to the journal."""
        self._event_time({"time": timestamp.isoformat()})
        self._journal.append(
            "run_started",
            run_id=self.run_id,
            config_hash=self.config_hash,
            config=self._configuration(),
            legacy_prefix_attested=attest_legacy_prefix,
            time=timestamp,
        )

    @classmethod
    def recover(
        cls,
        journal_path: Path,
        instrument: Instrument = MNQ,
        initial_cash: Decimal = Decimal("5000"),
        risk_limits: RiskLimits | None = None,
        commission_per_contract_side: Decimal = Decimal("0.50"),
        slippage_ticks: int = 1,
        allow_legacy: bool = False,
    ) -> PaperEngine:
        """Recover a consistent journal, starting feed-unhealthy until new data arrives.

        Pre-manifest journals require one explicit legacy allowance. A subsequent run manifest
        can attest that prefix so later recoveries need no further allowance.
        """
        engine = cls(
            journal_path=journal_path,
            instrument=instrument,
            initial_cash=initial_cash,
            risk_limits=risk_limits,
            commission_per_contract_side=commission_per_contract_side,
            slippage_ticks=slippage_ticks,
        )
        engine._feed_healthy = False
        engine.data_healthy = False
        if not journal_path.exists():
            return engine
        try:
            with journal_path.open("r", encoding="utf-8") as handle:
                for line_number, line in enumerate(handle, start=1):
                    if not line.strip():
                        continue
                    try:
                        event = json.loads(line)
                        if not isinstance(event, dict):
                            raise ValueError("journal event must be an object")
                        engine._recover_event(event)
                    except (json.JSONDecodeError, ValueError, KeyError, TypeError, InvalidOperation) as exc:
                        raise ValueError(f"invalid journal event on line {line_number}: {exc}") from exc
        except OSError as exc:
            raise ValueError(f"cannot recover journal: {exc}") from exc
        if engine._saw_state_event and not engine._saw_manifest and not allow_legacy:
            raise ValueError("journal has state events but no run manifest")
        if engine._legacy_prefix and not allow_legacy and not engine._legacy_attested:
            raise ValueError("legacy journal prefix requires explicit allowance")
        engine.recovered_legacy = engine._legacy_prefix
        return engine

    @staticmethod
    def _event_time(event: dict[str, Any]) -> datetime:
        timestamp = datetime.fromisoformat(str(event["time"]))
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("journal timestamps must be timezone-aware")
        return timestamp

    @staticmethod
    def _event_decimal(event: dict[str, Any], key: str) -> Decimal:
        value = Decimal(str(event[key]))
        if not value.is_finite():
            raise ValueError(f"journal {key} must be finite")
        return value

    @staticmethod
    def _event_fill(event: dict[str, Any], reason: str) -> Fill:
        quantity = event["quantity"]
        if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
            raise ValueError("journal fill quantity must be a positive JSON integer")
        price = PaperEngine._event_decimal(event, "price")
        commission = PaperEngine._event_decimal(event, "commission")
        if price <= 0 or commission < 0:
            raise ValueError("journal fill has invalid quantity, price, or commission")
        return Fill(
            client_order_id=str(event["client_order_id"]),
            side=Side(str(event["side"])),
            quantity=quantity,
            price=price,
            time=PaperEngine._event_time(event),
            commission=commission,
            reason=reason,
        )

    def _recover_run_started(self, event: dict[str, Any]) -> None:
        run_id = event.get("run_id")
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("run manifest requires a run_id")
        if run_id == self._active_manifest_run_id:
            raise ValueError("duplicate run manifest")
        self._event_time(event)
        embedded = event.get("config")
        if not isinstance(embedded, dict):
            raise ValueError("run manifest requires an embedded config")
        canonical = json.dumps(embedded, sort_keys=True, default=str, separators=(",", ":"))
        if canonical != self._canonical_configuration():
            raise ValueError("journal configuration does not match the recovery configuration")
        embedded_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        if event.get("config_hash") != embedded_hash or embedded_hash != self.config_hash:
            raise ValueError("run manifest config hash is invalid")
        attested = event.get("legacy_prefix_attested", False)
        if not isinstance(attested, bool):
            raise ValueError("legacy_prefix_attested must be boolean")
        self._legacy_attested = self._legacy_attested or attested
        self._active_manifest_run_id = run_id
        self._saw_manifest = True

    def _validate_event_lineage(self, event: dict[str, Any]) -> None:
        self._saw_state_event = True
        if self._active_manifest_run_id is None:
            if event.get("run_id") is not None:
                raise ValueError("state event with a run_id precedes its run manifest")
            self._legacy_prefix = True
            return
        if event.get("run_id") != self._active_manifest_run_id:
            raise ValueError("journal event run_id does not match the active run manifest")

    def _recover_event(self, event: dict[str, Any]) -> None:
        event_type = event.get("type")
        if event_type == "run_started":
            self._recover_run_started(event)
            return
        self._validate_event_lineage(event)
        if event_type == "order_rejected":
            return
        if event_type == "kill_switch_engaged":
            self._roll_day(self._event_time(event))
            self.kill_switch_active = True
            return
        if event_type == "kill_switch_reset":
            self._roll_day(self._event_time(event))
            self.kill_switch_active = False
            return
        if event_type == "daily_loss_lock":
            self._roll_day(self._event_time(event))
            reported = self._event_decimal(event, "daily_realized_pnl")
            if reported != self.daily_realized_pnl:
                raise ValueError("daily-loss lock P&L does not match the recovered ledger")
            if self.daily_realized_pnl > -self.risk_limits.max_daily_loss:
                raise ValueError("daily-loss lock has no corresponding risk-limit breach")
            self.locked = True
            return
        if event_type == "entry_filled":
            self._recover_entry(event)
            return
        if event_type == "exit_filled":
            self._recover_exit(event)
            return
        raise ValueError(f"unknown journal event type: {event_type}")

    def _recover_entry(self, event: dict[str, Any]) -> None:
        client_order_id = str(event["client_order_id"])
        if self.position is not None or client_order_id in self._seen_order_ids:
            raise ValueError("journal contains a duplicate or overlapping entry")
        if (self._active_manifest_run_id is not None or "symbol" in event) and event.get(
            "symbol"
        ) != self.instrument.symbol:
            raise ValueError("journal instrument does not match engine instrument")
        fill = self._event_fill(event, "entry")
        if fill.commission != self.commission_per_contract_side * fill.quantity:
            raise ValueError("journal entry commission does not match the recovery configuration")
        stop_price = self._event_decimal(event, "stop_price")
        target_price = self._event_decimal(event, "target_price")
        for price in (fill.price, stop_price, target_price):
            self.instrument.validate_price(price)
        if fill.side is Side.BUY and not stop_price < fill.price < target_price:
            raise ValueError("journal long bracket has invalid geometry")
        if fill.side is Side.SELL and not target_price < fill.price < stop_price:
            raise ValueError("journal short bracket has invalid geometry")
        self._roll_day(fill.time)
        self.cash -= fill.commission
        self.position = Position(
            client_order_id=client_order_id,
            side=fill.side,
            quantity=fill.quantity,
            entry_price=fill.price,
            stop_price=stop_price,
            target_price=target_price,
            entry_time=fill.time,
        )
        self._seen_order_ids.add(client_order_id)
        self.fills.append(fill)
        self.trades_today += 1

    def _recover_exit(self, event: dict[str, Any]) -> None:
        position = self.position
        if position is None:
            raise ValueError("journal contains an exit without an open position")
        reason = str(event["reason"])
        if reason not in {"stop_loss", "take_profit", "flatten"}:
            raise ValueError("journal contains an unsupported exit reason")
        if (self._active_manifest_run_id is not None or "symbol" in event) and event.get(
            "symbol"
        ) != self.instrument.symbol:
            raise ValueError("journal instrument does not match engine instrument")
        fill = self._event_fill(event, reason)
        if fill.commission != self.commission_per_contract_side * fill.quantity:
            raise ValueError("journal exit commission does not match the recovery configuration")
        if fill.client_order_id != f"{position.client_order_id}:{reason}":
            raise ValueError("journal exit does not match the open position")
        if fill.side != position.side.exit_side or fill.quantity != position.quantity:
            raise ValueError("journal exit side or quantity does not match the open position")
        self.instrument.validate_price(fill.price)
        self._roll_day(fill.time)
        gross_pnl = self._event_decimal(event, "gross_pnl")
        expected_gross = (
            (fill.price - position.entry_price)
            * position.side.direction
            * self.instrument.point_value
            * position.quantity
        )
        if gross_pnl != expected_gross:
            raise ValueError("journal gross P&L is inconsistent with its fills")
        self.cash += gross_pnl - fill.commission
        if self._event_decimal(event, "realized_pnl") != self.realized_pnl:
            raise ValueError("journal realized P&L is inconsistent with its fills")
        self.fills.append(fill)
        self.position = None
        if self.daily_realized_pnl <= -self.risk_limits.max_daily_loss:
            self.locked = True

    def activate_kill_switch(self, reason: str, timestamp: datetime) -> None:
        """Persistently block new entries; protective exits remain available."""
        if not reason.strip():
            raise ValueError("kill-switch reason is required")
        self._event_time({"time": timestamp.isoformat()})
        if self.kill_switch_active:
            return
        self.kill_switch_active = True
        self._journal.append("kill_switch_engaged", run_id=self.run_id, reason=reason, time=timestamp)

    def reset_kill_switch(self, timestamp: datetime) -> None:
        """Explicitly clear the persistent manual lock and journal the reset."""
        self._event_time({"time": timestamp.isoformat()})
        if not self.kill_switch_active:
            return
        self._journal.append("kill_switch_reset", run_id=self.run_id, time=timestamp)
        self.kill_switch_active = False

    def _roll_day(self, timestamp: datetime) -> None:
        day = timestamp.date()
        if day != self._day:
            self._day = day
            self._daily_start_cash = self.cash
            self.trades_today = 0
            self.locked = False

    @property
    def realized_pnl(self) -> Decimal:
        return self.cash - self.initial_cash

    @property
    def daily_realized_pnl(self) -> Decimal:
        return self.cash - self._daily_start_cash

    def _quote_is_fresh(self, quote: Quote) -> bool:
        transport_age = quote.received_time - quote.event_time
        return transport_age <= self.risk_limits.max_quote_age

    def _entry_price(self, side: Side, quote: Quote) -> Decimal:
        return quote.ask + self.slippage if side is Side.BUY else quote.bid - self.slippage

    def _rejection_reasons(self, order: BracketOrder, quote: Quote, reference_price: Decimal) -> list[str]:
        reasons: list[str] = []
        if self.kill_switch_active:
            reasons.append("manual kill switch is active")
        if self.locked or self.daily_realized_pnl <= -self.risk_limits.max_daily_loss:
            reasons.append("daily loss lock is active")
        if not self.data_healthy or not self._quote_is_fresh(quote):
            reasons.append("quote is stale")
        if order.symbol != self.instrument.symbol or quote.symbol != order.symbol:
            reasons.append("order and quote instrument mismatch")
        if order.client_order_id in self._seen_order_ids:
            reasons.append("client_order_id was already used")
        if self.position is not None:
            reasons.append("an open position already exists")
        if order.quantity > self.risk_limits.max_quantity:
            reasons.append("quantity exceeds max_quantity")
        if self.trades_today >= self.risk_limits.max_trades_per_day:
            reasons.append("daily trade limit reached")
        try:
            self.instrument.validate_price(reference_price)
            self.instrument.validate_price(order.stop_price)
            self.instrument.validate_price(order.target_price)
        except ValueError as exc:
            reasons.append(str(exc))
        if order.side is Side.BUY and not order.stop_price < reference_price < order.target_price:
            reasons.append("a long bracket requires stop < entry < target")
        if order.side is Side.SELL and not order.target_price < reference_price < order.stop_price:
            reasons.append("a short bracket requires target < entry < stop")
        estimated_risk = (
            abs(reference_price - order.stop_price) * self.instrument.point_value * order.quantity
            + 2 * self.commission_per_contract_side * order.quantity
        )
        if estimated_risk > self.risk_limits.max_loss_per_trade:
            reasons.append(f"estimated loss {estimated_risk} exceeds per-trade limit")
        return reasons

    def submit_entry(self, order: BracketOrder, quote: Quote) -> Fill | None:
        """Validate and fill a market entry with an attached stop and target."""
        self._roll_day(quote.received_time)
        reference_price = self._entry_price(order.side, quote)
        reasons = self._rejection_reasons(order, quote, reference_price)
        if reasons:
            self._journal.append(
                "order_rejected",
                run_id=self.run_id,
                client_order_id=order.client_order_id,
                reasons=reasons,
                time=quote.received_time,
            )
            return None

        commission = self.commission_per_contract_side * order.quantity
        fill = Fill(
            client_order_id=order.client_order_id,
            side=order.side,
            quantity=order.quantity,
            price=reference_price,
            time=quote.received_time,
            commission=commission,
            reason="entry",
        )
        self._seen_order_ids.add(order.client_order_id)
        self.cash -= commission
        self.position = Position(
            client_order_id=order.client_order_id,
            side=order.side,
            quantity=order.quantity,
            entry_price=fill.price,
            stop_price=order.stop_price,
            target_price=order.target_price,
            entry_time=fill.time,
        )
        self.fills.append(fill)
        self.trades_today += 1
        self._journal.append(
            "entry_filled",
            run_id=self.run_id,
            symbol=self.instrument.symbol,
            client_order_id=fill.client_order_id,
            side=fill.side,
            quantity=fill.quantity,
            price=fill.price,
            time=fill.time,
            commission=fill.commission,
            stop_price=order.stop_price,
            target_price=order.target_price,
        )
        return fill

    def _close_position(self, quote: Quote, price: Decimal, reason: str) -> Fill:
        position = self.position
        if position is None:
            raise RuntimeError("cannot close a missing position")
        commission = self.commission_per_contract_side * position.quantity
        exit_side = position.side.exit_side
        fill = Fill(
            client_order_id=f"{position.client_order_id}:{reason}",
            side=exit_side,
            quantity=position.quantity,
            price=price,
            time=quote.received_time,
            commission=commission,
            reason=reason,
        )
        gross_pnl = (
            (price - position.entry_price)
            * position.side.direction
            * self.instrument.point_value
            * position.quantity
        )
        self.cash += gross_pnl - commission
        self.fills.append(fill)
        self.position = None
        self._journal.append(
            "exit_filled",
            run_id=self.run_id,
            symbol=self.instrument.symbol,
            client_order_id=fill.client_order_id,
            side=fill.side,
            quantity=fill.quantity,
            price=fill.price,
            time=fill.time,
            commission=fill.commission,
            reason=reason,
            gross_pnl=gross_pnl,
            realized_pnl=self.realized_pnl,
        )
        if self.daily_realized_pnl <= -self.risk_limits.max_daily_loss:
            self.locked = True
            self._journal.append(
                "daily_loss_lock",
                run_id=self.run_id,
                daily_realized_pnl=self.daily_realized_pnl,
                time=fill.time,
            )
        return fill

    def set_feed_health(self, healthy: bool) -> None:
        """Combine external connection health with quote freshness on the next quote."""
        self._feed_healthy = healthy
        if not healthy:
            self.data_healthy = False

    def refresh_quote_health(self, quote: Quote) -> None:
        """Refresh entry permission without processing exits or changing position state."""
        self._roll_day(quote.received_time)
        self.data_healthy = self._feed_healthy and self._quote_is_fresh(quote)

    def on_quote(self, quote: Quote) -> Fill | None:
        """Process protective exits, checking the stop first when both levels trade."""
        self.refresh_quote_health(quote)
        if self.position is None or quote.symbol != self.instrument.symbol or not self.data_healthy:
            return None

        position = self.position
        if position.side is Side.BUY:
            if quote.bid <= position.stop_price:
                return self._close_position(quote, quote.bid - self.slippage, "stop_loss")
            if quote.bid >= position.target_price:
                return self._close_position(quote, position.target_price, "take_profit")
        else:
            if quote.ask >= position.stop_price:
                return self._close_position(quote, quote.ask + self.slippage, "stop_loss")
            if quote.ask <= position.target_price:
                return self._close_position(quote, position.target_price, "take_profit")
        return None

    def flatten(self, quote: Quote) -> Fill | None:
        """Close the open position at the current market, even when entries are locked."""
        if self.position is None or quote.symbol != self.instrument.symbol or not self._quote_is_fresh(quote):
            return None
        price = quote.bid - self.slippage if self.position.side is Side.BUY else quote.ask + self.slippage
        return self._close_position(quote, price, "flatten")

    def unrealized_pnl(self, quote: Quote | None) -> Decimal:
        if self.position is None or quote is None or quote.symbol != self.instrument.symbol:
            return Decimal("0")
        liquidation_price = quote.bid if self.position.side is Side.BUY else quote.ask
        return (
            (liquidation_price - self.position.entry_price)
            * self.position.side.direction
            * self.instrument.point_value
            * self.position.quantity
        )

    def summary(self, quote: Quote | None = None) -> dict[str, object]:
        unrealized = self.unrealized_pnl(quote)
        return {
            "run_id": self.run_id,
            "config_hash": self.config_hash,
            "cash": self.cash,
            "equity": self.cash + unrealized,
            "realized_pnl": self.realized_pnl,
            "unrealized_pnl": unrealized,
            "daily_realized_pnl": self.daily_realized_pnl,
            "open_position": self.position,
            "trades_today": self.trades_today,
            "locked": self.locked,
            "kill_switch_active": self.kill_switch_active,
            "data_healthy": self.data_healthy,
            "fill_count": len(self.fills),
        }
