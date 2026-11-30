import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.live import LivePaperSession
from daytrader.models import BracketOrder, Quote, RiskLimits, Side
from daytrader.paper import PaperEngine

NOW = datetime(2026, 11, 23, 20, 0, tzinfo=UTC)


def quote(
    bid: str = "5000.00",
    ask: str = "5000.25",
    *,
    seconds: int = 0,
    transport_ms: int = 100,
) -> Quote:
    event = NOW + timedelta(seconds=seconds)
    return Quote(
        symbol="MNQ",
        bid=Decimal(bid),
        ask=Decimal(ask),
        event_time=event,
        received_time=event + timedelta(milliseconds=transport_ms),
        sequence=seconds + 1,
    )


def order(order_id: str = "order-1") -> BracketOrder:
    return BracketOrder(
        client_order_id=order_id,
        symbol="MNQ",
        side=Side.BUY,
        quantity=1,
        stop_price=Decimal("4990.00"),
        target_price=Decimal("5010.00"),
    )


def manifested_engine(path: Path, risk_limits: RiskLimits | None = None) -> PaperEngine:
    engine = PaperEngine(path, risk_limits=risk_limits)
    engine.record_run_start(NOW)
    return engine


def test_open_position_recovers_bracket_and_starts_feed_unhealthy(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.submit_entry(order(), quote())

    recovered = PaperEngine.recover(journal)

    assert recovered.position is not None
    assert recovered.position.stop_price == Decimal("4990.00")
    assert recovered.position.target_price == Decimal("5010.00")
    assert recovered.data_healthy is False
    recovered.set_feed_health(True)
    exit_fill = recovered.on_quote(quote("5010.25", "5010.50", seconds=1))
    assert exit_fill is not None
    assert exit_fill.reason == "take_profit"
    assert recovered.realized_pnl == Decimal("18.00")


def test_completed_recovery_preserves_fills_pnl_and_duplicate_order_ids(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.submit_entry(order(), quote())
    original.on_quote(quote("5010.25", "5010.50", seconds=1))

    recovered = PaperEngine.recover(journal)

    assert recovered.position is None
    assert len(recovered.fills) == 2
    assert recovered.trades_today == 1
    assert recovered.cash == Decimal("5018.00")
    assert recovered.submit_entry(order(), quote(seconds=2)) is None
    assert recovered.position is None


def test_daily_loss_lock_recovers_and_resets_on_next_day(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    limits = RiskLimits(max_daily_loss=Decimal("30"))
    original = manifested_engine(journal, risk_limits=limits)
    original.submit_entry(order(), quote())
    original.on_quote(quote("4985.00", "4985.25", seconds=1))

    recovered = PaperEngine.recover(journal, risk_limits=limits)
    assert recovered.locked is True
    assert recovered.submit_entry(order("order-2"), quote(seconds=2)) is None

    recovered.set_feed_health(True)
    recovered.on_quote(quote(seconds=86_400))
    assert recovered.locked is False
    assert recovered.trades_today == 0


def test_kill_switch_persists_until_explicit_reset(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.activate_kill_switch("operator test", NOW)

    recovered = PaperEngine.recover(journal)
    assert recovered.kill_switch_active is True
    assert recovered.submit_entry(order(), quote()) is None

    recovered.reset_kill_switch(NOW + timedelta(seconds=1))
    recovered.set_feed_health(True)
    recovered.on_quote(quote(seconds=1))
    assert recovered.kill_switch_active is False
    assert recovered.submit_entry(order(), quote(seconds=2)) is not None


def test_kill_switch_does_not_block_emergency_flatten(tmp_path: Path) -> None:
    paper = PaperEngine(tmp_path / "paper.jsonl")
    paper.submit_entry(order(), quote())
    paper.activate_kill_switch("flatten test", NOW)

    fill = paper.flatten(quote("5001.00", "5001.25", seconds=1))

    assert fill is not None
    assert fill.reason == "flatten"
    assert paper.position is None


def test_run_manifest_requires_the_same_effective_config(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)

    recovered = PaperEngine.recover(journal)
    assert recovered.config_hash == original.config_hash
    assert recovered.run_id != original.run_id

    with pytest.raises(ValueError, match="configuration"):
        PaperEngine.recover(journal, commission_per_contract_side=Decimal("0.75"))


def test_malformed_journal_fails_closed(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    journal.write_text("not-json\n", encoding="utf-8")

    with pytest.raises(ValueError, match="line 1"):
        PaperEngine.recover(journal)


def test_invalid_recovered_bracket_geometry_fails_closed(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.submit_entry(order(), quote())
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    events[-1]["stop_price"] = "6000.00"
    journal.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    with pytest.raises(ValueError, match="geometry"):
        PaperEngine.recover(journal)


def test_inconsistent_realized_pnl_fails_closed(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.submit_entry(order(), quote())
    original.on_quote(quote("5010.25", "5010.50", seconds=1))
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    events[-1]["realized_pnl"] = "999999"
    journal.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    with pytest.raises(ValueError, match="realized P&L"):
        PaperEngine.recover(journal)


def test_recovered_live_session_accepts_first_fresh_healthy_bracket(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    manifested_engine(journal)
    recovered = PaperEngine.recover(journal)
    paper = LivePaperSession(recovered, order())

    recovered.set_feed_health(True)
    result = paper.on_quote(quote())

    assert result.order_attempted is True
    assert result.entry is not None
    assert recovered.position is not None


def test_recovered_live_session_still_rejects_stale_quote(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    manifested_engine(journal)
    recovered = PaperEngine.recover(journal)
    paper = LivePaperSession(recovered, order())

    recovered.set_feed_health(True)
    result = paper.on_quote(quote(transport_ms=6_000))

    assert result.order_attempted is True
    assert result.entry is None
    assert recovered.position is None


def test_daily_lock_is_derived_when_crash_loses_trailing_lock_event(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    limits = RiskLimits(max_daily_loss=Decimal("30"))
    original = manifested_engine(journal, risk_limits=limits)
    original.submit_entry(order(), quote())
    original.on_quote(quote("4985.00", "4985.25", seconds=1))
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    assert events[-1]["type"] == "daily_loss_lock"
    journal.write_text("\n".join(json.dumps(event) for event in events[:-1]), encoding="utf-8")

    recovered = PaperEngine.recover(journal, risk_limits=limits)

    assert recovered.locked is True
    assert recovered.submit_entry(order("order-2"), quote(seconds=2)) is None


def test_legacy_prefix_requires_one_explicit_allowance_then_is_attested(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = PaperEngine(journal)
    original.submit_entry(order(), quote())
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    for event in events:
        event.pop("run_id", None)
        event.pop("symbol", None)
    journal.write_text("\n".join(json.dumps(event) for event in events) + "\n", encoding="utf-8")

    with pytest.raises(ValueError, match="manifest|legacy"):
        PaperEngine.recover(journal)

    migrated = PaperEngine.recover(journal, allow_legacy=True)
    assert migrated.position is not None
    migrated.record_run_start(NOW, attest_legacy_prefix=True)

    attested = PaperEngine.recover(journal)
    assert attested.position is not None
    assert attested.recovered_legacy is True


def test_forged_embedded_config_is_rejected(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    manifested_engine(journal)
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    events[0]["config"]["commission_per_contract_side"] = "999"
    journal.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    with pytest.raises(ValueError, match="configuration"):
        PaperEngine.recover(journal)


def test_event_from_wrong_run_is_rejected(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.submit_entry(order(), quote())
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    events[-1]["run_id"] = "wrong-run"
    journal.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    with pytest.raises(ValueError, match="run_id"):
        PaperEngine.recover(journal)


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("quantity", 1.5, "quantity"),
        ("quantity", True, "quantity"),
        ("commission", "Infinity", "finite"),
        ("symbol", None, "instrument"),
        ("symbol", "NQ", "instrument"),
    ],
)
def test_invalid_entry_semantics_are_rejected(
    tmp_path: Path,
    key: str,
    value: object,
    message: str,
) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.submit_entry(order(), quote())
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    events[-1][key] = value
    journal.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    with pytest.raises(ValueError, match=message):
        PaperEngine.recover(journal)


def test_unknown_exit_reason_is_rejected(tmp_path: Path) -> None:
    journal = tmp_path / "paper.jsonl"
    original = manifested_engine(journal)
    original.submit_entry(order(), quote())
    original.on_quote(quote("5010.25", "5010.50", seconds=1))
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    events[-1]["reason"] = "unknown"
    journal.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    with pytest.raises(ValueError, match="unsupported exit"):
        PaperEngine.recover(journal)
