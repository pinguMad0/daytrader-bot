import subprocess
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.execution import OrderState, OrderType, TimeInForce
from daytrader.execution_store import ExecutionStore
from daytrader.models import Side
from daytrader.ninjatrader_owned_fixture import record_owned_fixture

NOW = datetime(2026, 11, 28, 0, 0, tzinfo=UTC)
ACCOUNT = "demo-sim"
INSTRUMENT = "MNQ DEC26"


def test_owned_fixture_records_only_local_gtc_limit_correlation() -> None:
    store = ExecutionStore(":memory:")

    intent = record_owned_fixture(
        store,
        account=ACCOUNT,
        instrument=INSTRUMENT,
        name="Entry",
        side=Side.BUY,
        price=Decimal("5000.25"),
        created_time=NOW,
    )

    entry = intent.entry
    assert entry.client_order_id == "Entry"
    assert entry.order_type is OrderType.LIMIT
    assert entry.time_in_force is TimeInForce.GTC
    assert entry.quantity == 1
    assert entry.limit_price == Decimal("5000.25")
    assert entry.oco is None
    assert store.get_order_projection("Entry")["state"] is OrderState.NOT_SENT
    state = store.canonical_state()
    assert state["commands"] == []
    assert state["executions"] == []
    assert state["positions"] == []
    assert state["pause_reason"] is None


def test_owned_fixture_configures_explicit_atm_children() -> None:
    store = ExecutionStore(":memory:")

    intent = record_owned_fixture(
        store,
        account=ACCOUNT,
        instrument=INSTRUMENT,
        name="Entry",
        side=Side.BUY,
        price=Decimal("5000.25"),
        created_time=NOW,
        stop_name="Stop1",
        target_name="Target1",
        stop_distance=Decimal("40"),
        target_distance=Decimal("60"),
    )

    assert intent.stop.client_order_id == "Stop1"
    assert intent.target.client_order_id == "Target1"
    assert intent.stop.stop_price == Decimal("4960.25")
    assert intent.target.limit_price == Decimal("5060.25")
    template = store.native_atm_template(intent.intent_id)
    assert template is not None
    assert template.stop_distance == Decimal("40")
    assert template.target_distance == Decimal("60")


def test_owned_fixture_rejects_off_grid_price_without_adding_intent() -> None:
    store = ExecutionStore(":memory:")

    with pytest.raises(ValueError, match="tick grid"):
        record_owned_fixture(
            store,
            account=ACCOUNT,
            instrument=INSTRUMENT,
            name="Entry",
            side=Side.BUY,
            price=Decimal("5000.10"),
            created_time=NOW,
        )
    assert store.canonical_state()["intents"] == []


def test_owned_fixture_rejects_off_grid_atm_distance_without_adding_intent() -> None:
    store = ExecutionStore(":memory:")

    with pytest.raises(ValueError, match="tick grid"):
        record_owned_fixture(
            store,
            account=ACCOUNT,
            instrument=INSTRUMENT,
            name="Entry",
            side=Side.BUY,
            price=Decimal("5000.25"),
            created_time=NOW,
            stop_distance=Decimal("49.90"),
        )
    assert store.canonical_state()["intents"] == []


def test_owned_fixture_rejects_name_reuse_without_adding_intent() -> None:
    store = ExecutionStore(":memory:")
    arguments = {
        "account": ACCOUNT,
        "instrument": INSTRUMENT,
        "name": "Entry",
        "side": Side.BUY,
        "price": Decimal("5000.25"),
        "created_time": NOW,
    }
    record_owned_fixture(store, **arguments)

    with pytest.raises(ValueError, match="already exists"):
        record_owned_fixture(store, **arguments)
    assert len(store.canonical_state()["intents"]) == 1


def test_owned_fixture_cli_requires_confirmation_and_persists_nothing_without_it(
    tmp_path: Path,
) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "daytrader.ninjatrader_owned_fixture",
            "--account",
            ACCOUNT,
            "--price",
            "5000.25",
            "--journal-dir",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 2
    assert "--confirm-local-fixture is required" in result.stderr
    assert not (tmp_path / "execution.db").exists()
