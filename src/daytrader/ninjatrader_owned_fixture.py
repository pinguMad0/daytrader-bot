from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from daytrader.contracts import CME_MNQ_CONTRACTS
from daytrader.execution import (
    BracketIntent,
    NativeAtmTemplate,
    TimeInForce,
    build_bracket_intent,
    canonical_json,
)
from daytrader.execution_store import ExecutionStore
from daytrader.locking import SingleWriterLock
from daytrader.models import MNQ, Side

FIXTURE_BRACKET_DISTANCE = Decimal("50")


def decimal_argument(value: str) -> Decimal:
    try:
        return Decimal(value)
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("price must be a decimal") from exc


def record_owned_fixture(
    store: ExecutionStore,
    *,
    account: str,
    instrument: str,
    name: str,
    side: Side,
    price: Decimal,
    created_time: datetime,
    stop_name: str | None = None,
    target_name: str | None = None,
    stop_distance: Decimal = FIXTURE_BRACKET_DISTANCE,
    target_distance: Decimal = FIXTURE_BRACKET_DISTANCE,
) -> BracketIntent:
    """Record local-only correlation evidence; never creates a broker command."""
    CME_MNQ_CONTRACTS.resolve(instrument, as_of=created_time)
    MNQ.validate_price(price)
    template = NativeAtmTemplate(stop_distance=stop_distance, target_distance=target_distance)
    if (stop_name is None) != (target_name is None):
        raise ValueError("ATM stop and target names must be configured together")
    if stop_name is not None and (not stop_name.strip() or not target_name.strip()):
        raise ValueError("ATM stop and target names must be non-empty")
    if stop_name == target_name and stop_name is not None:
        raise ValueError("ATM stop and target names must differ")
    if store.find_order(name) is not None:
        raise ValueError("fixture client order name already exists")
    if side is Side.BUY:
        stop_price = price - stop_distance
        target_price = price + target_distance
    else:
        stop_price = price + stop_distance
        target_price = price - target_distance
    MNQ.validate_price(stop_price)
    MNQ.validate_price(target_price)
    base = build_bracket_intent(
        account_alias=account,
        instrument=instrument,
        side=side,
        entry_limit_price=price,
        stop_price=stop_price,
        target_price=target_price,
        config_hash="local-owned-event-fixture-v1",
        created_time=created_time,
        decision_time=created_time,
    )
    intent = replace(
        base,
        entry=replace(
            base.entry,
            client_order_id=name,
            time_in_force=TimeInForce.GTC,
        ),
        stop=replace(base.stop, client_order_id=stop_name or base.stop.client_order_id),
        target=replace(base.target, client_order_id=target_name or base.target.client_order_id),
    )
    store.record_intent(intent, atm_template=template)
    return intent


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Record a local-only owned-event fixture. This cannot create or route orders."
    )
    parser.add_argument("--account", required=True, help="exact dedicated simulation account alias")
    parser.add_argument("--instrument", default="MNQ MAR27")
    parser.add_argument("--name", default="Entry", help="expected exact NinjaTrader Order.Name")
    parser.add_argument("--side", choices=[side.value for side in Side], default=Side.BUY.value)
    parser.add_argument("--price", required=True, type=decimal_argument)
    parser.add_argument("--stop-name")
    parser.add_argument("--target-name")
    parser.add_argument("--stop-distance", type=decimal_argument, default=FIXTURE_BRACKET_DISTANCE)
    parser.add_argument("--target-distance", type=decimal_argument, default=FIXTURE_BRACKET_DISTANCE)
    parser.add_argument("--journal-dir", type=Path, default=Path("runtime/reconciliation"))
    parser.add_argument("--execution-db", type=Path)
    parser.add_argument("--confirm-local-fixture", action="store_true")
    args = parser.parse_args()
    if not args.confirm_local_fixture:
        parser.error("--confirm-local-fixture is required; this records local correlation evidence only")

    execution_db = args.execution_db or args.journal_dir / "execution.db"
    with SingleWriterLock(args.journal_dir / "writer.lock"), ExecutionStore(execution_db) as store:
        intent = record_owned_fixture(
            store,
            account=args.account,
            instrument=args.instrument,
            name=args.name,
            side=Side(args.side),
            price=args.price,
            created_time=datetime.now(UTC),
            stop_name=args.stop_name,
            target_name=args.target_name,
            stop_distance=args.stop_distance,
            target_distance=args.target_distance,
        )
    print(
        canonical_json(
            {
                "status": "local_owned_fixture_recorded",
                "client_order_id": intent.entry.client_order_id,
                "side": intent.entry.side.value,
                "order_type": intent.entry.order_type.value,
                "time_in_force": intent.entry.time_in_force.value,
                "quantity": intent.entry.quantity,
                "limit_price": intent.entry.limit_price,
                "stop_client_order_id": intent.stop.client_order_id,
                "target_client_order_id": intent.target.client_order_id,
                "stop_price": intent.stop.stop_price,
                "target_price": intent.target.limit_price,
                "order_routing": False,
            }
        )
    )


if __name__ == "__main__":
    main()
