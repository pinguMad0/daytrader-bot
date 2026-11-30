from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from daytrader.models import BracketOrder, Quote, Side


def quote_from_dict(raw: dict[str, object]) -> Quote:
    return Quote(
        symbol=str(raw["symbol"]),
        bid=Decimal(str(raw["bid"])),
        ask=Decimal(str(raw["ask"])),
        event_time=datetime.fromisoformat(str(raw["event_time"])),
        received_time=datetime.fromisoformat(str(raw["received_time"])),
        sequence=int(raw["sequence"]),
    )


def bracket_order_from_dict(raw: dict[str, object]) -> BracketOrder:
    return BracketOrder(
        client_order_id=str(raw["client_order_id"]),
        symbol=str(raw["symbol"]),
        side=Side(str(raw["side"])),
        quantity=int(raw["quantity"]),
        stop_price=Decimal(str(raw["stop_price"])),
        target_price=Decimal(str(raw["target_price"])),
    )


def load_bracket_order(path: Path) -> BracketOrder:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("bracket file must contain a JSON object")
    return bracket_order_from_dict(raw)
