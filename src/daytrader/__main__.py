from __future__ import annotations

import argparse
import json
from pathlib import Path

from daytrader.paper import PaperEngine
from daytrader.serialization import bracket_order_from_dict, quote_from_dict


def replay(quotes_path: Path, order_path: Path, journal_path: Path) -> dict[str, object]:
    quotes = [
        quote_from_dict(json.loads(line))
        for line in quotes_path.read_text(encoding="utf-8").splitlines()
        if line
    ]
    if not quotes:
        raise ValueError("replay requires at least one quote")
    order = bracket_order_from_dict(json.loads(order_path.read_text(encoding="utf-8")))
    engine = PaperEngine(journal_path=journal_path)
    entry = engine.submit_entry(order, quotes[0])
    for quote in quotes[1:]:
        engine.on_quote(quote)
    summary = engine.summary(quotes[-1])
    summary["entry_accepted"] = entry is not None
    summary["fills"] = [
        {
            "id": fill.client_order_id,
            "side": fill.side,
            "quantity": fill.quantity,
            "price": fill.price,
            "commission": fill.commission,
            "reason": fill.reason,
        }
        for fill in engine.fills
    ]
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay an MNQ paper bracket through quote fixtures.")
    parser.add_argument("quotes", type=Path, help="JSONL quote fixture")
    parser.add_argument("order", type=Path, help="JSON bracket order")
    parser.add_argument("--journal", type=Path, default=Path("runtime/journal.jsonl"))
    args = parser.parse_args()
    result = replay(args.quotes, args.order, args.journal)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
