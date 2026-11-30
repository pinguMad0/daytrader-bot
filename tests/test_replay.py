from decimal import Decimal
from pathlib import Path

from daytrader.__main__ import replay

ROOT = Path(__file__).resolve().parents[1]


def test_example_replay_reaches_target(tmp_path: Path) -> None:
    result = replay(
        ROOT / "examples" / "mnq_quotes.jsonl",
        ROOT / "examples" / "long_bracket.json",
        tmp_path / "journal.jsonl",
    )

    assert result["entry_accepted"] is True
    assert result["open_position"] is None
    assert result["realized_pnl"] == Decimal("87.00")
    assert [fill["reason"] for fill in result["fills"]] == ["entry", "take_profit"]
