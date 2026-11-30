from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return value


class JsonlJournal:
    """Append-only experiment and execution journal."""

    def __init__(self, path: Path) -> None:
        self._path = path

    def append(self, event_type: str, **payload: Any) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        event = {"type": event_type, **_json_value(payload)}
        with self._path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event, separators=(",", ":")) + "\n")
