from __future__ import annotations

from dataclasses import dataclass

from daytrader.models import BracketOrder, Fill, Quote
from daytrader.paper import PaperEngine


@dataclass(frozen=True)
class LivePaperResult:
    entry: Fill | None
    exit: Fill | None
    order_attempted: bool


class LivePaperSession:
    """Apply live quotes to a local paper engine with at most one explicit bracket."""

    def __init__(self, engine: PaperEngine, bracket: BracketOrder | None = None) -> None:
        self.engine = engine
        self.pending_order = bracket

    def on_quote(self, quote: Quote, *, session_open: bool = True) -> LivePaperResult:
        self.engine.refresh_quote_health(quote)
        entry = None
        attempted = False
        if self.pending_order is not None and session_open:
            order = self.pending_order
            self.pending_order = None
            attempted = True
            entry = self.engine.submit_entry(order, quote)
        exit_fill = self.engine.on_quote(quote)
        return LivePaperResult(entry=entry, exit=exit_fill, order_attempted=attempted)
