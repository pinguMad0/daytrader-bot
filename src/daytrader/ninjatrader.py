from __future__ import annotations

import argparse
import json
import socket
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from daytrader.contracts import CME_MNQ_CONTRACTS, ContractRegistry
from daytrader.journal import JsonlJournal
from daytrader.live import LivePaperSession
from daytrader.locking import SingleWriterLock
from daytrader.models import MNQ, BracketOrder, Instrument, Quote
from daytrader.paper import PaperEngine
from daytrader.serialization import load_bracket_order
from daytrader.sessions import CME_EQUITY_INDEX_CALENDAR, SessionCalendar

DEFAULT_FEED_PORT = 39471
FEED_PROTOCOL_VERSION = 1
LOOPBACK_ADDRESS = "127.0.0.1"
MAX_SOURCE_CLOCK_SKEW = timedelta(seconds=5)


def _required_text(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a non-empty string")
    return value


def _parse_time(value: str) -> datetime:
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("feed timestamps must be timezone-aware")
        return timestamp.astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ValueError("invalid timezone-aware feed timestamp") from exc


def _validate_envelope(payload: dict[str, Any], instrument: Instrument) -> tuple[str, str]:
    if payload.get("version") != FEED_PROTOCOL_VERSION:
        raise ValueError("unsupported feed protocol version")
    event_type = _required_text(payload, "type")
    if event_type not in {"heartbeat", "quote"}:
        raise ValueError("unknown feed event type")
    session_id = _required_text(payload, "session")
    root = _required_text(payload, "root")
    full_name = _required_text(payload, "instrument")
    if root != instrument.symbol:
        raise ValueError(f"expected {instrument.symbol}, received {root}")
    if full_name != root and not full_name.startswith(f"{root} "):
        raise ValueError("full instrument name does not match its root")
    return session_id, event_type


def normalize_quote(
    payload: dict[str, Any],
    received_time: datetime,
    instrument: Instrument = MNQ,
) -> Quote:
    """Convert one validated NinjaTrader payload into the canonical MNQ quote."""
    _, event_type = _validate_envelope(payload, instrument)
    if event_type != "quote":
        raise ValueError("heartbeat cannot be normalized as a quote")
    sequence = payload.get("sequence")
    if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence <= 0:
        raise ValueError("sequence must be a positive integer")
    try:
        bid = Decimal(_required_text(payload, "bid"))
        ask = Decimal(_required_text(payload, "ask"))
    except InvalidOperation as exc:
        raise ValueError("bid and ask must be decimal strings") from exc
    if not bid.is_finite() or not ask.is_finite():
        raise ValueError("bid and ask must be finite")
    instrument.validate_price(bid)
    instrument.validate_price(ask)
    exported_time = _parse_time(_required_text(payload, "exported_time"))
    bid_time = _parse_time(_required_text(payload, "bid_time"))
    ask_time = _parse_time(_required_text(payload, "ask_time"))
    if exported_time > received_time:
        raise ValueError("exported_time cannot be after the local receipt time")
    if bid_time > exported_time + MAX_SOURCE_CLOCK_SKEW or ask_time > exported_time + MAX_SOURCE_CLOCK_SKEW:
        raise ValueError("bid or ask timestamp exceeds the allowed source-clock skew")

    # Some providers timestamp events slightly ahead of the local exporter clock. Clamp only
    # bounded positive skew to the export instant; raw source timestamps remain in raw.jsonl.
    bid_time = min(bid_time, exported_time)
    ask_time = min(ask_time, exported_time)
    return Quote(
        symbol=instrument.symbol,
        bid=bid,
        ask=ask,
        event_time=min(bid_time, ask_time),
        received_time=received_time,
        sequence=sequence,
    )


class FeedIngestor:
    """Validate, journal, and track a single NinjaTrader feed exporter."""

    def __init__(
        self,
        journal_directory: Path,
        instrument: Instrument = MNQ,
        heartbeat_timeout: timedelta = timedelta(seconds=5),
        contracts: ContractRegistry = CME_MNQ_CONTRACTS,
        calendar: SessionCalendar = CME_EQUITY_INDEX_CALENDAR,
        vendor_instrument: str | None = None,
        canonical_instrument: str = "MNQ DEC26",
    ) -> None:
        if heartbeat_timeout <= timedelta(0):
            raise ValueError("heartbeat_timeout must be positive")
        self.instrument = instrument
        self.vendor_instrument = vendor_instrument
        self.canonical_instrument = canonical_instrument
        self.heartbeat_timeout = heartbeat_timeout
        self.contracts = contracts
        self.calendar = calendar
        self.connected = False
        self.healthy = False
        self.session_id: str | None = None
        self.last_sequence: int | None = None
        self.last_packet_at: datetime | None = None
        self.last_quote_at: datetime | None = None
        self.last_reject_reason: str | None = None
        self._raw_journal = JsonlJournal(journal_directory / "raw.jsonl")
        self._normalized_journal = JsonlJournal(journal_directory / "normalized.jsonl")
        self._health_journal = JsonlJournal(journal_directory / "health.jsonl")

    def _reject(self, reason: str, received_time: datetime) -> None:
        self.last_reject_reason = reason
        self.connected = False
        self.healthy = False
        self._health_journal.append("feed_rejected", reason=reason, time=received_time)

    def _accept_session(self, session_id: str, received_time: datetime) -> None:
        if session_id == self.session_id:
            return
        self.session_id = session_id
        self.last_sequence = None
        self.last_quote_at = None
        self.healthy = False
        self._health_journal.append("exporter_session", session_id=session_id, time=received_time)

    def process_datagram(self, data: bytes, received_time: datetime) -> Quote | None:
        """Journal and process one datagram; invalid or gap-crossing quotes fail closed."""
        if received_time.tzinfo is None or received_time.utcoffset() is None:
            raise ValueError("received_time must be timezone-aware")
        try:
            payload = json.loads(data.decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("feed payload must be a JSON object")
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            self._reject(f"invalid datagram: {exc}", received_time)
            return None

        self._raw_journal.append("ninjatrader_event", received_time=received_time, event=payload)
        try:
            session_id, event_type = _validate_envelope(payload, self.instrument)
            source_instrument = _required_text(payload, "instrument")
            if self.vendor_instrument is not None and source_instrument == self.vendor_instrument:
                source_instrument = self.canonical_instrument
            contract = self.contracts.resolve(source_instrument, as_of=received_time)
        except ValueError as exc:
            self._reject(str(exc), received_time)
            return None

        self._accept_session(session_id, received_time)
        self.last_packet_at = received_time
        self.connected = True
        if event_type == "heartbeat":
            self._health_journal.append("heartbeat", session_id=session_id, time=received_time)
            return None

        try:
            quote = normalize_quote(payload, received_time, self.instrument)
        except (ValueError, InvalidOperation) as exc:
            self._reject(f"invalid quote: {exc}", received_time)
            return None

        sequence = quote.sequence
        if self.last_sequence is not None:
            if sequence <= self.last_sequence:
                self._health_journal.append(
                    "out_of_order_quote",
                    session_id=session_id,
                    expected=self.last_sequence + 1,
                    received=sequence,
                    time=received_time,
                )
                return None
            if sequence != self.last_sequence + 1:
                previous = self.last_sequence
                self.last_sequence = sequence
                self.healthy = False
                self._health_journal.append(
                    "sequence_gap",
                    session_id=session_id,
                    previous=previous,
                    received=sequence,
                    time=received_time,
                )
                return None

        self.last_sequence = sequence
        if received_time - quote.event_time > self.heartbeat_timeout:
            self.healthy = False
            self._health_journal.append(
                "stale_quote",
                session_id=session_id,
                sequence=sequence,
                event_time=quote.event_time,
                time=received_time,
            )
            return None

        self.last_quote_at = received_time
        self.healthy = True
        session_status = self.calendar.status(received_time)
        self._normalized_journal.append(
            "quote",
            symbol=quote.symbol,
            source_instrument=contract.full_name,
            cme_code=contract.cme_code,
            calendar_version=self.calendar.version,
            session_open=session_status.is_open,
            trade_date=session_status.trade_date,
            session_id=session_id,
            bid=quote.bid,
            ask=quote.ask,
            event_time=quote.event_time,
            received_time=quote.received_time,
            sequence=quote.sequence,
        )
        return quote

    def check_health(self, now: datetime) -> bool:
        """Mark the feed disconnected when no valid packet arrives before the deadline."""
        if self.last_packet_at is None or now - self.last_packet_at > self.heartbeat_timeout:
            if self.connected:
                self._health_journal.append("feed_disconnected", session_id=self.session_id, time=now)
            self.connected = False
            self.healthy = False
            return False
        if self.last_quote_at is None:
            self.healthy = False
        elif now - self.last_quote_at > self.heartbeat_timeout:
            if self.healthy:
                self._health_journal.append(
                    "quote_stale",
                    session_id=self.session_id,
                    last_quote_time=self.last_quote_at,
                    time=now,
                )
            self.healthy = False
        return self.healthy


class NinjaTraderUdpListener:
    """Loopback-only UDP listener for the NinjaScript exporter."""

    def __init__(self, port: int = DEFAULT_FEED_PORT, timeout: float = 1.0) -> None:
        if not 0 <= port <= 65535:
            raise ValueError("port must be between 0 and 65535")
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socket.bind((LOOPBACK_ADDRESS, port))
        self._socket.settimeout(timeout)

    @property
    def address(self) -> tuple[str, int]:
        address = self._socket.getsockname()
        return str(address[0]), int(address[1])

    def receive(self) -> bytes | None:
        try:
            data, _ = self._socket.recvfrom(65535)
        except TimeoutError:
            return None
        return data

    def close(self) -> None:
        self._socket.close()

    def __enter__(self) -> NinjaTraderUdpListener:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def run_feed(
    port: int,
    journal_directory: Path,
    heartbeat_timeout: float,
    bracket: BracketOrder | None = None,
    allow_legacy: bool = False,
    engage_kill_switch: str | None = None,
    reset_kill_switch: bool = False,
) -> None:
    with SingleWriterLock(journal_directory / "writer.lock"):
        _run_feed_locked(
            port,
            journal_directory,
            heartbeat_timeout,
            bracket,
            allow_legacy,
            engage_kill_switch,
            reset_kill_switch,
        )


def _run_feed_locked(
    port: int,
    journal_directory: Path,
    heartbeat_timeout: float,
    bracket: BracketOrder | None = None,
    allow_legacy: bool = False,
    engage_kill_switch: str | None = None,
    reset_kill_switch: bool = False,
) -> None:
    ingestor = FeedIngestor(
        journal_directory=journal_directory,
        heartbeat_timeout=timedelta(seconds=heartbeat_timeout),
    )
    engine = PaperEngine.recover(journal_path=journal_directory / "paper.jsonl", allow_legacy=allow_legacy)
    engine.record_run_start(datetime.now(UTC), attest_legacy_prefix=engine.recovered_legacy)
    if reset_kill_switch:
        engine.reset_kill_switch(datetime.now(UTC))
    if engage_kill_switch is not None:
        engine.activate_kill_switch(engage_kill_switch, datetime.now(UTC))
    paper_session = LivePaperSession(engine, bracket)
    last_reported_quote: datetime | None = None
    previous_status: tuple[bool, bool] | None = None

    with NinjaTraderUdpListener(port=port) as listener:
        print(
            json.dumps(
                {
                    "status": "listening",
                    "address": listener.address[0],
                    "port": listener.address[1],
                    "journal_directory": str(journal_directory),
                    "paper_bracket": bracket.client_order_id if bracket is not None else None,
                    "run_id": engine.run_id,
                    "config_hash": engine.config_hash,
                    "recovered_position": engine.position is not None,
                    "legacy_recovery": engine.recovered_legacy,
                    "kill_switch_active": engine.kill_switch_active,
                    "calendar_version": ingestor.calendar.version,
                }
            ),
            flush=True,
        )
        try:
            while True:
                packet = listener.receive()
                now = datetime.now(UTC)
                quote = ingestor.process_datagram(packet, now) if packet is not None else None
                ingestor.check_health(now)
                engine.set_feed_health(ingestor.healthy)

                status = (ingestor.connected, ingestor.healthy)
                if status != previous_status:
                    print(
                        json.dumps({"connected": status[0], "healthy": status[1], "time": now.isoformat()}),
                        flush=True,
                    )
                    previous_status = status

                if quote is None:
                    continue
                session_status = ingestor.calendar.status(quote.received_time)
                result = paper_session.on_quote(quote, session_open=session_status.is_open)
                should_report = (
                    last_reported_quote is None
                    or now - last_reported_quote >= timedelta(seconds=1)
                    or result.order_attempted
                    or result.exit is not None
                )
                if should_report:
                    print(
                        json.dumps(
                            {
                                "symbol": quote.symbol,
                                "bid": str(quote.bid),
                                "ask": str(quote.ask),
                                "event_time": quote.event_time.isoformat(),
                                "sequence": quote.sequence,
                                "trade_date": (
                                    session_status.trade_date.isoformat()
                                    if session_status.trade_date is not None
                                    else None
                                ),
                                "entry": str(result.entry.price) if result.entry is not None else None,
                                "entry_accepted": result.entry is not None
                                if result.order_attempted
                                else None,
                                "exit": result.exit.reason if result.exit is not None else None,
                            }
                        ),
                        flush=True,
                    )
                    last_reported_quote = now
        except KeyboardInterrupt:
            print(json.dumps({"status": "stopped", "summary": engine.summary()}, default=str), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest read-only NinjaTrader MNQ quotes over loopback UDP.")
    parser.add_argument("--port", type=int, default=DEFAULT_FEED_PORT)
    parser.add_argument("--journal-dir", type=Path, default=Path("runtime/ninjatrader"))
    parser.add_argument("--heartbeat-timeout", type=float, default=5.0)
    parser.add_argument(
        "--bracket",
        type=Path,
        help="explicit local-paper bracket JSON; attempted once on the first healthy in-session quote",
    )
    parser.add_argument(
        "--allow-legacy-journal",
        action="store_true",
        help="one-time explicit recovery of a pre-manifest journal; later runs attest the prefix",
    )
    controls = parser.add_mutually_exclusive_group()
    controls.add_argument("--engage-kill-switch", metavar="REASON", help="persistently block new entries")
    controls.add_argument("--reset-kill-switch", action="store_true", help="explicitly clear the manual lock")
    args = parser.parse_args()
    if args.heartbeat_timeout <= 0:
        parser.error("--heartbeat-timeout must be positive")
    try:
        bracket = load_bracket_order(args.bracket) if args.bracket is not None else None
    except (OSError, ValueError, KeyError, InvalidOperation) as exc:
        parser.error(f"invalid bracket: {exc}")
    run_feed(
        args.port,
        args.journal_dir,
        args.heartbeat_timeout,
        bracket,
        args.allow_legacy_journal,
        args.engage_kill_switch,
        args.reset_kill_switch,
    )


if __name__ == "__main__":
    main()
