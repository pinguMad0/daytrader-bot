import json
import socket
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from daytrader.ninjatrader import FeedIngestor, NinjaTraderUdpListener
from daytrader.sessions import CME_EQUITY_INDEX_CALENDAR, EASTERN

NOW = datetime(2026, 11, 23, 20, 0, tzinfo=UTC)


def received_at(sequence: int = 1) -> datetime:
    return NOW + timedelta(milliseconds=sequence * 100)


def packet(
    sequence: int = 1,
    *,
    session: str = "session-a",
    event_type: str = "quote",
    root: str = "MNQ",
    instrument: str = "MNQ DEC26",
    bid: str = "25839.25",
    ask: str = "25839.50",
) -> dict[str, object]:
    event: dict[str, object] = {
        "type": event_type,
        "version": 1,
        "session": session,
        "instrument": instrument,
        "root": root,
        "event_time": (received_at(sequence) - timedelta(milliseconds=50)).isoformat(),
        "exported_time": (received_at(sequence) - timedelta(milliseconds=1)).isoformat(),
    }
    if event_type == "quote":
        event.update(
            {
                "sequence": sequence,
                "bid": bid,
                "ask": ask,
                "bid_time": event["event_time"],
                "ask_time": event["event_time"],
            }
        )
    return event


def encoded(event: dict[str, object]) -> bytes:
    return json.dumps(event).encode("utf-8")


def ingestor(tmp_path: Path) -> FeedIngestor:
    return FeedIngestor(tmp_path)


def journal_events(path: Path) -> list[dict[str, object]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_valid_quote_is_normalized_and_both_journals_are_written(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)

    quote = feed.process_datagram(encoded(packet()), received_at())

    assert quote is not None
    assert quote.symbol == "MNQ"
    assert quote.bid == Decimal("25839.25")
    assert quote.ask == Decimal("25839.50")
    assert quote.event_time == received_at() - timedelta(milliseconds=50)
    assert quote.received_time == received_at()
    assert quote.sequence == 1
    assert feed.connected is True
    assert feed.healthy is True
    assert len(journal_events(tmp_path / "raw.jsonl")) == 1
    normalized = journal_events(tmp_path / "normalized.jsonl")
    assert normalized[0]["source_instrument"] == "MNQ DEC26"
    assert normalized[0]["cme_code"] == "MNQZ6"
    assert normalized[0]["session_open"] is True
    assert normalized[0]["trade_date"] == "2026-11-23"
    assert normalized[0]["bid"] == "25839.25"


def test_configured_vendor_instrument_maps_to_canonical_contract(tmp_path: Path) -> None:
    feed = FeedIngestor(tmp_path, vendor_instrument="MNQ 12-26")

    quote = feed.process_datagram(encoded(packet(instrument="MNQ 12-26")), received_at())

    assert quote is not None
    assert feed.healthy is True
    normalized = journal_events(tmp_path / "normalized.jsonl")
    assert normalized[0]["source_instrument"] == "MNQ DEC26"
    assert normalized[0]["cme_code"] == "MNQZ6"


def test_unconfigured_vendor_instrument_is_rejected(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)

    assert feed.process_datagram(encoded(packet(instrument="MNQ 12-26")), received_at()) is None
    assert feed.healthy is False
    assert feed.last_reject_reason == "unsupported futures contract: MNQ 12-26"


def test_holiday_calendar_reaches_normalized_feed_metadata(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    halt_local = datetime(2026, 11, 26, 14, 0, tzinfo=EASTERN)
    halt_received = halt_local.astimezone(UTC)
    halted = packet(1)
    for key in ("event_time", "bid_time", "ask_time"):
        halted[key] = (halt_received - timedelta(milliseconds=50)).isoformat()
    halted["exported_time"] = (halt_received - timedelta(milliseconds=1)).isoformat()
    assert feed.process_datagram(encoded(halted), halt_received) is not None

    reopen_local = datetime(2026, 11, 26, 18, 0, tzinfo=EASTERN)
    reopen_received = reopen_local.astimezone(UTC)
    reopened = packet(2)
    for key in ("event_time", "bid_time", "ask_time"):
        reopened[key] = (reopen_received - timedelta(milliseconds=50)).isoformat()
    reopened["exported_time"] = (reopen_received - timedelta(milliseconds=1)).isoformat()
    assert feed.process_datagram(encoded(reopened), reopen_received) is not None

    normalized = journal_events(tmp_path / "normalized.jsonl")
    assert normalized[0]["session_open"] is False
    assert normalized[0]["trade_date"] is None
    assert normalized[1]["session_open"] is True
    assert normalized[1]["trade_date"] == "2026-11-27"
    assert normalized[1]["calendar_version"] == CME_EQUITY_INDEX_CALENDAR.version


def test_heartbeat_tracks_connection_but_does_not_create_a_quote(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)

    quote = feed.process_datagram(encoded(packet(event_type="heartbeat")), received_at())

    assert quote is None
    assert feed.connected is True
    assert feed.healthy is False
    assert not (tmp_path / "normalized.jsonl").exists()


def test_sequence_gap_skips_one_quote_and_recovers_on_next_contiguous_quote(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)

    assert feed.process_datagram(encoded(packet(1)), received_at(1)) is not None
    assert feed.process_datagram(encoded(packet(3)), received_at(3)) is None
    assert feed.healthy is False
    recovered = feed.process_datagram(encoded(packet(4)), received_at(4))

    assert recovered is not None
    assert feed.healthy is True
    health = journal_events(tmp_path / "health.jsonl")
    assert any(event["type"] == "sequence_gap" for event in health)
    assert len(journal_events(tmp_path / "normalized.jsonl")) == 2


def test_duplicate_quote_is_ignored_without_breaking_health(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    assert feed.process_datagram(encoded(packet(1)), received_at(1)) is not None

    assert feed.process_datagram(encoded(packet(1)), received_at(2)) is None
    assert feed.healthy is True
    assert feed.process_datagram(encoded(packet(2)), received_at(3)) is not None


def test_new_exporter_session_resets_sequence_tracking(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    assert feed.process_datagram(encoded(packet(8)), received_at(8)) is not None

    heartbeat = packet(9, session="session-b", event_type="heartbeat")
    assert feed.process_datagram(encoded(heartbeat), received_at(9)) is None
    assert feed.last_sequence is None
    assert feed.process_datagram(encoded(packet(1, session="session-b")), received_at(10)) is not None


def test_missing_heartbeat_marks_feed_disconnected_only_once(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    feed.process_datagram(encoded(packet()), received_at())

    assert feed.check_health(received_at() + timedelta(seconds=6)) is False
    assert feed.connected is False
    assert feed.check_health(received_at() + timedelta(seconds=7)) is False
    health = journal_events(tmp_path / "health.jsonl")
    assert sum(event["type"] == "feed_disconnected" for event in health) == 1


def test_one_stale_side_makes_the_whole_quote_stale(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    stale = packet(1)
    stale_bid_time = received_at(1) - timedelta(seconds=6)
    stale["bid_time"] = stale_bid_time.isoformat()

    assert feed.process_datagram(encoded(stale), received_at(1)) is None
    assert feed.connected is True
    assert feed.healthy is False
    health = journal_events(tmp_path / "health.jsonl")
    assert any(event["type"] == "stale_quote" for event in health)


def test_bounded_source_clock_skew_is_clamped_to_export_time(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    skewed = packet(1)
    skewed["bid_time"] = (received_at(1) + timedelta(milliseconds=1200)).isoformat()
    skewed["ask_time"] = (received_at(1) + timedelta(milliseconds=1200)).isoformat()

    quote = feed.process_datagram(encoded(skewed), received_at(1))

    assert quote is not None
    assert quote.event_time == received_at(1) - timedelta(milliseconds=1)
    assert feed.healthy is True
    raw = journal_events(tmp_path / "raw.jsonl")
    assert raw[0]["event"]["bid_time"] == skewed["bid_time"]


@pytest.mark.parametrize("side", ["bid_time", "ask_time"])
def test_future_timestamp_on_either_side_is_rejected(tmp_path: Path, side: str) -> None:
    feed = ingestor(tmp_path)
    future = packet(1)
    future[side] = (received_at(1) + timedelta(hours=1)).isoformat()

    assert feed.process_datagram(encoded(future), received_at(1)) is None
    assert feed.healthy is False
    assert not (tmp_path / "normalized.jsonl").exists()


def test_timestamp_overflow_is_rejected_instead_of_escaping(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    invalid = packet(1)
    invalid["bid_time"] = "0001-01-01T00:00:00+14:00"

    assert feed.process_datagram(encoded(invalid), received_at(1)) is None
    assert feed.healthy is False


def test_heartbeat_does_not_keep_an_old_quote_healthy(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)
    assert feed.process_datagram(encoded(packet(1)), received_at(1)) is not None

    heartbeat_time = received_at(1) + timedelta(seconds=6)
    heartbeat = packet(2, event_type="heartbeat")
    assert feed.process_datagram(encoded(heartbeat), heartbeat_time) is None
    assert feed.check_health(heartbeat_time) is False
    assert feed.connected is True
    health = journal_events(tmp_path / "health.jsonl")
    assert any(event["type"] == "quote_stale" for event in health)


def test_invalid_instrument_and_off_grid_prices_fail_closed(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)

    assert feed.process_datagram(encoded(packet(root="NQ", instrument="NQ DEC26")), received_at()) is None
    assert feed.healthy is False
    assert feed.process_datagram(encoded(packet(ask="25839.51")), received_at(2)) is None
    assert feed.healthy is False
    assert not (tmp_path / "normalized.jsonl").exists()


def test_unregistered_contract_is_rejected(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)

    assert feed.process_datagram(encoded(packet(instrument="MNQ JUN27")), received_at()) is None
    assert feed.healthy is False
    health = journal_events(tmp_path / "health.jsonl")
    assert any("unsupported futures contract" in str(event.get("reason")) for event in health)


def test_malformed_datagram_is_journaled_and_rejected(tmp_path: Path) -> None:
    feed = ingestor(tmp_path)

    assert feed.process_datagram(b"not-json", received_at()) is None
    assert feed.connected is False
    assert feed.healthy is False
    health = journal_events(tmp_path / "health.jsonl")
    assert health[0]["type"] == "feed_rejected"


def test_udp_listener_receives_loopback_datagram() -> None:
    with NinjaTraderUdpListener(port=0) as listener:
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sender.sendto(encoded(packet()), listener.address)
            assert listener.receive() == encoded(packet())
        finally:
            sender.close()
