from datetime import UTC, datetime

import pytest

from daytrader.contracts import CME_MNQ_CONTRACTS, EASTERN, MNQ_DEC26, MNQ_MAR27


def test_dec26_contract_has_verified_vendor_identifiers_and_expiry() -> None:
    assert MNQ_DEC26.full_name == "MNQ DEC26"
    assert MNQ_DEC26.cme_code == "MNQZ6"
    assert MNQ_DEC26.last_trade_time == datetime(2026, 12, 18, 9, 30, tzinfo=EASTERN)
    assert MNQ_DEC26.last_trade_time.astimezone(UTC).hour == 14


def test_registry_resolves_full_name_case_insensitively() -> None:
    contract = CME_MNQ_CONTRACTS.resolve(
        "mnq dec26",
        as_of=datetime(2026, 11, 23, 20, 0, tzinfo=UTC),
    )
    assert contract is MNQ_DEC26


def test_mar27_contract_has_verified_vendor_identifiers_and_expiry() -> None:
    assert MNQ_MAR27.full_name == "MNQ MAR27"
    assert MNQ_MAR27.cme_code == "MNQH7"
    assert MNQ_MAR27.last_trade_time == datetime(2027, 3, 19, 9, 30, tzinfo=EASTERN)
    assert MNQ_MAR27.last_trade_time.astimezone(UTC).hour == 13


def test_registry_resolves_mar27_case_insensitively() -> None:
    contract = CME_MNQ_CONTRACTS.resolve(
        "mnq mar27",
        as_of=datetime(2026, 12, 14, 20, 0, tzinfo=UTC),
    )
    assert contract is MNQ_MAR27


def test_registry_rejects_unknown_contract() -> None:
    with pytest.raises(ValueError, match="unsupported futures contract"):
        CME_MNQ_CONTRACTS.resolve("MNQ JUN27")


def test_contract_is_expired_at_termination_timestamp() -> None:
    before = datetime(2026, 12, 18, 9, 29, 59, tzinfo=EASTERN)
    at_expiry = datetime(2026, 12, 18, 9, 30, tzinfo=EASTERN)

    assert MNQ_DEC26.is_expired(before) is False
    assert MNQ_DEC26.is_expired(at_expiry) is True
