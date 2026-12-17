from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class FuturesContract:
    root: str
    full_name: str
    cme_code: str
    last_trade_time: datetime

    def __post_init__(self) -> None:
        if self.last_trade_time.tzinfo is None or self.last_trade_time.utcoffset() is None:
            raise ValueError("last_trade_time must be timezone-aware")

    def is_expired(self, as_of: datetime) -> bool:
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("as_of must be timezone-aware")
        return as_of.astimezone(UTC) >= self.last_trade_time.astimezone(UTC)


class ContractRegistry:
    def __init__(self, contracts: list[FuturesContract]) -> None:
        self._contracts = {contract.full_name: contract for contract in contracts}

    def resolve(self, full_name: str, *, as_of: datetime | None = None) -> FuturesContract:
        key = full_name.strip().upper()
        try:
            contract = self._contracts[key]
        except KeyError as exc:
            raise ValueError(f"unsupported futures contract: {key}") from exc
        if as_of is not None and contract.is_expired(as_of):
            raise ValueError(f"expired futures contract: {key}")
        return contract


# CME lists DEC 2026 as MNQZ6. Equity-index termination is 09:30 ET on the third Friday.
# https://www.cmegroup.com/markets/equities/nasdaq/micro-e-mini-nasdaq-100.html
# https://www.cmegroup.com/markets/equities/nasdaq/e-mini-nasdaq-100.contractSpecs.html
MNQ_DEC26 = FuturesContract(
    root="MNQ",
    full_name="MNQ DEC26",
    cme_code="MNQZ6",
    last_trade_time=datetime(2026, 12, 18, 9, 30, tzinfo=EASTERN),
)

# CME lists MAR 2027 as MNQH7. Equity-index termination is 09:30 ET on the third Friday.
MNQ_MAR27 = FuturesContract(
    root="MNQ",
    full_name="MNQ MAR27",
    cme_code="MNQH7",
    last_trade_time=datetime(2027, 3, 19, 9, 30, tzinfo=EASTERN),
)

CME_MNQ_CONTRACTS = ContractRegistry([MNQ_DEC26, MNQ_MAR27])
