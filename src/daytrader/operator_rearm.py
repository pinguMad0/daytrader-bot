from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from daytrader.execution import SnapshotResult, canonical_json
from daytrader.execution_store import ExecutionStore

ACTIVE_ORDER_STATES = {"dispatching", "working", "partially_filled", "cancel_pending", "unknown"}
UNCERTAIN_COMMAND_STATES = {"dispatching", "unknown"}


class RearmEligibilityError(ValueError):
    pass


@dataclass(frozen=True)
class RearmRequest:
    account_alias: str
    instrument: str
    stream_id: str
    session_id: str
    run_epoch: int
    config_hash: str
    protocol_version: int
    run_identity: str
    pause_reason: str
    requested_time: datetime
    ttl_seconds: int = 30

    def __post_init__(self) -> None:
        identities = (
            self.account_alias,
            self.instrument,
            self.stream_id,
            self.session_id,
            self.config_hash,
            self.run_identity,
            self.pause_reason,
        )
        if any(not value for value in identities):
            raise ValueError("rearm request identities and active pause reason are required")
        if self.run_epoch <= 0 or self.protocol_version <= 0 or self.ttl_seconds <= 0:
            raise ValueError("rearm epoch, protocol, and expiry must be positive")
        if self.requested_time.tzinfo is None or self.requested_time.utcoffset() is None:
            raise ValueError("rearm request time must be timezone-aware")

    @property
    def expires_time(self) -> datetime:
        return self.requested_time + timedelta(seconds=self.ttl_seconds)

    def identity_payload(self) -> dict[str, object]:
        return {
            "account_alias": self.account_alias,
            "instrument": self.instrument,
            "stream_id": self.stream_id,
            "session_id": self.session_id,
            "run_epoch": self.run_epoch,
            "config_hash": self.config_hash,
            "protocol_version": self.protocol_version,
            "run_identity": self.run_identity,
            "pause_reason": self.pause_reason,
            "requested_time": self.requested_time.isoformat(),
            "expires_time": self.expires_time.isoformat(),
        }


@dataclass(frozen=True)
class RearmEvidence:
    account_alias: str
    instrument: str
    stream_id: str
    session_id: str
    run_epoch: int
    config_hash: str
    protocol_version: int
    observation_sequence: int
    observation_payload_hash: str
    observation_status: str
    observation_reasons: tuple[str, ...]
    observed_time: datetime
    snapshot_payload_hash: str
    snapshot_result: SnapshotResult
    new_poll: bool
    native_high_water: int
    local_signed_position: int
    vendor_signed_position: int
    local_average_price: Decimal | None
    vendor_average_price: Decimal | None
    working_order_count: int
    unresolved_command_count: int
    feeds_connected: bool
    simulation_reset: bool
    position_average_ambiguous: bool
    contiguous_history: bool

    def identity_payload(self) -> dict[str, object]:
        return {
            "account_alias": self.account_alias,
            "instrument": self.instrument,
            "stream_id": self.stream_id,
            "session_id": self.session_id,
            "run_epoch": self.run_epoch,
            "config_hash": self.config_hash,
            "protocol_version": self.protocol_version,
        }

    def payload(self) -> dict[str, object]:
        return {
            **self.identity_payload(),
            "observation_sequence": self.observation_sequence,
            "observation_payload_hash": self.observation_payload_hash,
            "observation_status": self.observation_status,
            "observation_reasons": self.observation_reasons,
            "observed_time": self.observed_time.isoformat(),
            "snapshot_payload_hash": self.snapshot_payload_hash,
            "snapshot_result": self.snapshot_result.value,
            "new_poll": self.new_poll,
            "native_high_water": self.native_high_water,
            "local_signed_position": self.local_signed_position,
            "vendor_signed_position": self.vendor_signed_position,
            "local_average_price": self.local_average_price,
            "vendor_average_price": self.vendor_average_price,
            "working_order_count": self.working_order_count,
            "unresolved_command_count": self.unresolved_command_count,
            "feeds_connected": self.feeds_connected,
            "simulation_reset": self.simulation_reset,
            "position_average_ambiguous": self.position_average_ambiguous,
            "contiguous_history": self.contiguous_history,
        }


@dataclass(frozen=True)
class OperatorRearmCandidate:
    digest: str
    request: RearmRequest
    evidence: RearmEvidence


def _require(condition: bool, reason: str) -> None:
    if not condition:
        raise RearmEligibilityError(reason)


def _validate_history(store: ExecutionStore, high_water: int) -> None:
    _require(high_water >= 0, "native high-water cannot be negative")
    _require(store.last_sequence() == high_water, "native event cursor does not equal candidate high-water")
    _require(store.last_snapshot() == high_water, "owned snapshot watermark does not equal native high-water")
    rows = store._connection.execute(
        "SELECT stream_sequence FROM raw_events ORDER BY stream_sequence"
    ).fetchall()
    sequences = [int(row["stream_sequence"]) for row in rows]
    _require(sequences == list(range(1, high_water + 1)), "native history is not contiguous")


def _validate_evidence(
    store: ExecutionStore,
    request: RearmRequest,
    evidence: RearmEvidence,
) -> None:
    _require(
        evidence.identity_payload()
        == {
            key: request.identity_payload()[key]
            for key in (
                "account_alias",
                "instrument",
                "stream_id",
                "session_id",
                "run_epoch",
                "config_hash",
                "protocol_version",
            )
        },
        "rearm evidence identity/config/protocol does not match the request",
    )
    _require(store.pause_reason == request.pause_reason, "active pause changed after operator request")
    _require(evidence.observed_time.tzinfo is not None, "rearm observation time must be timezone-aware")
    _require(evidence.observed_time.utcoffset() is not None, "rearm observation time must be timezone-aware")
    age = request.requested_time - evidence.observed_time
    _require(timedelta(0) <= age <= timedelta(seconds=request.ttl_seconds), "native evidence is not current")
    _require(evidence.new_poll is True, "rearm requires a new poll sequence, not a retransmission")
    _require(
        evidence.snapshot_result in {SnapshotResult.APPLIED, SnapshotResult.DUPLICATE_CLEAN},
        "rearm requires an applied or duplicate-clean native snapshot merge",
    )
    _require(
        evidence.observation_status == "clean" and not evidence.observation_reasons,
        "account audit is not clean",
    )
    _require(evidence.feeds_connected, "order and price feeds must be connected")
    _require(not evidence.simulation_reset, "simulation reset invalidates rearm")
    _require(not evidence.position_average_ambiguous, "ambiguous position average invalidates rearm")
    _require(evidence.contiguous_history, "native history is incomplete")
    _validate_history(store, evidence.native_high_water)
    _require(
        evidence.local_signed_position == evidence.vendor_signed_position == 0,
        "local and vendor positions must be flat",
    )
    _require(
        evidence.local_average_price is None and evidence.vendor_average_price is None,
        "flat rearm requires no local or vendor average exposure price",
    )
    _require(
        store.get_position(request.account_alias, request.instrument) == 0, "owned projection is not flat"
    )
    _require(
        store.get_position_average_price(request.account_alias, request.instrument) is None,
        "owned projection retains an average exposure price",
    )
    _require(evidence.working_order_count == 0, "working or unknown vendor orders invalidate rearm")
    _require(evidence.unresolved_command_count == 0, "unresolved commands invalidate rearm")
    active_orders = store._connection.execute(
        "SELECT COUNT(*) AS count FROM orders WHERE state IN (?, ?, ?, ?, ?)",
        tuple(sorted(ACTIVE_ORDER_STATES)),
    ).fetchone()["count"]
    _require(active_orders == 0, "owned working or unknown orders invalidate rearm")
    uncertain_commands = store._connection.execute(
        "SELECT COUNT(*) AS count FROM commands WHERE state IN (?, ?)",
        tuple(sorted(UNCERTAIN_COMMAND_STATES)),
    ).fetchone()["count"]
    _require(uncertain_commands == 0, "persisted uncertain commands invalidate rearm")
    stream = store._connection.execute("SELECT value FROM metadata WHERE key = 'native_stream'").fetchone()
    expected_stream = canonical_json(
        {
            "stream_id": request.stream_id,
            "account_alias": request.account_alias,
            "instrument": request.instrument,
        }
    )
    _require(stream is not None and stream["value"] == expected_stream, "native stream identity is not bound")
    observation = store._connection.execute(
        "SELECT session_id, run_epoch, sequence, payload_hash, status, reasons FROM account_observations "
        "WHERE account_alias = ? AND instrument = ? ORDER BY received_time DESC, sequence DESC LIMIT 1",
        (request.account_alias, request.instrument),
    ).fetchone()
    _require(observation is not None, "clean native account observation is missing")
    _require(
        observation["session_id"] == evidence.session_id
        and int(observation["run_epoch"]) == evidence.run_epoch
        and int(observation["sequence"]) == evidence.observation_sequence
        and observation["payload_hash"] == evidence.observation_payload_hash
        and observation["status"] == "clean"
        and observation["reasons"] == "[]",
        "latest account observation does not match the clean candidate",
    )
    snapshot = store._connection.execute(
        "SELECT payload_hash FROM snapshots WHERE watermark = ?",
        (evidence.native_high_water,),
    ).fetchone()
    _require(
        snapshot is not None and snapshot["payload_hash"] == evidence.snapshot_payload_hash,
        "owned snapshot hash does not match candidate evidence",
    )


def prepare_operator_rearm(
    store: ExecutionStore,
    request: RearmRequest,
    evidence: RearmEvidence,
) -> OperatorRearmCandidate:
    candidate = {
        **request.identity_payload(),
        "evidence": evidence.payload(),
        "evidence_revision": store.evidence_revision(),
    }

    def validate() -> None:
        _validate_evidence(store, request, evidence)

    digest = store.prepare_rearm_candidate(candidate, validate=validate)
    return OperatorRearmCandidate(digest, request, evidence)


def apply_operator_rearm(
    store: ExecutionStore,
    candidate: OperatorRearmCandidate,
    evidence: RearmEvidence,
    approval_time: datetime,
) -> None:
    if approval_time.tzinfo is None or approval_time.utcoffset() is None:
        raise ValueError("rearm approval time must be timezone-aware")
    request = candidate.request

    def validate(persisted: dict[str, object]) -> None:
        _require(
            request.requested_time <= approval_time <= request.expires_time,
            "rearm candidate approval is outside its single-use expiry",
        )
        _require(
            canonical_json(persisted["evidence"]) == canonical_json(evidence.payload()),
            "native evidence changed after rearm preparation",
        )
        _require(
            persisted["evidence_revision"] == store.evidence_revision(),
            "a later event, snapshot, observation, or pause invalidated the candidate",
        )
        _validate_evidence(store, request, evidence)

    store.apply_rearm_candidate(
        candidate.digest,
        approval_time=approval_time,
        run_identity=request.run_identity,
        validate=validate,
    )
