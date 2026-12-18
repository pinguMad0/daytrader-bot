# Changelog

Notable public changes are recorded here. During `0.x` pre-alpha development, interfaces and behavior may change without backward-compatibility guarantees.

## [Unreleased]

## [0.1.4] - 2026-12-17

### Added

- Add streaming MNQ market-by-order Parquet ingestion with strict schema/tick validation, Decimal normalization, queue-aware order-book reconstruction, and bounded replay. Raw and generated datasets remain private.
- Add causal packet-complete MBO features, chronological partitions, train-only normalization, a real PyTorch temporal transformer, and a small training smoke. This verifies training mechanics only and is not evidence of a profitable edge.
- Add append-only execution-gate history and atomic two-phase operator rearm with fresh native evidence, exact interactive digest approval, single-use expiry, disconnect/restart aborts, and legacy-history preservation.
- Wire deterministic native lifecycle/baseline tracking, cancellation-only freshness watchdog, and bounded interruptible reconnect backoff into the RPC listener; operating-system supervision remains unimplemented.
- Add strict quantity-one Limit-entry command/probe validation, scripted timeout/crash/duplicate failure injection, and persistent acknowledgement/UNKNOWN recovery without automatic rearm.
- Add transactional raw command-frame and exact adapter-receipt persistence, real-pipe command transport, and full-stack timeout/late-fill/acknowledgement-commit failure coverage.
- Add a separate opt-in NinjaTrader command AddOn with probe support and all routing switches disabled by default. The maintained `CreateOrder` overload compiles cleanly against installed assemblies, and a probe-only installed smoke passed without order creation, submission, or a receipt journal.
- Add an operational command supervisor with single-use command-bound approvals, atomic consumption, restart aborts, fresh native/quote/session/exposure/risk gates, and real-pipe dispatch verification. Approval alone does not enable routing.
- Integrate native reconciliation, loopback UDP quotes, and command transport in one single-writer runtime with actual session/config fencing and disconnect-pause enforcement. End-to-end tests cover one approved dispatch, wrong-hash rejection, and reconnect-without-rearm.
- Record stage-specific command AddOn transport and submit diagnostics in a private error journal without including command payloads.
- Translate command-pipe EOF into a consistent `UNKNOWN` outcome and reconnect the live runtime only for an idempotent recovery probe, without resubmission. Run order creation and ATM startup through NinjaTrader's dispatcher.
- Parse quoted canonical decimal prices correctly in the command AddOn while retaining unquoted numeric JSON compatibility, with an installed compile-and-execute regression harness.
- Complete one controlled quantity-one MAR27 simulation command with a 26800 hard cap, entry fill at 26777, fill-aligned ATM protection, target exit at 26827, automatic stop cancellation, flat clean reconciliation, and exact idempotent replay through native event 20.

## [0.1.3] - 2026-12-08

### Added

- Add short-side native ATM lifecycle coverage for `SellShort`/`BuyToCover`, fill-aligned exits, shared OCO, sibling cancellation, clean snapshot audits, and exact restart replay.
- Add long/short open-position recovery coverage with working children and a missing-child audit case that preserves projections while latching `owned_order_missing`.
- Document controlled read-only installed verification of quantity-one long ATM entries, fill-aligned children, owned stop-first and target-first executions, OCO sibling cancellation, flat recovery, listener restart, and exact original-envelope replay. An abrupt Python restart recovered genuine open-position downtime events. These limited smokes do not establish production readiness or enable routing.

### Fixed

- Reject execution databases outside the locked journal directory so separate journal locks cannot share one SQLite ledger.
- Preserve disconnect/protocol-failure pauses raised during the initial account-first pending baseline instead of allowing a later clean poll to clear them.
- Use execution-derived signed positions in owned native snapshots so delayed non-atomic vendor position changes cannot conflict with an unchanged high-water; vendor position and average-price checks remain in the separate account audit.

## [0.1.2] - 2026-12-05

### Added

- Add opt-in native ATM templates with explicit child identities/distances, entry-fill-aligned exit prices, and durable shared-OCO binding after a terms-valid filled entry; premature or unbound child callbacks fail closed.

### Fixed

- Preserve original native replay envelopes/dispositions across later ATM bindings and conflicts, reject same-ID altered terms, and handle null/empty/whitespace OCO as durable blocked evidence.
- Keep invalid ATM price alignment and pause updates inside the surrounding execution transaction so later failures cannot commit partial fills, cursors, or positions.
- Cross-check vendor order IDs in either native callback order and block conflicting execution-first/order-later bindings without mutating owned projections.
- Preserve authoritative execution exposure while pausing on limit-price violations or execution evidence from both bracket exits.
- Add native regression coverage for owned exit flattening, sibling cancellation, abnormal dual-exit fills, and exact restart replay without duplicate exposure.
- Compare execution-derived position average cost with vendor snapshots, including reduction, flat, and reversal handling, instead of accepting quantity-only agreement.

## [0.1.1] - 2026-12-04

### Added

- Add optional `vendor_instrument` reconciliation configuration so canonical journal/reconciliation identities can differ from NinjaTrader's native `Instrument.FullName`; omitting it retains the canonical-identity fallback.
- Add read-only AddOn diagnostics for native account subscription attachment, order callback receipt, instrument mismatches, and event persistence.

### Fixed

- Replace wait-handle timer disposal with handle-free disposal and a bounded callback drain, avoiding the prior `SafeHandle` teardown crash during NinjaScript compilation/reload.
- Filter native orders, executions, and positions by the configured vendor instrument while preserving the canonical instrument in journals and reconciliation.
- Run the independent secret scan before dependency installation to exclude generated artifacts, and skip the client-free pipe cleanup test correctly on non-Windows platforms.
- Validate the scan report with the setup Python rather than `uv run`, preventing project-environment creation during the scan itself.
- Restrict secret scanning to `git ls-files` so checkout metadata and generated artifacts cannot produce false findings.

## [0.1.0] - 2026-11-29

### Added

- Initial sanitized public pre-alpha infrastructure for MNQ research, deterministic replay, and local paper execution.
- Canonical contract/session handling, feed-health controls, persistent recovery safeguards, and a manual kill switch.
- Transactional SQLite execution projections and deterministic fake-adapter failure tests.
- Read-only NinjaTrader quote ingestion and account reconciliation over loopback/current-user transports.
- Durable native event replay, snapshot high-water marks, account-first audits, and blocked foreign-activity evidence.
- Public CI for Windows and Linux with lockfile installation, Ruff, pytest, synthetic replay, and independent secret scanning.
- Placeholder-only configuration, professional repository policies, and explicit privacy boundaries.

### Not included

- Production readiness, stable APIs, a trading strategy, evidence of profitable performance, broker-hosted paper orders, or live-order routing.
- Private accounts, runtime journals, research results, execution databases, and real local configuration.
