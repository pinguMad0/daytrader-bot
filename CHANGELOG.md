# Changelog

Notable public changes are recorded here. During `0.x` pre-alpha development, interfaces and behavior may change without backward-compatibility guarantees.

## [Unreleased]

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
