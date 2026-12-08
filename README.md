# daytrader-bot

[![CI](https://github.com/pinguMad0/daytrader-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/pinguMad0/daytrader-bot/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue.svg)](pyproject.toml)

Event-driven infrastructure for MNQ (Micro E-mini Nasdaq-100 futures) research, deterministic replay, local paper execution, and read-only NinjaTrader reconciliation.

> [!WARNING]
> **Development status: v0.1.3 — early pre-alpha / work in progress.** This is incomplete research and execution infrastructure, not a finished trading bot. Features and APIs are unstable and may change substantially. There is no production-readiness claim, stable interface, trading strategy, neural network, NinjaTrader order adapter, broker-hosted paper-order adapter, or live-order support. Runtime verification orders are manual only.

NinjaTrader integration is read-only. Synthetic fixtures and local paper execution are test infrastructure, not evidence of a profitable edge.

## Project status

Implemented components provide testable foundations for deterministic replay, local paper execution, and read-only reconciliation. Important capabilities remain unimplemented, including continuous production orchestration, complete downtime recovery, deliberate operator rearm, and every form of order routing. A limited installed stop-first ATM/OCO smoke does not establish general hosted-protection readiness.

See the [changelog](CHANGELOG.md), [contribution guide](CONTRIBUTING.md), and [security policy](SECURITY.md) for current conventions and boundaries.

## Features

- Canonical MNQ contract metadata, expiration checks, and reviewed CME session calendars
- Timezone-aware quotes and stale-data rejection
- Deterministic local brackets with protective stop/target handling and conservative same-quote exits
- Quantity, freshness, daily-loss, duplicate-order, feed-health, and persistent kill-switch controls
- Transactional SQLite intent, order, execution, and position projections using `Decimal` arithmetic
- Deterministic fake-adapter failure, replay, restart, overfill, and stale-snapshot tests
- Loopback-only NinjaTrader bid/ask ingestion with journals and sequence-gap detection
- Read-only account/order/execution/position snapshots over a current-user Windows named pipe
- Separate canonical and vendor instrument identities for native reconciliation filtering
- Durable native order/execution event journaling, cursor replay, and snapshot high-water marks
- Account-first audits with execution-derived position quantity/average-cost checks and persistent fail-closed handling for mismatches, foreign activity, initial transport failures, disconnects, and ambiguous state
- Journal-directory writer-lock enforcement for every execution-database path
- Conflict-checked blocked evidence that does not mutate owned order or position projections
- Bidirectional vendor order-binding checks and fail-closed limit-price/dual-exit safeguards that preserve actual exposure
- Optional native ATM templates with fill-aligned exit prices and durable shared-OCO correlation after a terms-valid filled entry
- Long/short lifecycle, open-position recovery, missing-child audit, and exact restart-replay regression coverage
- Controlled read-only installed verification of a quantity-one long ATM entry, fill-aligned children, owned stop execution, OCO sibling cancellation, flat recovery, listener restart, and exact original-envelope replay

Runtime journals, account configuration, research data, and execution databases are intentionally absent. A fresh clone contains only source, tests, synthetic examples, and placeholder configuration.

## Requirements

- Python 3.12+
- [`uv`](https://docs.astral.sh/uv/)
- Windows and NinjaTrader 8 only for the optional live-feed/named-pipe integrations
- No NinjaTrader installation or credentials are required for synthetic replay or the platform-independent tests

## Install and test

```bash
uv sync --frozen
uv run ruff check .
uv run ruff format --check .
uv run pytest
```

The complete named-pipe suite runs on Windows. Tests requiring Windows named pipes are skipped on other platforms.

Replay the explicitly synthetic long bracket:

```bash
uv run python -m daytrader examples/mnq_quotes.jsonl examples/long_bracket.json
```

Replay output is written beneath the ignored `runtime/` directory. The example quantities, prices, commissions, and results are fixtures only.

## Read-only NinjaTrader feed

Start the loopback-only listener:

```bash
uv run python -m daytrader.ninjatrader
```

Install the indicator using [the NinjaTrader setup guide](docs/ninjatrader.md). The default feed binds only to `127.0.0.1:39471` and cannot create, modify, cancel, or submit orders.

To attempt one explicit **local-only** paper bracket on the first healthy in-session quote:

```bash
uv run python -m daytrader.ninjatrader --bracket examples/live_paper_bracket.json
```

Review the illustrative prices first and follow [the paper-bracket guide](docs/paper-bracket.md). This flag still cannot send orders to NinjaTrader or a broker. Omit it to remain read-only.

## Read-only reconciliation

Follow [the reconciliation AddOn setup guide](docs/ninjatrader-reconciliation-setup.md). The placeholder AddOn configuration must be copied into your local NinjaTrader configuration directory and edited privately; real account aliases must never be committed.

The reconciliation listener supports:

- Legacy observational snapshots
- Durable native order/execution events with stable stream identities
- Cursor resume and idempotent event acknowledgements
- Native snapshot `event_high_water` values independent of poll sequences
- Persistent blocked evidence for foreign, unknown, duplicate, or terms-mismatched activity

All snapshots remain explicitly `atomic: false`. High-water reconciliation does not prove vendor-side snapshot atomicity, complete downtime history, or readiness to arm execution. Continuous orchestration, deliberate operator rearm, and order routing are not implemented.

## Runtime and privacy boundaries

The public ignore rules exclude runtime state, research, results, logs, databases, environment files, and non-example JSON/JSONL data. Do not place private configuration in this repository.

Generated runtime data can include:

- Raw and normalized quote journals
- Feed-health events and paper ledgers
- Reconciliation snapshots and native event journals
- SQLite execution projections and account observations
- Run/config manifests and recovery evidence

Keep those artifacts outside version control. No credentials, account aliases, live order routing, or broker-hosted paper orders are included in this public snapshot.

## License

Copyright (c) 2026 pinguMad0. Distributed under the [MIT License](LICENSE).
