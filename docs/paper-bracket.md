# Explicit local paper bracket on the live MNQ feed

This is a **local simulator test only**. `--bracket` does not send an order to NinjaTrader, a broker, a prop firm, or an exchange. Without this flag, the listener remains read-only.

## Safety properties

- A bracket must be explicitly supplied at startup.
- The bracket is attempted only once, on the first healthy quote during an open session in the active versioned CME calendar.
- A rejected bracket is not retried on subsequent ticks.
- Quantity, price-grid, bracket geometry, freshness, per-trade risk, daily risk, and duplicate-position checks remain in deterministic Python code.
- Protective stop/target processing uses the existing conservative local paper engine.
- The active calendar covers regular CME sessions and reviewed MNQ DEC26 Thanksgiving overrides. New contracts or holiday periods require a reviewed calendar update.

## 1. Review the bracket

Open `examples/live_paper_bracket.json`:

```json
{
  "client_order_id": "MNQZ6-20261123-000001",
  "symbol": "MNQ",
  "side": "buy",
  "quantity": 1,
  "stop_price": "25780.00",
  "target_price": "25900.00"
}
```

These are **illustrative prices, not a trading recommendation**. Before starting, edit the file so that:

- `symbol` is `MNQ`.
- `quantity` is `1` for the first smoke test.
- `client_order_id` is unique for your test run.
- For a long bracket, stop is below the expected entry and target is above it.
- For a short bracket, target is below the expected entry and stop is above it.
- Prices lie on MNQ's 0.25-point tick grid.
- The estimated loss is within the current deterministic per-trade risk limit.

If the market has moved beyond the bracket's valid geometry, the local engine will reject it rather than chase the price.

## 2. Restart the feed with the explicit bracket

Stop the existing listener with **Ctrl+C**, then run:

```bash
uv run python -m daytrader.ninjatrader --bracket examples/live_paper_bracket.json
```

The startup line includes `paper_bracket` with the client order ID. Keep the NinjaTrader exporter running on MNQ MAR27.

## 3. Verify entry and exit behavior

On the bracket-attempt quote, the console includes:

```text
"entry": "..."
"entry_accepted": true
"trade_date": "..."
```

If `entry_accepted` is false, inspect `runtime/ninjatrader/paper.jsonl` for the deterministic rejection reasons. The bracket will not automatically retry; review the file and restart with another explicit order ID if desired.

While a local position is open, subsequent healthy quotes can produce:

```text
"exit": "stop_loss"
```

or:

```text
"exit": "take_profit"
```

Entry, exit, commission, gross P&L, and realized P&L are recorded in `paper.jsonl`. Raw and normalized market data continue into their separate journals.

## 4. Restart and recovery behavior

Paper state is recovered from `paper.jsonl` on startup. This includes open brackets, completed fills, cash, P&L, daily locks, used order IDs, and the manual kill switch. Recovery starts feed-unhealthy and requires fresh post-recovery data before processing exits or permitting entries.

Avoid interrupting an open test when practical, but if the process stops, the next listener using the same journal directory and effective config will recover its recorded state. The startup output reports `recovered_position`, a new `run_id`, and the `config_hash`.

Do not run two listeners against one journal directory. An OS-backed writer lock rejects the second process. Use a new journal directory when changing the effective engine configuration; corrupt, missing-manifest, or config-mismatched journals fail startup rather than resetting state.

For the existing pre-manifest journal, perform one explicit migration:

```bash
uv run python -m daytrader.ninjatrader --allow-legacy-journal
```

The new run records a manifest attesting the reviewed legacy prefix. Subsequent restarts do not need the flag. Do not use this flag to bypass an unfamiliar or inconsistent journal.

Recovery covers the local simulator only. It does not prove that a future NinjaTrader order adapter is reconciled with broker-hosted orders or positions.

## 5. Manual kill switch

Engage the persistent lock at startup:

```bash
uv run python -m daytrader.ninjatrader --engage-kill-switch "operator pause"
```

New entries are rejected, but protective exits and explicit flattening remain available. Clear the lock deliberately on a later startup:

```bash
uv run python -m daytrader.ninjatrader --reset-kill-switch
```

The lock persists across restarts. These are startup controls; a running emergency control channel is not implemented yet.

## Current metadata and calendar scope

- Registered contracts: **MNQ DEC26 / MNQZ6** and **MNQ MAR27 / MNQH7**
- Last trade time: **2026-12-18 09:30 America/New_York**
- Regular schedule: **Sunday–Friday, 18:00–17:00 ET**, with the weekday **17:00–18:00 ET** maintenance break
- Evening sessions use the following calendar day's trade date
- Unknown or expired contracts are rejected
- Calendar version: `cme-equity-index-2026-11-23`
- Thanksgiving: Wednesday November 25 at 18:00 ET opens the **Friday November 27** trade date
- Thanksgiving halt: Thursday November 26 from 13:00–18:00 ET, followed by reopening for the same Friday trade date
- Early close: Friday November 27 at 13:15 ET; regular Sunday evening reopening resumes November 29 at 18:00 ET

Official references: [CME MNQ quotes and contract identifiers](https://www.cmegroup.com/markets/equities/nasdaq/micro-e-mini-nasdaq-100.html), [CME Nasdaq-100 contract specifications](https://www.cmegroup.com/markets/equities/nasdaq/e-mini-nasdaq-100.contractSpecs.html), and [CME holiday/trading hours](https://www.cmegroup.com/trading-hours.html).
