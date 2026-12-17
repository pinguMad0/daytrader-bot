# Read-only NinjaTrader reconciliation setup

This integration exports account/order/execution/position snapshots and durable native order/execution events over a current-user Windows named pipe. It does not place, modify, cancel, submit, flatten, or acknowledge orders.

## Components

- `ninjatrader/DaytraderReconciliationAddOn.cs` — read-only NinjaTrader AddOn
- `ninjatrader/DaytraderReconciliationAddOn.example.json` — placeholder-only configuration
- `src/daytrader/ninjatrader_rpc.py` — validation, journals, native replay, durable acknowledgements, and listener CLI
- `src/daytrader/account_reconciliation.py` — account-first comparison and persistent mismatch pauses
- `src/daytrader/execution_store.py` — transactional execution projections and separate account observations

Use a dedicated simulation account and an exact futures expiry such as `MNQ MAR27`. Do not use a continuous symbol or a live account for experimental changes.

## Install the AddOn

1. Open **NinjaTrader Control Center → New → NinjaScript Editor**.
2. Under **AddOns**, create an AddOn named exactly `DaytraderReconciliationAddOn`.
3. Replace the generated code with `ninjatrader/DaytraderReconciliationAddOn.cs`.
4. Save and compile with **F5**.
5. Copy `DaytraderReconciliationAddOn.example.json` into your local NinjaTrader `bin/Custom/AddOns` directory as `DaytraderReconciliationAddOn.json`.
6. Edit only that local copy:
   - `account`: exact dedicated simulation alias
   - `instrument`: canonical project identity used by the listener and journals, such as `MNQ MAR27`
   - `vendor_instrument`: NinjaTrader's exact native `Instrument.FullName`, such as `MNQ 03-27`; native orders, executions, and positions are filtered by this value, and it defaults to `instrument` when omitted
   - `pipe_name`: `daytrader-reconcile`
   - `snapshot_milliseconds`: `1000`

The real JSON file is private local configuration and is intentionally ignored. The AddOn initializes in `State.Active` and has no settings tab.

## Start the listener

From the repository root:

```bash
uv run python -m daytrader.ninjatrader_rpc --account YOUR_SIM_ACCOUNT --instrument "MNQ DEC26" --count 0
```

Use the same private account alias as the local AddOn configuration. `--count 1` exits after one newly accepted snapshot; `--count 0` runs until Ctrl+C. Only one listener may use a journal directory at a time.

The default runtime location is `runtime/reconciliation/`, including its SQLite execution database and derived journals. An explicit `--execution-db` must resolve directly inside `--journal-dir`; external paths are rejected so every database writer remains under the same journal lock scope. Keep this directory out of version control.

## Native journal and replay

The AddOn creates `DaytraderReconciliationAddOn.events.jsonl` beside its private configuration. The stream header binds a stable stream identity to the configured account and instrument. Event records are integrity-protected and flushed before becoming visible to replay or snapshot watermarks.

Do not delete, edit, or copy that journal between accounts. Corruption, a torn tail, an identity change, or incomplete replay history must stop native initialization/replay rather than silently starting a replacement stream.

The listener hello advertises the durable event cursor. The AddOn replays from that cursor plus one and retransmits exact immutable event frames after uncertainty. Python commits each event before returning `event_ack`.

## Snapshot and audit semantics

Legacy snapshot polling remains supported for observational use. Native snapshots additionally contain:

- `stream_id`
- `event_high_water`, independent of the snapshot poll `sequence`
- `atomic: false`

A snapshot cannot advance beyond processed native event history. Stale snapshots cannot roll back newer execution evidence. A high-water mark is a merge boundary, not proof of transactionally consistent NinjaTrader account collections. Owned native snapshots use the execution-derived local signed position; non-atomic vendor position and average-price values are checked only by the separate full-account audit and cannot redefine an owned watermark.

Blank, unknown, foreign, duplicate, or terms-mismatched activity is committed as blocked evidence without changing owned projections. The full unfiltered account snapshot still undergoes audit and can produce `foreign_order`, `foreign_execution`, ownership, terms, position, feed, or reset mismatch reasons.

Optional native ATM templates persist fill-aligned exit terms and bind one shared OCO only after a terms-valid filled entry. Premature children, unbound child executions, and conflicting sibling OCO values fail closed. Synthetic long/short lifecycle and open-position recovery coverage remains necessary, and missing working children must still fail the full account audit. Limited installed smokes have verified quantity-one long stop-first and target-first lifecycles, OCO sibling cancellation, flat recovery, abrupt Python open-position restart, and exact original-envelope replay. These results are not general production, graceful-restart, short-side, or failure-survival claims.

A clean initial observation can release only the initial account-first pending gate. Disconnect, mismatch, protocol-failure, and other persistent pauses do not clear automatically. No automatic rearm is implemented.

## Orchestration and rearm boundary

The continuous listener retries ordinary pipe EOF after bounded interruptible backoff; fatal validation, persistence, identity, gap, and unexpected failures terminate instead of entering blind reconnect loops. A cancellation-only watchdog enforces the native freshness deadline. Restarting only Python retains the AddOn session and continuous poll sequence. AddOn reload creates a new session whose poll sequence restarts at 1 and requires a separate reviewed journal procedure. Operating-system service supervision and complete downtime history remain unimplemented.

`--rearm` is an explicit one-shot workflow, not a routine recovery command. The first eligible new native poll prepares a candidate and requires exact interactive digest approval. Eligibility requires an accepted high-water merge, clean full-account audit, flat position/no working orders, complete contiguous native history, no unresolved commands, matching identities/config, and fresh connected evidence. The default expiry is 30 seconds; `--rearm-ttl-seconds` allows an explicit maximum of 300 seconds, with matching transport freshness and extra caution because no later evidence is processed while approval is pending. Wrong approval, disconnect, interruption, or later evidence aborts the candidate without clearing the pause. A clean poll, new journal, reconnect, run-epoch change, or recovered command receipt is not rearm; never edit pause state manually.

## Current limitations

- `Account.Executions` is current-session only; arbitrary historical execution recovery is not provided.
- Installed verification is limited to observed callback orderings, stable execution IDs in the tested fixtures, quantity-one long stop-first/target-first OCO lifecycles, and abrupt Python open-position recovery. Additional callback/order variations, controlled graceful open-position restart, short-side behavior, timestamp behavior, NinjaTrader/network/machine failure survival, and snapshot consistency require separate verification before reliance.
- Nonzero or unexplained exposure must remain blocked rather than becoming an automatic baseline.
- Continuous orchestration, deliberate operator rearm, complete downtime history, and all order routing remain unimplemented.
- Synthetic, real-pipe, and limited installed fixtures do not prove production readiness or a profitable edge.
