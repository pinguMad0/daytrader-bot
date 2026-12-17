# Consolidated MAR27 command fixture runbook

Status: **historical preparation; superseded by the successful reviewed fixture recorded below**. The original quantity-one simulation procedure used one journal, one baseline, one approval, and one compile before dispatch, with no retry loop. Its original price cap and command identity were not reused.

## Fixed command terms

- Instrument: **MNQ MAR27** (vendor `MNQ 03-27`)
- Action: **Buy Limit**
- Quantity: **1**
- Limit price cap: **26455.00**
- TIF: **GTC**
- ATM: **`Fixture-200T`**, with 50-point stop and target distances
- Command ID: `74e61adf51344e059367156b04ad672c`
- Approval hash: `1c9b243d0576f06767bfbeba0f66062c2ce1307458c1e20f3e01395be5785834`
- Journal: `runtime/command-mar27-final`

The cap is fixed. If the current ask is above **26455.00**, the fixture is not marketable and must not be chased.

## 1. Preflight

Require all of these before continuing:

- Flat simulation account and no working orders
- Open CME session with fresh, updating MAR27 bid/ask
- Connected order and price feeds
- Native reconciliation connected and clean
- Command AddOn switches disabled: `enabled=false`, `allow_order_routing=false`, `operator_armed=false`
- Exact command ID/hash reviewed and explicitly approved by the operator

If any condition fails, stop. Do not create another journal or approval.

## 2. Rearm only if a pause exists

A clean native baseline needs no rearm. If a prior disconnect or replay left a latched pause, run rearm **once** with the real simulation alias:

```bash
uv run python -m daytrader.ninjatrader_rpc --account YOUR_ACTUAL_SIM_ALIAS --instrument "MNQ MAR27" --journal-dir runtime/command-mar27-final --rearm --freshness-seconds 300 --rearm-ttl-seconds 300
```

Paste the fresh digest shown by that run within five minutes. Rearm clears only the pause; it does not reset the account, delete evidence, or authorize dispatch.

If rearm fails or expires, stop and review rather than generating a stream of new candidates.

## 3. Reset snapshot sequencing once

With the account flat and all command switches disabled, press **F5** once to restart the AddOn session at snapshot sequence 1. Do not compile again unless a separate failure review requires it.

## 4. Start the single-writer runtime

```bash
uv run python -m daytrader.command_runtime --account YOUR_ACTUAL_SIM_ALIAS --instrument "MNQ MAR27" --journal-dir runtime/command-mar27-final --command-id 74e61adf51344e059367156b04ad672c --approve-payload-hash 1c9b243d0576f06767bfbeba0f66062c2ce1307458c1e20f3e01395be5785834 --atm-template Fixture-200T --confirm-simulation-account --vendor-instrument "MNQ 03-27" --freshness-seconds 5
```

The runtime must independently confirm fresh native evidence and a healthy current quote before dispatch.

## 5. Arm and compile once

Only after the runtime is ready, set:

- `enabled=true`
- `allow_order_routing=true`
- `operator_armed=true`
- `atm_template=Fixture-200T`

Press **F5 once**. Do not click order buttons and do not recompile as a retry mechanism.

## 6. Required dispatch evidence

A successful fixture requires:

- Exactly one owned entry submission and one entry execution
- Buy Limit price at or below **26455.00**
- Quantity one and the exact command identity
- `Stop1` and `Target1` exactly 50 points from the actual fill
- Both children working and sharing one native OCO
- Execution-derived position and average cost matching NinjaTrader

A receipt alone is not a fill or a safety result.

## 7. Exit and teardown

Let the existing ATM exit naturally if practical. Verify a flat account and OCO sibling cancellation, then stop the runtime and return all switches to disabled.

If manual intervention is required, classify it as foreign evidence, not an owned-exit pass. Preserve all journals and approval history.

## Stop conditions

Stop immediately and review without retrying if any of these occurs:

- Ask rises above **26455.00**
- Disconnect or latched pause
- Snapshot sequence gap, native identity change, or incomplete history
- Stale/missing quote or disconnected order/price feed
- Wrong account, instrument, command hash, or approval
- Watchdog, persistence, receipt, or protocol failure
- Missing/misaligned protection, duplicate execution, or position mismatch

Do not create another journal, approval, or rearm until that failure is reviewed. The goal is one verified fixture, not repeated attempts.

## Installed follow-on result

A later separately reviewed MAR27 fixture with a fixed **26800.00** hard cap completed successfully. The command was acknowledged, one entry filled at **26777.00**, `Stop1` and `Target1` worked at **26727.00** and **26827.00** respectively with one native OCO, and the target filled to exit the position. The stop cancelled automatically, the final account was flat with two owned executions, and the latest full account audit was clean. Exact replay of native events 1–20 changed no canonical state or evidence revision. All command switches were disabled again.

This is one controlled simulation lifecycle, not a production-readiness result. The callback-order pause remains latched and was not automatically rearmed. No live order, model-controlled dispatch, short-side verification, graceful open-position restart, or broader failure-survival claim is implied.
