# NinjaTrader command-adapter foundation

Status: **deterministic protocol, real-pipe transport, persistent adapter evidence, and one controlled installed simulation lifecycle**. A separately approved quantity-one MAR27 Buy Limit with a 26800 hard cap was acknowledged, filled at 26777, protected by working `Stop1`/`Target1` children 50 points from the actual fill, exited at 26827, and produced automatic stop cancellation and a flat clean account. Exact replay of native events 1–20 was idempotent with no canonical-state change. All switches are disabled again. No production command supervisor, automatic retry, automatic rearm, or strategy integration exists. The reconciliation AddOn remains read-only.

## Command and recovery contract

`ninjatrader_command.py` defines a strict versioned `submit`/`probe` wire contract. Every frame binds:

- `command_id`
- immutable canonical order `payload` and its SHA-256 `payload_hash`
- exact account and canonical instrument
- positive ownership `run_epoch`

Only quantity-one Limit **entry** commands with one price cap are representable. Stop/target commands, Market orders, chasing, cancellation, flattening, and brackets require separately reviewed protocol extensions.

Receipts must exactly match command identity and epoch. Identical commands return the original receipt without another side effect. Reusing an identity with different content is a hard failure. Read-only transports and stale epochs reject submission before side effects.

1. Submission first enters `DISPATCHING`.
2. An exact valid receipt moves the command to `ACKNOWLEDGED`.
3. Transport failure or malformed acknowledgement leaves `UNKNOWN` and latches a persistent execution pause.
4. An `UNKNOWN` command cannot be submitted again. Only an idempotent receipt `probe` is permitted.
5. `NOT_FOUND` leaves the command `UNKNOWN`; it is not proof of non-acceptance and never authorizes retry.
6. Recovery resolution never clears the pause. Deliberate rearm is a separate decision.

`ScriptedInMemoryCommandTransport` covers success, malformed responses, timeout/crash before or after scripted side effects, probes, and epoch changes. Its receipts are test evidence only, never broker acknowledgements or fills.

## Persistent evidence

`PersistentNinjaTraderCommandAdapter` coordinates the wire client with `ExecutionStore`:

- Dispatch is persisted before transport I/O.
- Raw `submit`, `probe`, `probe_result`, and receipt frames are durable.
- Exact adapter receipts are bound to persisted command/order identity.
- Acknowledgement and recovery resolution update command state and receipt evidence in one SQLite transaction.
- Failures become durable `UNKNOWN` plus pause.
- Reconstructed clients can recover uncertain commands, including a wire receipt that arrived before an acknowledgement-commit failure.

Command-frame and receipt history are operational evidence, separate from deterministic replay projections. A receipt alone never projects a fill or position.

`ninjatrader_command_rpc.py` provides a separate current-user named-pipe command server with bounded frame sizes and cancellable overlapped I/O. It does not use the read-only reconciliation pipe. Pipe EOF is translated into the command transport's `UNKNOWN` outcome instead of leaking a raw exception and leaving inconsistent client state. After a submit disconnect, the live runtime creates one fresh connection solely for the idempotent receipt probe; it never reuses the broken pipe or resubmits the command. Real-pipe tests cover receipt persistence and timeout/probe recovery, including same-runtime reconnect after a lost submit response.

Full-stack deterministic tests also cover timeout where the original order filled, `NOT_FOUND` followed by a late fill, duplicate prevention, acknowledgement-commit failure, and unchanged execution exposure after reconciliation.

## Separate NinjaTrader command AddOn

`ninjatrader/DaytraderCommandAddOn.cs` is independent of the reconciliation AddOn. Its placeholder configuration has:

- `enabled: false`
- `allow_order_routing: false`
- `operator_armed: false`

With `enabled=false`, no account resolution, pipe connection, or receipt journal initialization occurs. An enabled transport can answer receipt probes while routing remains disabled. Actual order creation/submission requires both routing flags.

The installed NinjaTrader assemblies were inspected directly. The maintained order-creation call is:

```csharp
account.CreateOrder(
    instrument,
    action,
    OrderType.Limit,
    OrderEntry.Manual,
    timeInForce,
    1,
    limitPrice,
    0.0,
    string.Empty,
    orderName,
    DateTime.MaxValue,
    null);
```

The simpler overload without `OrderEntry`/`gtd` is obsolete. `Account.Submit(IEnumerable<Order>)` returns `void`, so it is not a broker acknowledgement. The AddOn persists an adapter receipt only after `Submit()` returns; native order/execution events remain authoritative for working state, fills, positions, and exposure. Canonical order prices are JSON strings produced from Python `Decimal` values; the AddOn parser accepts those quoted decimals as well as unquoted JSON numbers before validating the price cap. Order creation and `StartAtmStrategy` run together through NinjaTrader's `RandomDispatcher`, avoiding background-worker thread affinity for the account/order/ATM path.

The AddOn compiles cleanly with zero warnings against the installed `NinjaTrader.Core.dll`. An installed disabled-by-default smoke then verified `enabled=false` initialization, probe-only `NOT_FOUND` behavior with both routing flags false, and disabled teardown. Native high-water stayed at 105, the final account was flat with zero orders, and no receipt journal or order activity was created. Its local configuration, `DaytraderCommandAddOn.receipts.jsonl` receipt journal, and `DaytraderCommandAddOn.errors.jsonl` diagnostic journal are private and excluded from source control/export. Diagnostic records identify the failing transport or submit stage without including the command payload.

## Operational command supervisor

`command_supervisor.py` issues single-use, command-bound operator approvals and consumes them atomically with the dispatch transition. Pending approvals abort on restart or gate rejection. Dispatch validates the current execution pause, pending command, native observing/fresh baseline, accepted snapshot merge, exact account/instrument/session/config/epoch, simulation identity, deterministic risk capacity, flat local/vendor exposure, no working orders or unresolved commands, open CME session, and a fresh marketable price-capped Limit quote before any transport I/O.

Approval alone does not enable routing. Timeout consumes the approval and preserves `UNKNOWN`; receipt recovery remains probe-only. Fourteen gate tests cover valid dispatch, pause/expiry/identity/health/exposure/risk failures, stale or nonmarketable quotes, closed sessions, timeout recovery, restart abort, and unresolved commands. A real-pipe test verifies one approval produces one dispatch and one receipt.

## Live single-writer runtime

`command_runtime.py` integrates native reconciliation, the loopback UDP quote feed, and the command pipe. SQLite work and command dispatch remain on the main thread; UDP reception and command-pipe acceptance are support threads without SQLite access. Approval binds the actual negotiated native stream/session and exact persisted payload hash. The runtime validates quote health, current config/session, simulation identity, and deterministic quantity-one/flat risk capacity before dispatch.

End-to-end tests prove one fresh native/quote-driven dispatch, rejection of a wrong approval hash before any connection, and preserved disconnect pause blocking submission after reconnect. There is no automatic retry or rearm. Timeout recovery remains one idempotent probe.

## Remaining gates after the controlled command fixture

Preserve the successful fixture journals and its latched callback-order pause. A `Filled` order-status callback arrived before its execution evidence and latched a persistent pause even though the later execution and final account audit were clean; no automatic rearm occurred. A stale cached pre-exit snapshot also required one AddOn session reload before native events 16–20 could be replayed and the flat snapshot accepted.

Cancellation/expiry, risk-reducing commands, ATM child creation beyond the verified template path, graceful open-position restart, short-side installed behavior, NinjaTrader/network/machine failure survival, and production supervision remain separate reviewed work. No automatic reentry, blind retry, model-controlled dispatch, or production routing is authorized by this single fixture.
