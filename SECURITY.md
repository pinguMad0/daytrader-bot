# Security policy

## Development status

This project is **v0.1.4 / pre-alpha work in progress**. It is incomplete research and execution infrastructure, not a production trading system. APIs, file formats, safeguards, and behavior may change substantially.

Only the latest public `main` branch and the most recent tagged release are reviewed. Older pre-release snapshots are not maintained.

## Current security boundary

- NinjaTrader reconciliation remains read-only. One separately approved quantity-one simulation command completed an entry, protected target exit, OCO cancellation, and exact replay. All command switches are disabled again; no production-enabled or live-order adapter is included.
- Local paper execution and deterministic fake adapters are test infrastructure, not broker evidence.
- The quote feed is loopback-only UDP. The reconciliation pipe is restricted to the current Windows user and uses bounded, cancellable I/O.
- NinjaTrader collections are not assumed to provide atomic account snapshots. Owned native snapshots use execution-derived positions while vendor position/average values remain separate audit evidence. Reconciliation failures, incomplete history, ambiguous ownership, foreign activity, and stale data must fail closed. Initial pending status cannot mask disconnect/protocol failures, and execution databases must remain directly inside the locked journal directory.
- Native replay compares original envelopes and dispositions, altered same-ID content is rejected, and ATM alignment/pause changes must remain inside the surrounding execution transaction. Pause/rearm history is append-only, and operator rearm requires fresh eligible native evidence plus exact single-use approval.
- Risk controls and execution projections are deterministic and outside model/LLM control. Command dispatch requires single-use approval plus fresh native, quote, session, exposure, identity, and risk gates in the same transaction. Live runtime keeps SQLite writes on one main thread and preserves disconnect pauses after reconnect.
- Runtime journals, execution databases, account aliases, local AddOn configuration, credentials, licensed market data, generated datasets, checkpoints, and evaluation artifacts are private local inputs and must never be committed. Model training mechanics are not evidence of a profitable edge or authorization for model-controlled dispatch.
- Dependencies and GitHub Actions are additional trust boundaries. Review updates rather than assuming upstream code is safe.

This repository does not provide a profitability guarantee, complete exchange simulation, production readiness, or a secure live-trading environment.

## Reporting a vulnerability

Use a private [GitHub Security Advisory](https://github.com/pinguMad0/daytrader-bot/security/advisories/new) for suspected vulnerabilities or accidental sensitive-data disclosure.

Do not include credentials, private account aliases, runtime journals, personal filesystem paths, or other sensitive material in public issues. Redact and rotate exposed credentials before sharing diagnostic details. Do not publicly test suspected vulnerabilities against live accounts or third-party systems.

Maintainers will review reports as project capacity permits; no response-time guarantee is offered while the project is pre-alpha.

## Documentation review

This policy is reviewed during every public publication and updated whenever supported versions, integration boundaries, security behavior, or the reporting process changes. It does not need meaningless text changes when the security model is unchanged.
