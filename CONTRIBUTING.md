# Contributing

Thank you for contributing. This project is **v0.1.1 / pre-alpha work in progress**, so design review is recommended before substantial changes.

## Development setup

```bash
uv sync --frozen
uv run ruff check .
uv run ruff format --check .
uv run pytest
uv run python -m daytrader examples/mnq_quotes.jsonl examples/long_bracket.json
```

Windows runs the complete named-pipe suite. Other platforms run platform-independent tests with expected Windows skips. Do not require private accounts, credentials, NinjaTrader configuration, or runtime data for ordinary tests.

## Change guidelines

- Keep changes focused and explain the problem being solved.
- Preserve deterministic risk controls and `Decimal` execution arithmetic.
- Keep timestamps timezone-aware and fail closed for unknown, stale, conflicting, or incomplete state.
- Do not present synthetic fixtures, paper returns, or backtests as evidence of a profitable edge.
- Do not add order creation, modification, cancellation, submission, or live routing without prior design review.
- Add or update deterministic tests for behavior changes.
- Update README, `SECURITY.md`, `CHANGELOG.md`, setup guides, and package metadata whenever behavior or boundaries change.
- Never include account aliases, personal paths, runtime journals, credentials, real execution data, or private research.

## Commit and pull-request notes

Use a conventional title:

```text
type(scope): concise summary
```

Common types are `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `ci`, and `security`.

Every commit needs a useful body:

```text
- Summarize behavioral changes and important safety effects.
- State how the changes were verified.
- Note documentation, compatibility, and public-export impacts.
```

Avoid vague messages such as `update`, `changes`, or `fix stuff`. Pull requests should link relevant issues, describe the smallest useful change, list verification, and identify residual risks. Review the complete diff for sensitive content before submission.

## Security reports

Do not open public issues for suspected vulnerabilities or sensitive-data leaks. Follow [SECURITY.md](SECURITY.md) and use a private GitHub Security Advisory.
