# Local market data

Raw and generated market data are local-only and ignored by Git. Only this README is intended for source control. Do not stage or publish licensed datasets, normalized partitions, checkpoints, or evaluation artifacts.

## Layout

- `raw/` — immutable vendor files, partitioned by market
- `normalized/` — generated canonical event partitions when needed
- `validation/` — generated data-quality reports

## Initial MNQ sample

- Source: [TicksStart free week](https://ticksstart.com/free-week/)
- File: `raw/mnq/mnq-mbo-2025-04-07-week.parquet`
- Coverage: 2025-04-06 through 2025-04-11 UTC
- Primary outright contract: MNQM5
- Rows: 287,311,299
- Bytes: 3,267,678,741
- SHA-256: `d00e484441a63c14d407a9a4acdc09d783b6671917f0c64992713c66465932c7`
- Schema: `ts_recv`, `ts_event`, `instrument_id`, `action`, `side`, `price`, `size`, `channel_id`, `order_id`, `flags`, `ts_in_delta`, `sequence`, `symbol`
- Price scaling: integer nanounits; divide by 1,000,000,000

Use is subject to the vendor's data license. The dataset must not be redistributed through the public mirror or uploaded to another service without a separate license and privacy review.
