# ADR-001: How the pipeline writes to PostgreSQL

**Status:** Accepted · **Date:** 2026-12-20

## Context
PostgreSQL is the analytics database and is not changing. Each micro-batch (every 5 s) must land raw
events, quarantined lines and scoreboard counts so that a crash, a retry or a re-upload can never
leave the tables half-written or counted twice, and rows must be queryable within 30 s.

## Options considered
| Option | Why not / why |
|---|---|
| Spark's JDBC writer straight into `raw_events` | It can only append: a duplicate `event_id` either fails the whole batch or, without a key, is stored twice. No way to update the scoreboard in the same transaction. Cost if chosen: double counting on every re-upload. |
| Row-by-row upserts from Spark workers | One round trip per row, and a crash commits part of a batch. Cost: partial batches, slow under load. |
| Spark stateful aggregation for the scoreboard (output mode update) | The counts live in the checkpoint; duplicates can only be dropped within a watermark, so a re-upload hours later is counted again; a checkpoint change loses the state. Cost: the exact failure Nana fears. |
| **Stage, then one database function per batch** | Chosen. |

## Decision
- Spark writes each parsed micro-batch into `stage_rows` (an UNLOGGED table: fast, and safe to lose,
  because a retry refills it), using batched inserts (`reWriteBatchedInserts=true`).
- Spark then calls `load_batch(run, batch, late_threshold)` (`sql/002_load_batch.sql`). In **one
  transaction** it learns the catalogue, resolves category and price, decides each line's outcome,
  inserts new events, adds **only the inserted rows** to the scoreboard, stores every other line in
  `quarantine` with its reason, records the batch in `batches`, and empties the staging rows.
- The row in `batches` is the commit marker: a batch Spark re-runs after a crash is skipped.
- Credentials come only from the environment (`.env`); `psql` runs inside the database container.

## Consequences
- All-or-nothing per batch: tested by a rollback test (`sql/test_load_batch.sql`) and on real runs.
- PostgreSQL does the deduplication work, so its speed is part of the throughput limit (see the load test).
- One writer at a time per run name; a second job on the same run name is not supported.
- The scoreboard can always be rebuilt from `raw_events` (`./run.sh rebuild-scoreboard`).

## Evidence
`sql/test_load_batch.sql` output; `work/02_pipeline/evidence/01_clean_run_5min_and_replay.txt`, `04_latency_normal_10min.txt`.