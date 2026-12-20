# ADR-004: Is Spark justified at this volume?

**Status:** Accepted
**Date:** 2026-12-20

## Context
The feed is about 26 events/s today; the brief asks about tripling (78 events/s) and flash sales.
The target is landed-to-queryable within 30 s. All numbers below are on the Spark container pinned to
2 CPUs / 4 GB (driver 2 GB); evidence in `latency_report.md` §4 and `work/03_loadtest/evidence/`.

What the pipeline does per 5-second trigger at these rates (derivation: rate × 5 s):
- today: 26 × 5 = 130 rows, about 2 files;
- tripling: 78 × 5 = 390 rows, about 5 files.

Most of the work (catalogue lookup, duplicate checks, scoreboard update) already runs inside PostgreSQL in
`load_batch()` (`sql/002_load_batch.sql`). Spark lists new files, parses the CSV text and stages the rows.

## Options
**A. Simpler design: a small Python process polling every 5 s.** It lists new files, records each one in a
table of processed files, parses them with the standard library and calls the same `load_batch()`.
- At 26 and 78 events/s it would handle a few hundred rows per cycle, which is well within one process.
  *Not measured: this option was not built; the judgement rests on the row counts above.*
- Duplicate safety would come from the same primary key and the same function; the file list replaces the Spark checkpoint.
- Costs: about 150 lines of our own code for file tracking, retries and stop/start, which Spark gives us ready-made.

**B. Spark Structured Streaming (built).**
- Buys: a checkpoint that records exactly which files each batch read, so a killed job resumes without loss
  (drill 1); batch ids that make loading idempotent (ADR-002); reading many files in parallel; a direct path
  to a message stream (Kafka) if the feed moves off files; and the ability to grow by adding CPUs or machines.
- Costs: a 2 CPU / 4 GB container reserved for about 130 rows every 5 s; JVM start-up (the first batches
  take 12–18 s instead of about 5 s); a larger image to pin and patch; checkpoint rules the team must learn
  (`runbook.md` §6, drill 2).

## Evidence from the load test
| Rate (events/s) | × today | p95 landed→committed (s) | Within 30 s? |
|---:|---:|---:|:--|
| 26 | 1 | 6.0 | yes |
| 78 (tripling) | 3 | 6.8 | yes |
| 400 | 15 | 7.0 | yes |
| 1,000 | 38 | 16.5 | yes |
| 2,500 | 96 | 46.9 | no |

Ceiling on 2 CPUs / 4 GB: about 2,000–2,200 lines/s (derivation in `latency_report.md` §4).

## Where the answer flips
- **Below about 1,000 events/s** (up to 38 × today), both designs fit on one small machine, and Spark's
  scale is unused. Today and at tripling, we are 13–38 times below that.
- **Above about 2,000 events/s sustained** (about 77 × today), one process on 2 CPUs cannot keep up.
  The fix is more CPUs or more machines, and that is where Spark earns its cost, because it spreads the
  work without code changes; a hand-written poller would need to be redesigned.
- **Also flips** if the feed moves from files to a message stream, or if the same job must also feed the
  analytics lake: Spark already speaks both.

## Decision
At today's volume and at tripling, **Spark is not justified by volume**: a simpler polling process
calling the same PostgreSQL function would meet the 30 s target with room to spare. We keep the Spark job
for this delivery because it is built, measured and drilled, and its checkpoint and batch ids are what make
recovery and duplicate safety proven rather than assumed. **Recommendation:** if growth stays below
about 1,000 events/s for the planning horizon, a rebuild on the simpler design is the right size for
production; revisit at a sustained 1,000 events/s or a move to a message stream.

## Consequences
- Running cost stays higher than needed today (a reserved 2 CPU / 4 GB container).
- The team keeps a working recovery path (`runbook.md`) and the option to grow about 77 × before
  redesigning (2,000 ÷ 26 ≈ 77).
- The simpler design's capacity is an estimate, not a measurement; it is listed in the memo as not verified.