# ADR-002: Raw events and scoreboard counts stay duplicate-safe

**Status:** Accepted · **Date:** 2026-12-20

## Answer for Nana
**Yes, the pipeline is duplicate-safe, for raw events and scoreboard counts alike.** Every event has an
ID; the database refuses a second copy of an ID, and the scoreboard is only ever increased by the
events that were actually inserted, in the same transaction.

## Context
The feed re-sends data in five ways: identical copies inside a file (226 in the 20-minute sample),
old IDs re-used with different content (102), whole files re-uploaded under new names (last month's
outage), a batch retried after a crash, and a new checkpoint re-reading every file.

## Options considered
| Option | Why not / why |
|---|---|
| Deduplicate inside Spark with a watermark (`dropDuplicatesWithinWatermark`) | Forgets IDs after the watermark; a re-upload hours later is counted again (re-uploaded rows arrived about 9 hours late in profiling). Cost: double counting exactly when it matters. |
| Deduplicate by file name | Re-uploads arrive under **new** names. Cost: the whole afternoon twice. |
| **Primary key on `event_id`, first arrival wins, scoreboard from inserted rows only** | Chosen. |

## Decision
- `raw_events.event_id` is the primary key. Within a batch and against earlier batches:
  same content → `duplicate`; different content → `conflict` (quarantined, the first version stays).
- The scoreboard is increased from the `INSERT ... RETURNING` rows, in the same statement, so a row
  that was not inserted cannot be counted.
- A retried batch that already committed is recognised by its row in `batches` and skipped.

## Proof (real runs, 2 CPUs / 4 GB)
| Test | Result |
|---|---|
| clean run: 7,896 rows written | 7,684 loaded + 57 duplicates + 22 conflicts + 133 quarantined = 7,896 |
| re-upload of 50 files (3,952 lines) | loaded **7,684 before and after**; 3,832 duplicates + 11 conflicts + 61 quarantined + 48 headers; scoreboard vs a recount from raw events: **0 differing rows** |
| retried batch (rollback test) | `already committed: skipped`; scoreboard unchanged |

## Consequences
- A re-upload costs only processing time, never accuracy.
- A genuinely new event that reused an old ID would be quarantined as a conflict, not lost: it can be
  reviewed in `quarantine`.
- Limit: the generator repeats the same IDs on every run (same seed), so independent tests must start
  from an empty database (`./run.sh reset-test`); in production IDs are unique.

## Evidence
`work/02_pipeline/evidence/01_clean_run_5min_and_replay.txt`; `sql/test_load_batch.sql`; `data_findings.md` §4.