# Post-mortem: Drill 1, streaming job killed during a live feed

**Date:** 2026-12-20 · **Type:** planned drill (blameless) · **Environment:** Spark container 2 CPUs / 4 GB
(driver 2 GB), normal feed rate (26 events/s, 5 min, cohort_1).
**Evidence:** `work/02_pipeline/evidence/10_drill1.txt`, `10_drill1_generator.txt`, `10_drill1_job_log.txt`.

## Summary
The streaming job was killed without warning (`kill -9`, like a crash or power loss) while the storefront
feed kept sending files. It was detected with `./run.sh status`, restarted with one command from `runbook.md`,
and caught up in one batch. **No event was lost and none was counted twice**: the totals match an
uninterrupted run of the same feed exactly. The scoreboard was stale for about 2.5 minutes.

## Impact
- **Freshness:** the oldest file waiting during the outage reached its table 149.9 s after landing
  (`./run.sh latency`, max). That is about 2.5 min, against the 30 s target.
- **Correctness:** none. All lines accounted for; scoreboard equal to a recount from raw events.
- **Finance totals:** unaffected; they are computed from raw events, which are complete.

## Timeline (UTC)
| Time | Event | Source |
|---|---|---|
| 07:37:11.2 | Batch 41 committed (last good batch before the kill) | `batches` table |
| **07:37:13** | Job killed (`pkill -9 -f stream_events.py`, exit 0) | `10_drill1.txt` KILL |
| 07:37:13–07:39:09 | Feed keeps landing files; nothing loads them | |
| **07:38:37** | Detected: `./run.sh status` shows NOT RUNNING, 90.2 s since the last commit | DETECT |
| **07:39:09** | Recovery: `./run.sh start` (runbook §4), no other action | RECOVER |
| 07:39:33 | Batch 42 committed: the backlog of 29 files, 2,322 lines, loaded in 7.7 s | job log line 39 |
| 07:39:41 | Spark warns the catch-up batch overran the 5 s trigger (12.7 s); expected while catching up | job log line 40 |
| 07:38:38 | Generator wrote its last file (100 files, 7,896 rows in total) | `10_drill1_generator.txt` |
| **07:40:48** | Verification: every check passed | CHECK |

Durations (derived): kill → detect 84 s; detect → restart 32 s; kill → caught up 140 s (07:37:13 → 07:39:33).

## Verification
| Check | Result | Expected |
|---|---|---|
| Lines = headers + loaded + duplicates + conflicts + quarantined | 7,992 = 96 + 7,684 + 57 + 22 + 133 | equal ✓ |
| Rows in `raw_events` vs loaded count in `batches` | 7,684 = 7,684 | equal ✓ |
| Scoreboard vs recount from raw events | 0 differing rows | 0 ✓ |
| Same totals as the uninterrupted clean 5-min run (`data_findings.md` §4) | 7,992 / 7,684 / 57 / 22 / 133 | identical ✓ |
| Feed delivered | 7,896 rows in 297 s = 26.5 events/s | normal rate ✓ |

## Why recovery was safe (root cause and mechanism)
The cause was deliberate: a hard kill. Recovery needed no manual clean-up because:
1. **The checkpoint** records which files each batch read, so the restarted job carried on from batch 42
   and read every file that had landed since.
2. **Each batch loads in one PostgreSQL transaction** (`load_batch()`); a kill inside it rolls back everything.
3. **The `batches` table** records each committed batch id, so a batch Spark retries after a kill is skipped,
   not loaded twice. Leftover staging rows from a killed batch are deleted before the retry.
4. **The `event_id` primary key** rejects any event already stored.

## What went well
- Recovery was one command, as written in the runbook; no data repair, no checkpoint deletion.
- The catch-up of 29 files took one 7.7 s batch; at 26 events/s a 2-minute backlog is small.

## What went badly / limits
- **Detection was manual** (84 s after the kill). The freshness alert was not running during this drill;
  in the alert demo it fired 55 s after data went stale (`freshness_alert.md`).
- **The kill landed between batches**, 2 s after batch 41 committed and before batch 42 started. The
  "killed inside a batch" path was not exercised live; it is covered by the design above (points 2–3) and by
  `sql/test_load_batch.sql`, where a retried batch was skipped and the scoreboard did not change.

## Actions
| Action | Owner | Why |
|---|---|---|
| Run `./run.sh watch` permanently alongside the job | on-call data engineer | detect in about 1 min without a person checking |
| Repeat the drill with the kill timed inside a large catch-up batch | data engineer | exercise the mid-batch path live |
| Keep `./run.sh start` as the only first response in the runbook; never delete the checkpoint to "fix" a crash | team | deleting it is only for a planned change (Drill 2, `runbook.md` §5) |

## Drill 2
The scoreboard change that the checkpoint cannot absorb is given by the instructor on the day; the
procedure (new run name, new checkpoint, rebuild the scoreboard from raw events) is in `runbook.md` §5.