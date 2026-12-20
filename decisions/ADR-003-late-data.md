# ADR-003: Late data

**Status:** Accepted · **Date:** 2026-12-20

## Context
Events arrive late: in the 20-minute sample, 962 events (3.05%) were 2–30 minutes late, 1 was
30 min–2 h late and 130 (0.41%) were more than 2 hours late (up to about 30 hours), measured as file
landing time minus event time. Finance needs every purchase in its day's total; the scoreboard is a
live view Nana acts on during a promotion.

## Options considered
| Option | Why not / why |
|---|---|
| Spark watermark: drop events later than X | Late purchases disappear for good. Cost: the day's purchases no longer match Finance. |
| No threshold: count every event in its minute, however late | Minutes Nana already acted on keep changing hours later. Cost: a scoreboard that rewrites the past. |
| Short threshold (2 minutes) | Leaves out 3% of events, the common "minutes late" case. Cost: the live counts run short during every promotion. |
| **Keep everything in `raw_events`; the scoreboard takes events up to 30 minutes late** | Chosen. |

## Decision
- Every valid event is stored in `raw_events` with its true event time and `lateness_s`, however late.
- An event goes on the scoreboard only if it arrived within **30 minutes** of its event time
  (`on_scoreboard`, decided once at load time, so a rebuild gives the same result).
- 30 minutes covers 99.58% of events in the sample (31,240 of 31,371 with a readable time); the 131 later
  ones (0.42%) are hours late, long after any decision on that minute.
- Finance's daily totals are taken from `raw_events`, so they include every late purchase.

## Consequences
- During a promotion, a minute's counts are final 30 minutes after it ends.
- The scoreboard total for a day can be slightly below the raw total (about 0.4% of events); the daily
  Finance view comes from `raw_events`, not from the scoreboard.
- Cost if wrong: if Nana expects the scoreboard itself to equal Finance, that gap must be explained;
  the threshold is one constant (`LATE_THRESHOLD_S`) plus a scoreboard rebuild.

## Evidence
`work/01_feed_profiling/evidence/01_profile_20min.txt` (lateness buckets); `sql/002_load_batch.sql` (`on_scoreboard`).