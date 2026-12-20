# Freshness alert: design and demonstration

## What it measures
`./run.sh watch` (in `run.sh`) checks the **age of the oldest file that has landed but is not yet loaded**.
- If no files are waiting, the age is 0. A quiet feed at night therefore does **not** raise a false alarm;
  only data that has arrived and is not loaded counts as stale.
- It sends email to the operations mailbox (Mailpit in this lab).

## Settings and why
| Setting | Value | Why |
|---|---|---|
| Threshold | 30 s | The promise to Nana is "queryable within 30 s". Normal p95 is 5.8 s and the worst healthy batch was 12.4 s (start-up), so 30 s leaves about 2.4× headroom (30 ÷ 12.4) and does not fire on a normal day. |
| Check interval | 15 s wait + about 5 s per check ≈ every 20 s (measured in the log) | Often enough to catch a stall within about a minute; each check costs one file listing. |
| Fire after | 2 checks in a row over 30 s | One slow batch must not wake someone. Worst-case detection ≈ 30 s + 2 × 20 s = 70 s after the oldest waiting file landed. |
| Clear after | 2 checks in a row under 30 s | Stops the alert flapping on and off while the job catches up. |
| Reminder | every 900 s (15 min) while firing | One email per incident, not one per check; a reminder after 15 min means nobody has acted yet. |

## Who acts first
1. **The on-call data engineer** receives the email and follows `runbook.md` (freshness alert response): check
   `./run.sh status`, then restart with `./run.sh start` if the job is down.
2. **Nana's operations team** is told if the alert is still firing at the first reminder (15 min). By then the
   scoreboard cannot be trusted for decisions until it clears.

## Demonstration (2026-12-20, Spark container 2 CPUs / 4 GB)
Feed of 6 min at the normal rate; the job was stopped on purpose with `./run.sh stop`, then restarted
about 3 min later with `./run.sh start`. Evidence: `work/02_pipeline/evidence/07_freshness_alert_log.txt`,
`work/02_pipeline/evidence/08_alert_emails.txt`, `work/02_pipeline/evidence/08_alert_inbox.png`.

| Time (UTC) | Event |
|---|---|
| 07:17:48–07:21:15 | healthy: oldest waiting file 0–12 s old |
| about 07:21:03 | job stopped (derived: the oldest waiting file was 33 s old at 07:21:36) |
| 07:21:36 | first check over 30 s (33 s); no alert yet |
| **07:21:58** | second check over 30 s (54 s) → **[FIRING] email** |
| 07:22:20–07:24:03 | still firing; up to 180 s and 60 files waiting; no repeat email (under 15 min) |
| 07:24:24 | job restarted and the backlog of 60 files was loaded: 0 s waiting |
| **07:24:43** | second check under 30 s → **[CLEARED] email** (07:24:42) |

Result: data went stale at about 07:21:03, the alert fired 55 s later, and it cleared 19 s after recovery,
with exactly 2 emails.

## Limits (not verified)
- The watcher runs on the same machine as the pipeline; if that machine stops, the watcher stops too and
  no email is sent. A check from a second machine would cover this.
- If the storefront stops sending files, nothing is waiting, so the alert stays quiet. That is an upstream outage,
  not a pipeline delay, and needs its own check on "minutes since the last file".