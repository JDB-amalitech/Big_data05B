# Kloud Kart: live shopper activity (Module 5B)

A streaming pipeline that loads Kloud Kart's shopper-event feed (CSV files dropped every few seconds)
into PostgreSQL, with a live per-category scoreboard, within 30 seconds of a file landing, and
duplicate-safe against re-uploads, retries and restarts. All numbers below were measured on the Spark
container pinned to 2 CPUs / 4 GB (driver 2 GB), on 2026-12-19/20.

- **Freshness:** landed-to-queryable p95 5.8 s on a normal 10-minute feed (`latency_report.md`).
- **Headroom:** stays within 30 s up to 1,000 events/s, which is 38 × today's 26 events/s (1,000 ÷ 26); falls behind
  by 2,500 events/s (`latency_report.md` §4, `decisions/ADR-004-is-spark-justified.md`).
- **Duplicate-safe:** a re-upload of 50 files loaded 0 extra rows; scoreboard vs recount from raw events:
  0 differences at every load-test step (ADR-002).
- **Crash-safe:** job killed with `kill -9` during a live feed, restarted with one command; totals identical to
  an uninterrupted run (`postmortem.md`).
- **Alerting:** the freshness alert fired 55 s after data went stale and cleared after recovery, with 2 emails (`freshness_alert.md`).
- **Every line accounted for:** each line is loaded, a duplicate, a conflict or quarantined with a reason
  (`data_findings.md` §4).

## Prerequisites
- Docker Desktop, Git Bash (on Windows) and Python 3 (standard library only, for the profiling scripts).
- Copy `.env.example` to `.env` and set your own values, including a generated password.
  **Never commit `.env`** (it is in `.gitignore`). No password appears in any other file.
- In `.env`, set `LANDING_DIR=spark_landing` and `CHECKPOINT_DIR=spark_checkpoints` so both folders live
  in Docker volumes: on Windows the shared folder made new files visible up to 17 s late.
- `samples/` (the simulated feed used for profiling) is not committed: it is generated data and can be
  made again with `event_generator.py` (cohort_1; the same cohort always produces the same events).

## Run it
```bash
docker compose up -d --build
docker compose --profile alerts up -d        # Mailpit, for the freshness alert 
./run.sh setup                               # tables, load function, views (safe to repeat)
./run.sh start                               # the streaming job
./run.sh feed --minutes 10                   # the storefront simulator 
./run.sh status                              # running? freshness of the last batches
./run.sh check                               # every line accounted for; scoreboard = recount from raw events
./run.sh watch                               # freshness alert, in its own terminal
./run.sh stop                                # finishes the current batch, then stops
```
After `./run.sh setup` you should see five `applied sql/00N_….sql` lines. Day-to-day operation and recovery:
`runbook.md`. Load test: `./loadtest.sh` (8 steps of 3 minutes, about 35 minutes in total).
![alt text](work/02_pipeline/evidence/08_alert_inbox.png)

## Deliverables
| Brief asks for | File |
|---|---|
| Diagnosis of the feed | `data_findings.md` |
| Streaming job and the SQL for every table | `jobs/stream_events.py`, `sql/` |
| ADRs: writing to PostgreSQL, duplicate safety, late data | `decisions/ADR-001-writing-to-postgresql.md`, `ADR-002-duplicate-safety.md`, `ADR-003-late-data.md` |
| Latency report | `latency_report.md` |
| Load test and "Is Spark justified at this volume?" | `loadtest.sh`, `work/03_loadtest/evidence/`, `decisions/ADR-004-is-spark-justified.md` |
| Freshness alert (fired and cleared) | `freshness_alert.md`, `./run.sh watch` (in `run.sh`), `work/02_pipeline/evidence/07_*`, `08_*` |
| Runbook and post-mortem | `runbook.md`, `postmortem.md` (Drill 1); Drill 2 procedure in `runbook.md` §5 |
| Memo to Nana | `memo.md` |
| Improvement beyond the brief | `IMPROVEMENT.md`, `sql/005_cart_conversion.sql`, `sql/test_cart_conversion.sql` |

## Layout
```
.env.example  .gitignore  docker-compose.yml  event_generator.py  spark/Dockerfile   (lab files)
README.md  data_findings.md  latency_report.md  freshness_alert.md  runbook.md  postmortem.md  memo.md  IMPROVEMENT.md
run.sh                     orchestrator: setup, start, stop, status, check, latency, feed, replay, watch, ...
loadtest.sh                load test in rate steps
jobs/stream_events.py      the Spark Structured Streaming job
sql/001_tables.sql         raw_events, quarantine, scoreboard_minute, products, batches, stage_rows
sql/002_load_batch.sql     load_batch(): one transaction per micro-batch
sql/003_views.sql          scoreboard_expected, scoreboard_diff, batch_latency, rebuild_scoreboard()
sql/004_finance_daily.sql  finance_daily_purchases
sql/005_cart_conversion.sql   cart_conversion_now (the improvement)
sql/test_load_batch.sql, sql/test_cart_conversion.sql   rollback tests (leave no data)
sql/reset_for_test.sql     TEST ONLY: empties the pipeline tables
decisions/                 ADR-001 … ADR-004
work/01_feed_profiling/    profile_feed.py, profile_checks2.py, evidence/
work/02_pipeline/evidence/ 01–04 clean run, replay, latency, resources; 07–08 alert log and emails;
                           09 improvement test; 10 drill 1
work/03_loadtest/evidence/ rate_<N>_generator.txt, rate_<N>_latency.txt, rate_<N>_resources.csv per step
```

## Known limits
- Measured on one laptop; each load-test step ran 3 minutes.
- The freshness watcher runs on the same machine as the job (`freshness_alert.md`, Limits).
- In Drill 1 the kill landed between two batches; the mid-batch path is covered by `sql/test_load_batch.sql` (`postmortem.md`).