# Kloud Kart: live shopper activity (Module 5B)

A streaming pipeline that loads Kloud Kart's shopper-event feed (CSV files dropped every few seconds)
into PostgreSQL, with a live per-category scoreboard, within 30 seconds of a file landing, and
duplicate-safe against re-uploads, retries and restarts.

- **Freshness:** landed-to-queryable p95 5.8 s on a normal feed, on 2 CPUs / 4 GB (`latency_report.md`).
- **Duplicate-safe:** a re-upload of 50 files loaded 0 extra rows; scoreboard vs a recount from raw events: 0 differences (ADR-002).
- **Every line accounted for:** each line is loaded, a duplicate, a conflict or quarantined with a reason (`data_findings.md` §4).

## Prerequisites
- Docker Desktop and Python 3 (standard library only, for the profiling scripts).
- Copy `.env.example` to `.env` and set your own values, including a generated password.
  **Never commit `.env`** (it is in `.gitignore`). No password appears in any other file.
- In `.env`, `LANDING_DIR=spark_landing` and `CHECKPOINT_DIR=spark_checkpoints` keep both folders inside
  Docker volumes: on Windows the shared folder made new files visible up to 17 s late.
- Git Bash on Windows: `run.sh` sets `MSYS_NO_PATHCONV=1` itself.

## Run it
```bash
docker compose up -d --build
docker compose --profile alerts up -d        # Mailpit, for the freshness alert (inbox: http://localhost:8025)
./run.sh setup                               # tables, load function, views (safe to repeat)
./run.sh start                               # the streaming job
./run.sh feed --minutes 10                   # the storefront simulator (cohort_1)
./run.sh status                              # healthy? freshness per batch
./run.sh check                               # every line accounted for; scoreboard = recount from raw events
./run.sh watch                               # freshness alert, in its own terminal
./run.sh stop
```
Day-to-day operation and recovery: `runbook.md`. Load test: `./loadtest.sh` (about 35 minutes).

## Deliverables
| Brief asks for | File |
|---|---|
| Diagnosis of the feed | `data_findings.md` |
| Streaming job and the SQL for every table | `jobs/stream_events.py`, `sql/` |
| ADRs: writing to PostgreSQL, duplicate safety, late data | `decisions/ADR-001…003` |
| Latency report | `latency_report.md` |
| Load test and "Is Spark justified at this volume?" | `loadtest.sh`, `work/03_loadtest/`, `decisions/ADR-004-is-spark-justified.md` |
| Freshness alert | `./run.sh watch` (in `run.sh`), evidence in `work/02_pipeline/evidence/` |
| Runbook and post-mortem | `runbook.md`, `postmortem.md` |
| Memo to Nana | `memo.md` |
| Improvement beyond the brief | `IMPROVEMENT.md`, `sql/005_cart_conversion.sql` |

## Layout
```
.env.example  .gitignore  docker-compose.yml  event_generator.py  spark/Dockerfile   (lab files)
README.md  data_findings.md  latency_report.md  runbook.md  postmortem.md  memo.md  IMPROVEMENT.md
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
work/02_pipeline/evidence/ clean run, replay, latency, resources, alert
work/03_loadtest/evidence/ one set of files per rate step
```