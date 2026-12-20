# Runbook: Kloud Kart live shopper pipeline

For the teammate on call. You do not need to know the code. Every command runs from the project
folder in **Git Bash**. Everything goes through `./run.sh`.

## 0. What the system is
- The storefront drops CSV files into the landing folder every few seconds.
- A streaming job (`jobs/stream_events.py`) checks for new files every 5 seconds and loads each batch into
  PostgreSQL in **one transaction**: raw events (`raw_events`), the live scoreboard
  (`scoreboard_minute`), quarantined lines with a reason (`quarantine`) and a per-batch record (`batches`).
- Every event has a unique ID, so loading the same file twice changes nothing.
- The job's progress (which files it has read) is in its **checkpoint**, one per run name (default `events_v1`).

## 1. Start, stop, check
| Task | Command | Healthy result |
|---|---|---|
| start everything | `docker compose up -d` then `docker compose --profile alerts up -d` | `docker compose ps`: db, spark, mailpit running |
| create or update tables (safe to repeat) | `./run.sh setup` | `applied sql/...` three times |
| start the job | `./run.sh start` | `started run 'events_v1'` |
| is it healthy? | `./run.sh status` | `job: RUNNING`; while files arrive, `idle_s` under about 10 and new batches every 5 s |
| are the numbers right? | `./run.sh check` | lines = accounted; raw_events = loaded; **differing_rows 0** |
| how fresh is it? | `./run.sh latency` | p95 well under 30 s |
| freshness alert | `./run.sh watch` (leave it running in its own terminal) | `state=ok` every 15 s |
| stop the job cleanly | `./run.sh stop` | `stopped cleanly` (the batch in progress finishes first) |
| follow the job log | `./run.sh logs` | one line per batch: `lines N = headers + loaded + ...` |

**Healthy vs stuck:**
- **Healthy:** `RUNNING`, a log line every 5 s while files arrive, `idle_s` small.
- **Stuck:** `RUNNING` but `idle_s` keeps growing **while files are waiting** (`watch` shows `waiting` above 0),
  or the log shows an error. Go to section 3.
- **Dead:** `NOT RUNNING`. Go to section 3.
- **Quiet (not a problem):** no new files arrive. `watch` shows `waiting=0`. Nothing to do.

## 2. When the freshness alert fires
**What it means:** the oldest file not yet loaded has been waiting more than 30 seconds, measured twice in a row.
You get **one** email when it fires, a reminder every 15 minutes while it lasts, and one email when it clears.
**Who acts:** the on-call data engineer.
**First steps:**
1. `./run.sh status`
2. `NOT RUNNING` → `./run.sh start`. Then follow section 3 to confirm nothing was lost.
3. `RUNNING` but batches are slow → `./run.sh logs`: look for errors or batches taking more than 20 s.
   Check the machine is not overloaded (`docker stats`).
4. The alert clears by itself (a `[CLEARED]` email) once files load within 30 s again.

## 3. Drill 1: the job died mid-batch
1. `./run.sh status`: expect `NOT RUNNING`. Note the time.
2. `./run.sh start`. Spark re-runs the unfinished batch from its checkpoint.
3. Wait until the backlog is loaded: `./run.sh status` shows `files in landing` steady and `idle_s` small.
4. Prove it: `./run.sh check`. lines = accounted, raw_events = loaded, **differing_rows 0**.
5. Reconcile against the feed: the data rows in `batches` (lines minus header lines) must equal the
   rows the generator reported writing.
6. In the job log, find the last batch before the kill and the first after the restart:
   `grep "UTC batch" jobs/logs/events_v1.log | tail -20`.

**What happened to the batch in flight:**
- **Killed before its database transaction committed:** nothing from it was saved, and the restart loads it once.
- **Killed after it committed** but before Spark noted it: the restart finds it in `batches` and skips it
  (`already committed, skipped` in the log).
- Either way nothing is lost and nothing is counted twice.

## 4. Drill 2: a change the checkpoint cannot absorb
Use this when the job's query must change in a way that cannot restart from the old checkpoint.
1. **Stop the old job cleanly:** `./run.sh stop`. **Do not delete its checkpoint** (`events_v1`):
   it is the way back if the new version fails.
2. **Change the scoreboard in the database:** add the new scoreboard table and its rebuild query in `sql/`,
   update `load_batch` so the new scoreboard is maintained in the same transaction, then `./run.sh setup`.
3. **Rebuild the new scoreboard from the raw events** for the day so far: it starts with correct history.
4. **Start the new version under a new run name, so it gets a new checkpoint:** `RUN_NAME=events_v2 ./run.sh start`.
   It re-reads every file still in the landing folder. They are all already loaded, so they come back
   as duplicates: **nothing is counted twice**. New files load normally from then on.
5. **Prove the switch-over:** `RUN_NAME=events_v2 ./run.sh check` → differing_rows 0. Compare the
   new scoreboard with a recount from the raw events (zero differing rows), and compare event counts
   before and after the switch: raw_events grows only by genuinely new events.
6. After a day of correct running, the old checkpoint can be deleted (see section 5).

## 5. When is it safe to delete a checkpoint?
| Situation | Safe? | Why |
|---|---|---|
| the job using it is **running** | **no** | it is being written; stop the job first |
| the job is stopped, and you accept that a new start re-reads every file still in landing | **yes** | all re-read events are already loaded, so they come back as duplicates; the only cost is time |
| a newer run name has been running correctly for a day (drill 2) | **yes** | the old one is no longer the way back |
| you are unsure which run name is live | **no** | check `./run.sh status` and `RUN_NAME=... ./run.sh status` first |

Deleting a checkpoint never changes the numbers; it only makes the job re-read files. Never delete the
**database volume** (`docker compose down -v`): that deletes the events themselves.

## 6. Test-only commands (never on live data)
- `./run.sh reset-test` empties every pipeline table, the checkpoint and the landing folder. Use it only to
  start an independent test. The generator repeats the same event IDs on every run, so old test files
  would look like conflicts.
- `./run.sh feed --minutes N` and `./run.sh replay` simulate the storefront and last month's re-upload.
- `./loadtest.sh` runs the load test (about 35 minutes; it resets the tables at each step).

## 7. Notes for this machine
- Landing and checkpoints are Docker volumes, not laptop folders: the Windows shared folder made new files
  visible up to 17 s late. See them with `docker compose exec spark ls /opt/kloudkart/landing`.
- Passwords live only in `.env`, never in a command or file. `psql` runs inside the db container.