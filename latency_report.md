# Latency report: landed-to-queryable

**Target:** a file's rows are queryable in PostgreSQL within **30 seconds** of the file landing.

**Measured on:** Spark container pinned to **2 CPUs / 4 GB** (driver 2 GB), PostgreSQL container,
Docker Desktop on a Windows laptop. The generator runs in its own short-lived container, so it does
not use the job's CPUs. Runs on 2026-12-19 and 2026-12-20 (UTC).

**How it is measured:** every row stores `file_landed_at` (the file's modification time, read by
Spark) and `loaded_at` (`clock_timestamp()` when the row was written, which is when it became queryable).
Per batch, `oldest_file_s` = committed time minus the landing time of the oldest file in the batch:
the worst case in that batch. Produced by `./run.sh latency` (view `batch_latency`).
p50 = half the batches were faster; p95 = 95% were faster; max = the slowest.

## 1. Results
| Run | Feed | Batches | p50 | p95 | max | Evidence |
|---|---|---|---|---|---|---|
| clean run, landing on the Windows shared folder | 5 min normal + re-upload of 50 files | 63 | 5.5 s | 7.3 s | 17.7 s (first batch, start-up) | `work/02_pipeline/evidence/02_latency_clean_run.txt` |
| run A, landing in a Docker volume | 10 min normal, 26.1 events/s | 120 | **4.4 s** | **5.8 s** | 12.4 s (start-up) | `work/02_pipeline/evidence/04_latency_normal_10min.txt` |
| run A, after start-up (batch 2+) | | 118 | **4.4 s** | **5.6 s** | **6.2 s** | same |

**Verdict: the 30-second target held** in every measured batch; the worst case after start-up was 6.2 s.

## 2. What the time is made of
- **Waiting for the next trigger:** up to 5 s (the job looks for new files every 5 seconds).
- **Processing and writing:** about 0.5–1.0 s per batch at the normal rate (job log).
- **Start-up:** the first one or two batches after the job starts take 8–9 s to process while Spark warms up.

## 3. A finding: the shared folder cost up to 17 seconds
With the landing folder on the Windows shared folder, batches that took about 1 s to process were
still committed 17.7–18.9 s after their files landed: the folder (350+ files by then) took that long
to list through Docker Desktop's share (`04_NOT_CLEAN_run_a_contaminated.txt`). Moving landing and
checkpoints into Docker volumes, as the compose file's notes suggest, brought p95 from 16.8 s down to 5.8 s.
In production the landing folder sits on the server's own disk, which behaves like the volume.
## 4. Load test: how far past today's volume does it stay fresh?

**Measured on:** Spark container pinned to 2 CPUs / 4 GB (driver 2 GB), landing folder in a Docker volume,
generator in its own container, 2026-12-20 06:20–06:53 UTC. Each step: tables and checkpoint reset,
job started, generator run for 3 minutes at the asked rate, measured 15 s after the generator finished.
Script: `loadtest.sh`; evidence: `work/03_loadtest/evidence/rate_<N>_latency.txt`, `rate_<N>_generator.txt`,
`rate_<N>_resources.csv`.

Today's normal rate is 26 events/s; the brief's tripling is 78 events/s.

| Asked (events/s) | × today | Generator achieved | Rows written | Rows processed at check | p50 (s) | p95 (s) | Max (s) | p95 after start-up (s) | Within 30 s? |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 26 | 1 | 26 | 4,718 | 4,718 | 4.3 | 6.0 | 12.2 | 5.4 | yes |
| 52 | 2 | 52 | 9,372 | 9,372 | 5.0 | 6.1 | 7.9 | 5.6 | yes |
| 78 (tripling) | 3 | 78 | 14,077 | 14,077 | 5.3 | 6.8 | 12.9 | 5.7 | yes |
| 156 | 6 | 156 | 28,138 | 28,138 | 5.4 | 6.5 | 10.1 | 5.9 | yes |
| 400 | 15 | 400 | 72,088 | 72,088 | 5.7 | 7.0 | 11.4 | 6.1 | yes |
| 1,000 | 38 | 1,000 | 180,121 | 180,121 | 7.0 | 16.5 | 23.0 | 8.9 | yes |
| 2,500 | 96 | 2,500 | 450,037 | 388,168 | 19.2 | 46.9 | 56.8 | 47.7 | **no** |
| 5,000 | 192 | 5,000 | 900,010 | 416,176 | 85.9 | 123.5 | 126.3 | 123.9 | **no** |

Latency = time from a file landing to its batch being committed in PostgreSQL, measured on the oldest
file in each batch (worst case per batch). "× today" = asked ÷ 26, rounded.

**What the table shows**
- **The generator was never the limit.** It achieved the asked rate at every step, so every step tested the pipeline.
- **The breaking point is between 1,000 and 2,500 events/s.** At 1,000 events/s the worst batch was 23.0 s.
  At 2,500 events/s the job fell behind: 15 s after the generator stopped, it had processed 388,168 of
  450,037 rows (61,869 still waiting, 13.7%). At 5,000 events/s, 483,834 rows (53.8%) were still waiting.
- **Ceiling on this machine: about 2,000–2,200 lines/s.** Derivation: lines processed ÷ (180 s feed + 15 s wait):
  392,897 ÷ 195 ≈ 2,015 lines/s at the 2,500 step, and 421,234 ÷ 195 ≈ 2,160 lines/s at the 5,000 step.
  At 5,000 events/s every batch hit the 200-file cap (25 batches × 200 = 5,000 of 11,116 files), and each took
  about 7.8 s (195 s ÷ 25). Above the ceiling, the backlog and the latency grow for as long as the surge lasts.
- **Correctness held at every step, including the overloaded ones.** Lines = headers + loaded + duplicates +
  conflicts + quarantined at all 8 steps; raw rows = loaded count; scoreboard vs recount from raw: 0 differing rows.
- **The "max" column includes start-up.** The first two batches pay the job's start-up cost (12.2 s and 12.9 s
  at 26 and 78 events/s); after start-up the p95 is 5.4–6.1 s from 26 up to 400 events/s.

**Caveat.** Each step ran for 3 minutes on one laptop. A surge above about 2,000 events/s lasting longer
than a few minutes would also stretch the catch-up time; this was not measured.

## 5. Resources used
Run A, job container: peak CPU 205.84% of 200% (Spark start-up), peak memory 1.139 GiB of 4 GiB
(`03_resources_normal.csv`; this file also holds idle samples after the run, so only its peaks are used).