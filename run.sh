#!/usr/bin/env bash
# Kloud Kart live pipeline: one entry point for start, stop, status and checks.
# Usage: ./run.sh setup | start | stop | status | check | latency | logs | feed [generator options]
#                 | replay | rebuild-scoreboard | reset-test
# Run name (one checkpoint per name): RUN_NAME=events_v2 ./run.sh start   (default events_v1)
# Landing and checkpoints live in Docker volumes (fast to list; see docker-compose.yml comments),
# so every file action runs inside the spark container. No passwords here.
set -euo pipefail
export MSYS_NO_PATHCONV=1                       # Git Bash: keep container paths as they are
cd "$(dirname "$0")"
RUN="${RUN_NAME:-events_v1}"
COHORT="${COHORT:-cohort_1}"
LOG="jobs/logs/${RUN}.log"                      # visible on the host through the jobs/ bind mount

sql() { docker compose exec -T db sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'; }
spark() { docker compose exec -T spark sh -c "$1"; }
running() { [ "$(spark "ps aux | grep -c '[s]tream_events.py'")" != "0" ]; }

case "${1:-status}" in
  setup)
    for f in sql/001_tables.sql sql/002_load_batch.sql sql/003_views.sql; do sql < "$f"; echo "applied $f"; done ;;
  start)
    if running; then echo "already running"; exit 0; fi
    mkdir -p jobs/logs
    docker compose exec -d -e RUN_NAME="$RUN" spark sh -c \
      "spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/jobs/logs/${RUN}.log 2>&1"
    sleep 3; echo "started run '$RUN'; log: $LOG" ;;
  stop)
    spark "touch /opt/kloudkart/checkpoints/STOP_${RUN}"
    for i in $(seq 1 60); do running || { echo "stopped cleanly"; exit 0; }; sleep 1; done
    echo "no clean stop after 60 s: killing"; spark "pkill -f stream_events.py" || true
    spark "rm -f /opt/kloudkart/checkpoints/STOP_${RUN}" ;;
  status)
    if running; then echo "job: RUNNING (run '$RUN')"; else echo "job: NOT RUNNING"; fi
    [ -f "$LOG" ] && { echo "--- last log lines"; tail -n 3 "$LOG"; }
    echo "--- files waiting in landing: $(spark 'ls /opt/kloudkart/landing | wc -l') in the folder"
    echo "--- last 5 batches (seconds from file landing to committed)"
    printf "SELECT batch_id, files, lines_read, oldest_file_s, newest_file_s, committed_at FROM batch_latency WHERE run_name = '%s' ORDER BY batch_id DESC LIMIT 5;\n" "$RUN" | sql
    echo "--- seconds since the last commit"
    echo "SELECT round(extract(epoch FROM clock_timestamp() - max(committed_at))::numeric, 1) AS idle_s FROM batches;" | sql ;;
  check)
    echo "--- every line accounted for (lines = headers + loaded + duplicates + conflicts + quarantined)"
    echo "SELECT sum(lines_read) AS lines, sum(header_lines + loaded + duplicates + conflicts + quarantined) AS accounted, sum(loaded) AS loaded, sum(duplicates) AS duplicates, sum(conflicts) AS conflicts, sum(quarantined) AS quarantined FROM batches;" | sql
    echo "--- loaded rows in raw_events vs loaded in batches"
    echo "SELECT (SELECT count(*) FROM raw_events) AS raw_events, (SELECT sum(loaded) FROM batches) AS loaded;" | sql
    echo "--- scoreboard vs recomputed from raw events (must be 0)"
    echo "SELECT count(*) AS differing_rows FROM scoreboard_diff;" | sql ;;
  latency)
    echo "--- landed -> committed per batch (oldest file in each batch), in seconds"
    printf "%s\n" \
      "SELECT 'all batches' AS scope, count(*) AS batches, round(percentile_cont(0.5) WITHIN GROUP (ORDER BY oldest_file_s)::numeric, 1) AS p50_s, round(percentile_cont(0.95) WITHIN GROUP (ORDER BY oldest_file_s)::numeric, 1) AS p95_s, max(oldest_file_s) AS max_s FROM batch_latency WHERE run_name = '$RUN'" \
      "UNION ALL SELECT 'after start-up (batch 2+)', count(*), round(percentile_cont(0.5) WITHIN GROUP (ORDER BY oldest_file_s)::numeric, 1), round(percentile_cont(0.95) WITHIN GROUP (ORDER BY oldest_file_s)::numeric, 1), max(oldest_file_s) FROM batch_latency WHERE run_name = '$RUN' AND batch_id >= 2;" \
      | sql
    echo "--- feed rate actually delivered"
    printf "%s\n" \
      "SELECT sum(lines_read - header_lines) AS event_rows, round(extract(epoch FROM max(last_landed_at) - min(first_landed_at))::numeric, 0) AS feed_seconds, round((sum(lines_read - header_lines) / nullif(extract(epoch FROM max(last_landed_at) - min(first_landed_at)), 0))::numeric, 1) AS feed_events_per_s FROM batches WHERE run_name = '$RUN';" \
      | sql ;;
  logs)
    tail -f "$LOG" ;;
  feed)       # the generator in its own short-lived container: same volume, not the job's CPUs
    shift; docker compose run --rm --no-deps spark python3 /opt/kloudkart/event_generator.py \
      --cohort "$COHORT" --out /opt/kloudkart/landing "$@" ;;
  replay)     # last month's re-upload incident
    docker compose run --rm --no-deps spark python3 /opt/kloudkart/event_generator.py \
      --replay /opt/kloudkart/landing --out /opt/kloudkart/landing ;;
  rebuild-scoreboard)
    echo "SELECT rebuild_scoreboard();" | sql ;;
  reset-test)
    read -r -p "TEST ONLY: empty all pipeline tables, delete checkpoint '$RUN' and the landed files. Type yes: " ok
    [ "$ok" = "yes" ] || { echo "cancelled"; exit 1; }
    if running; then echo "stop the job first: ./run.sh stop"; exit 1; fi
    sql < sql/reset_for_test.sql
    spark "rm -rf /opt/kloudkart/checkpoints/${RUN} && rm -f /opt/kloudkart/landing/events_*.csv"
    echo "reset done: tables empty, checkpoint removed, landing empty ($(spark 'ls /opt/kloudkart/landing | wc -l') files)" ;;
  *)
    echo "usage: ./run.sh setup|start|stop|status|check|latency|logs|feed|replay|rebuild-scoreboard|reset-test"; exit 1 ;;
esac