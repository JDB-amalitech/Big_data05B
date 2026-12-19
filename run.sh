#!/usr/bin/env bash
# Kloud Kart live pipeline: one entry point for start, stop, status and checks.
# Usage: ./run.sh setup | start | stop | status | check | latency | logs | rebuild-scoreboard | reset-test
# Run name (one checkpoint per name): RUN_NAME=events_v2 ./run.sh start   (default events_v1)
# No passwords here: psql runs inside the db container, using that container's own settings.
set -euo pipefail
export MSYS_NO_PATHCONV=1                       # Git Bash: keep container paths as they are
cd "$(dirname "$0")"
RUN="${RUN_NAME:-events_v1}"
LOG="checkpoints/logs/${RUN}.log"

sql() { docker compose exec -T db sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'; }
running() { [ "$(docker compose exec -T spark sh -c "ps aux | grep -c '[s]tream_events.py'")" != "0" ]; }

case "${1:-status}" in
  setup)
    for f in sql/001_tables.sql sql/002_load_batch.sql sql/003_views.sql; do sql < "$f"; echo "applied $f"; done ;;
  start)
    if running; then echo "already running"; exit 0; fi
    mkdir -p checkpoints/logs
    docker compose exec -d -e RUN_NAME="$RUN" spark sh -c \
      "spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/checkpoints/logs/${RUN}.log 2>&1"
    sleep 3; echo "started run '$RUN'; log: $LOG" ;;
  stop)
    touch "checkpoints/STOP_${RUN}"
    for i in $(seq 1 60); do running || { echo "stopped cleanly"; exit 0; }; sleep 1; done
    echo "no clean stop after 60 s: killing"; docker compose exec -T spark sh -c "pkill -f stream_events.py" || true
    rm -f "checkpoints/STOP_${RUN}" ;;
  status)
    if running; then echo "job: RUNNING (run '$RUN')"; else echo "job: NOT RUNNING"; fi
    [ -f "$LOG" ] && { echo "--- last log lines"; tail -n 3 "$LOG"; }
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
  rebuild-scoreboard)
    echo "SELECT rebuild_scoreboard();" | sql ;;
  reset-test)
    read -r -p "TEST ONLY: empty all pipeline tables, delete checkpoint '$RUN', archive landing/. Type yes: " ok
    [ "$ok" = "yes" ] || { echo "cancelled"; exit 1; }
    if running; then echo "stop the job first: ./run.sh stop"; exit 1; fi
    sql < sql/reset_for_test.sql
    rm -rf "checkpoints/${RUN}"
    if ls landing/events_*.csv >/dev/null 2>&1; then
      arch="samples/landing_archive_$(date -u +%Y%m%dT%H%M%S)"; mkdir -p "$arch"; mv landing/events_*.csv "$arch/"
      echo "landing files moved to $arch"
    fi
    echo "reset done" ;;
  *)
    echo "usage: ./run.sh setup|start|stop|status|check|latency|logs|rebuild-scoreboard|reset-test"; exit 1 ;;
esac