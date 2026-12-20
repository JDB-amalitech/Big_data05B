#!/usr/bin/env bash
# Kloud Kart live pipeline: one entry point for start, stop, status and checks.
# Usage: ./run.sh setup | start | stop | status | check | latency | logs | feed [generator options]
#                 | replay | watch | rebuild-scoreboard | reset-test
# Run name (one checkpoint per name): RUN_NAME=events_v2 ./run.sh start   (default events_v1)
# Landing and checkpoints live in Docker volumes (fast to list; see docker-compose.yml comments),
# so every file action runs inside the spark container. No passwords here.
set -euo pipefail
export MSYS_NO_PATHCONV=1                       # Git Bash: keep container paths as they are
cd "$(dirname "$0")"
RUN="${RUN_NAME:-events_v1}"
COHORT="${COHORT:-cohort_1}"
LOG="jobs/logs/${RUN}.log"                      # visible on the host through the jobs/ bind mount

sql()  { docker compose exec -T db sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'; }
sqlv() { docker compose exec -T db sh -c 'psql -X -q -t -A -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'; }
spark() { docker compose exec -T spark sh -c "$1"; }
running() { [ "$(spark "ps aux | grep -c '[s]tream_events.py'")" != "0" ]; }
send_alert() {   # $1 subject, $2 body: email to the Mailpit container, from inside the spark container
  docker compose exec -T spark python3 - "$1" "$2" <<'PY'
import smtplib, sys
from email.message import EmailMessage
m = EmailMessage()
m["From"], m["To"], m["Subject"] = "kloudkart-pipeline@localhost", "data-oncall@localhost", sys.argv[1]
m.set_content(sys.argv[2])
with smtplib.SMTP("mailpit", 1025, timeout=10) as s:
    s.send_message(m)
PY
}

case "${1:-status}" in
  setup)
        for f in sql/001_tables.sql sql/002_load_batch.sql sql/003_views.sql \
             sql/004_finance_daily.sql sql/005_cart_conversion.sql; do
      sql < "$f"; echo "applied $f"
    done ;;
  start)
    if running; then echo "already running"; exit 0; fi
    mkdir -p jobs/logs
    docker compose exec -d -e RUN_NAME="$RUN" spark sh -c \
      "spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/jobs/logs/${RUN}.log 2>&1"
    sleep 3; echo "started run '$RUN'; log: $LOG" ;;
  stop)
    if ! running; then spark "rm -f /opt/kloudkart/checkpoints/STOP_${RUN}"; echo "not running"; exit 0; fi
    spark "touch /opt/kloudkart/checkpoints/STOP_${RUN}"
    for i in $(seq 1 60); do
      if ! running; then spark "rm -f /opt/kloudkart/checkpoints/STOP_${RUN}"; echo "stopped cleanly"; exit 0; fi
      sleep 1
    done
    echo "no clean stop after 60 s: killing"; spark "pkill -f stream_events.py" || true
    spark "rm -f /opt/kloudkart/checkpoints/STOP_${RUN}" ;;
  status)
    if running; then echo "job: RUNNING (run '$RUN')"; else echo "job: NOT RUNNING"; fi
    [ -f "$LOG" ] && { echo "--- last log lines"; tail -n 3 "$LOG"; }
    echo "--- files in landing: $(spark 'ls /opt/kloudkart/landing | wc -l')"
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
    shift
    if [ -n "${SAMPLE_FILE:-}" ]; then          # optional: record CPU/memory every 5 s, only while the feed runs
      ( while true; do docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
          | sed "s/^/$(date -u +%H:%M:%S),/"; sleep 5; done ) > "$SAMPLE_FILE" &
      sampler=$!
      trap 'kill $sampler 2>/dev/null' EXIT    # stops the sampler however the feed ends
    fi
    docker compose run --rm --no-deps spark python3 /opt/kloudkart/event_generator.py \
      --cohort "$COHORT" --out /opt/kloudkart/landing "$@"
    if [ -n "${SAMPLE_FILE:-}" ]; then sleep 10; fi    # capture the last batch after the feed ends
    ;;
  replay)     # last month's re-upload incident
    docker compose run --rm --no-deps spark python3 /opt/kloudkart/event_generator.py \
      --replay /opt/kloudkart/landing --out /opt/kloudkart/landing ;;
  watch)      # freshness alert: email when the oldest waiting file is older than the threshold
    th="${ALERT_THRESHOLD_S:-30}"; every="${ALERT_EVERY_S:-15}"; remind="${ALERT_REMIND_S:-900}"
    state=ok; over=0; under=0; last_sent=0; mkdir -p jobs/logs
    echo "freshness watch: threshold ${th}s, check every ${every}s, fire/clear after 2 checks, reminder every ${remind}s"
    while true; do
      done_upto=$(printf "SELECT coalesce(ceil(extract(epoch FROM max(last_landed_at)))::bigint, 0) FROM batches WHERE run_name = '%s';\n" "$RUN" | sqlv)
      oldest=$(spark "find /opt/kloudkart/landing -maxdepth 1 -name 'events_*.csv' -newermt @${done_upto} -printf '%T@\n' | sort -n | head -1")
      waiting=$(spark "find /opt/kloudkart/landing -maxdepth 1 -name 'events_*.csv' -newermt @${done_upto} | wc -l")
      now=$(spark "date +%s"); lag=0; [ -n "$oldest" ] && lag=$(( now - ${oldest%.*} ))
      if [ "$lag" -gt "$th" ]; then over=$((over + 1)); under=0; else under=$((under + 1)); over=0; fi
      msg="oldest waiting file: ${lag}s old (threshold ${th}s); files waiting: ${waiting}; run '${RUN}'. First step: ./run.sh status (runbook: 'Freshness alert')."
      if [ "$state" = ok ] && [ "$over" -ge 2 ]; then
        state=firing; last_sent=$now; send_alert "[FIRING] Kloud Kart scoreboard data is stale" "$msg"
      elif [ "$state" = firing ] && [ "$under" -ge 2 ]; then
        state=ok; send_alert "[CLEARED] Kloud Kart scoreboard data is fresh again" "$msg"
      elif [ "$state" = firing ] && [ $(( now - last_sent )) -ge "$remind" ]; then
        last_sent=$now; send_alert "[STILL FIRING] Kloud Kart scoreboard data is stale" "$msg"
      fi
      echo "$(date -u +%H:%M:%S) lag=${lag}s waiting=${waiting} state=${state}" | tee -a jobs/logs/freshness.log
      sleep "$every"
    done ;;
  rebuild-scoreboard)
    echo "SELECT rebuild_scoreboard();" | sql ;;
  reset-test)
    if [ "${CONFIRM:-}" = "yes" ]; then ok=yes; else
      read -r -p "TEST ONLY: empty all pipeline tables, delete checkpoint '$RUN' and the landed files. Type yes: " ok; fi
    [ "$ok" = "yes" ] || { echo "cancelled"; exit 1; }
    if running; then echo "stop the job first: ./run.sh stop"; exit 1; fi
    sql < sql/reset_for_test.sql
    spark "rm -rf /opt/kloudkart/checkpoints/${RUN} && rm -f /opt/kloudkart/landing/events_*.csv"
    echo "reset done: tables empty, checkpoint removed, landing empty ($(spark 'ls /opt/kloudkart/landing | wc -l') files)" ;;
  *)
    echo "usage: ./run.sh setup|start|stop|status|check|latency|logs|feed|replay|watch|rebuild-scoreboard|reset-test"; exit 1 ;;
esac