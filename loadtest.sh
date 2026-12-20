#!/usr/bin/env bash
# Load test: drive the feed at increasing rates and measure landed-to-queryable at each step.
# Each step: clean tables and checkpoint, start the job, wait for it to be ready, run the feed for
# STEP_MINUTES at the asked rate (CPU/memory sampled), then record latency and the reconciliation.
# Rates: today's measured 26 events/s, flash sale (2x), tripling (3x), tripling + flash (6x), then beyond.
set -euo pipefail
cd "$(dirname "$0")"
OUT=work/03_loadtest/evidence
STEP_MINUTES="${STEP_MINUTES:-3}"
RATES="${RATES:-26 52 78 156 400 1000 2500 5000}"
mkdir -p "$OUT"
for r in $RATES; do
  echo "=== step: asked $r events/s, $STEP_MINUTES min ($(date -u +%H:%M:%S) UTC)"
  ./run.sh stop >/dev/null 2>&1 || true
  CONFIRM=yes ./run.sh reset-test
  ./run.sh start
  sleep 20                                            # let Spark finish starting before the feed
  SAMPLE_FILE="$OUT/rate_${r}_resources.csv" ./run.sh feed --rate "$r" --minutes "$STEP_MINUTES" \
    2>&1 | tee "$OUT/rate_${r}_generator.txt"
  sleep 15                                            # let the last files load
  { echo "Measured on: Spark container 2 CPUs / 4 GB (driver 2 GB); landing in a Docker volume; generator in a separate container"
    echo "Step: asked $r events/s for $STEP_MINUTES min, $(date -u +%Y-%m-%d) UTC"
    grep -h "achieved" "$OUT/rate_${r}_generator.txt" || true
    ./run.sh latency; ./run.sh check; } | tee "$OUT/rate_${r}_latency.txt"
done
./run.sh stop
echo "load test done: $OUT"