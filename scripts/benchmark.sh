#!/usr/bin/env bash
# Run the shared-queue vs per-environment queue recovery benchmark.
# Outputs: reports/queue-recovery-benchmark.{json,md}
# Usage: ./scripts/benchmark.sh [repeats] [latency-scale]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

REPEATS="${1:-${BENCH_REPEATS:-5}}"
SCALE="${2:-${BENCH_LATENCY_SCALE:-1.0}}"
STATE_ROOT="${BENCH_STATE_ROOT:-/tmp/delivery-executor/bench}"
REPORTS_DIR="${REPORTS_DIR:-$ROOT/reports}"
REPORT_NAME="${BENCH_REPORT_NAME:-queue-recovery-benchmark}"

exec python3 -m delivery_executor.cli benchmark \
  --repeats "$REPEATS" \
  --latency-scale "$SCALE" \
  --state-root "$STATE_ROOT" \
  --reports-dir "$REPORTS_DIR" \
  --report-name "$REPORT_NAME"
