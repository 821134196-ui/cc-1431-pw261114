#!/usr/bin/env bash
# Run the 7-act scope/isolation narrative scenario and emit reports/demo-report.json
# Usage: ./scripts/demo.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

STATE_DIR="${DEMO_STATE:-/tmp/delivery-executor/demo}"
REPORTS_DIR="${REPORTS_DIR:-$ROOT/reports}"
LATENCY_SCALE="${DEMO_LATENCY_SCALE:-0}"

exec python3 -m delivery_executor.cli demo \
  --latency-scale "$LATENCY_SCALE" \
  --state-dir "$STATE_DIR" \
  --reports-dir "$REPORTS_DIR"
