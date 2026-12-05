#!/usr/bin/env bash
# Full local verification: unittest suite (34 tests) + end-to-end narrative demo.
# Usage: ./run_checks.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"
PYTHON="${PYTHON:-python3}"

echo "==> [1/2] unit / integration / subprocess test suite"
"$PYTHON" -m unittest discover -s tests -t . -v

echo
echo "==> [2/2] end-to-end scope/isolation narrative demo (24 checks)"
# Runtime SQLite state lives on the local overlay (/tmp) for fsync speed;
# the measured report is written into the repository's reports/ directory.
DEMO_STATE="${DEMO_STATE:-/tmp/delivery-executor/checks-demo}"
"$PYTHON" -m delivery_executor.cli demo \
  --latency-scale "${DEMO_LATENCY_SCALE:-0}" \
  --state-dir "$DEMO_STATE" \
  --reports-dir "$ROOT/reports"

echo
echo "All checks passed."
echo "  test log  : console above"
echo "  demo report: $ROOT/reports/demo-report.json"
