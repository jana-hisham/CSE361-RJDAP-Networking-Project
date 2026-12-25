#!/usr/bin/env bash
# run_experiment.sh - Appendix B single-test reproducible experiment runner.
# Sets up optional netem impairment, runs one RJDAP test (1 server + 4 workers),
# captures pcap (when tcpdump is available), and stores raw outputs in a
# timestamp- and seed-labeled directory.
#
# Usage:
#   bash ./run_experiment.sh [scenario] [seed] [port]
# Examples:
#   bash ./run_experiment.sh baseline 43 9000
#   sudo bash ./run_experiment.sh loss10 43 9000
#   sudo bash ./run_experiment.sh delay150 43 9000
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

SCENARIO="${1:-baseline}"
SEED="${2:-43}"
PORT="${3:-9000}"
PYTHON="${PYTHON:-python3}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_DIR="$ROOT/results/single_${SCENARIO}_${STAMP}_seed${SEED}"

USE_NETEM=0
if [[ "$SCENARIO" =~ ^(loss|delay)[0-9]+$ ]]; then
  USE_NETEM=1
fi

cleanup() {
  if [[ "$USE_NETEM" -eq 1 ]]; then
    bash "$ROOT/scripts/netem_clear.sh" lo >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [[ "$USE_NETEM" -eq 1 ]]; then
  bash "$ROOT/scripts/netem_apply.sh" "$SCENARIO" lo "$PORT"
fi

echo "Running single experiment: scenario=$SCENARIO seed=$SEED port=$PORT"
echo "Output directory: $OUT_DIR"

"$PYTHON" "$ROOT/scripts/run_baseline.py" \
  --scenario "$SCENARIO" \
  --run 1 \
  --seed "$SEED" \
  --port "$PORT" \
  --pcap \
  --out-dir "$OUT_DIR"

echo "Done. Raw logs, environment metadata, and pcap saved in: $OUT_DIR"
