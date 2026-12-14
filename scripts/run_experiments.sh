#!/usr/bin/env bash
# run_experiments.sh - reproducible Phase 2 experiment suite (Part 5)
# usage: sudo bash scripts/run_experiments.sh [runs] [port] [seed]
# Runs all 4 required RJDAP scenarios (5 runs each, pcaps on runs 1-2),
# then aggregates min/median/max stats and generates plots.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

RUNS="${1:-5}"
PORT="${2:-9000}"
SEED="${3:-42}"
PCAP_RUNS="${PCAP_RUNS:-2}"
PYTHON="${PYTHON:-python3}"

if [[ -z "${SCENARIOS:-}" ]]; then
  SCEN_LIST=(baseline crash loss10 delay150)
else
  read -r -a SCEN_LIST <<< "$SCENARIOS"
fi

mkdir -p results
rm -f results/summary.csv

trap 'bash scripts/netem_clear.sh lo >/dev/null 2>&1 || true' EXIT

for SCEN in "${SCEN_LIST[@]}"; do
  echo "========================================"
  echo "Running scenario: $SCEN ($RUNS runs, port $PORT, seed base $SEED)"
  echo "========================================"
  "$PYTHON" scripts/run_scenario.py "$SCEN" \
    --runs "$RUNS" \
    --port "$PORT" \
    --seed "$SEED" \
    --pcap-runs "$PCAP_RUNS"
done

"$PYTHON" scripts/aggregate.py --results results --expected 1000
"$PYTHON" scripts/plot.py --results results
echo "All experiments, aggregation, and plots complete."
