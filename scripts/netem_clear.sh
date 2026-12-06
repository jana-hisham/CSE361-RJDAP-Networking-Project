#!/usr/bin/env bash
# usage: bash scripts/netem_clear.sh [interface]
tc qdisc del dev "${1:-lo}" root 2>/dev/null || true
echo "netem cleared"
