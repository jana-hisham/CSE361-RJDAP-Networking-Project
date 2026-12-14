#!/usr/bin/env bash
# usage: bash scripts/netem_apply.sh loss<N>|delay<N> [interface] [server_port]
# examples:
#   sudo bash scripts/netem_apply.sh loss10 lo 9000
#   sudo bash scripts/netem_apply.sh delay150 lo 9000
set -euo pipefail

SCEN=${1:?usage: netem_apply.sh loss<N>|delay<N> [interface] [server_port]}
IF=${2:-lo}
PORT=${3:-9000}

tc qdisc del dev "$IF" root 2>/dev/null || true

case "$SCEN" in
  loss*)
    PCT="${SCEN#loss}"
    [[ "$PCT" =~ ^[0-9]+$ ]] || { echo "invalid loss scenario: $SCEN"; exit 1; }
    tc qdisc add dev "$IF" root netem loss "${PCT}%"
    ;;
  delay*)
    MS="${SCEN#delay}"
    [[ "$MS" =~ ^[0-9]+$ ]] || { echo "invalid delay scenario: $SCEN"; exit 1; }
    tc qdisc add dev "$IF" root handle 1: prio
    tc qdisc add dev "$IF" parent 1:3 handle 30: netem delay "${MS}ms"
    tc filter add dev "$IF" protocol ip parent 1:0 prio 3 u32 \
        match ip sport "$PORT" 0xffff flowid 1:3
    ;;
  *)
    echo "unknown scenario: $SCEN"
    exit 1
    ;;
esac

tc qdisc show dev "$IF"
