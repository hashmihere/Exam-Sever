#!/usr/bin/env sh
# Configures Linux `tc qdisc` HTB bandwidth limits + `netem` delay, jitter, and loss
# matching Section 3.2 Reference Topology Profiles.
# Usage: sh labnet/setup_tc_netem.sh [campus|hostel|mobile|clear] [iface]

set -eu

PROFILE="${1:-campus}"
IFACE="${2:-eth0}"

tc qdisc del dev "$IFACE" root 2>/dev/null || true

case "$PROFILE" in
  campus)
    # Campus lab: 50% share, 100 Mbps, 2 ms one-way delay, 0% loss
    tc qdisc add dev "$IFACE" root handle 1: htb default 10
    tc class add dev "$IFACE" parent 1: classid 1:10 htb rate 100mbit ceil 100mbit
    tc qdisc add dev "$IFACE" parent 1:10 handle 10: netem delay 2ms
    echo "[tc] Applied Campus Lab profile on $IFACE (100 Mbps, 2 ms, 0% loss)"
    ;;
  hostel)
    # Hostel/home broadband: 30% share, 10 Mbps, 15 ms one-way delay, 0.1% loss
    tc qdisc add dev "$IFACE" root handle 1: htb default 10
    tc class add dev "$IFACE" parent 1: classid 1:10 htb rate 10mbit ceil 10mbit
    tc qdisc add dev "$IFACE" parent 1:10 handle 10: netem delay 15ms loss 0.1%
    echo "[tc] Applied Hostel Broadband profile on $IFACE (10 Mbps, 15 ms, 0.1% loss)"
    ;;
  mobile)
    # Mobile data: 20% share, 2 Mbps, 60 ms +/- 20 ms jitter, 2% loss
    tc qdisc add dev "$IFACE" root handle 1: htb default 10
    tc class add dev "$IFACE" parent 1: classid 1:10 htb rate 2mbit ceil 2mbit
    tc qdisc add dev "$IFACE" parent 1:10 handle 10: netem delay 60ms 20ms distribution normal loss 2%
    echo "[tc] Applied Mobile Data profile on $IFACE (2 Mbps, 60 ms +/- 20 ms, 2% loss)"
    ;;
  clear)
    echo "[tc] Cleared qdisc rules on $IFACE"
    ;;
  *)
    echo "Unknown profile: $PROFILE (expected campus|hostel|mobile|clear)" >&2
    exit 1
    ;;
esac
