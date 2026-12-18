#!/usr/bin/env sh
# Automated Transport-Layer Evidence Collector (Section 3.1, 3.4 & 4.2)
# Captures `ss -s`, `ss -ti`, `nstat`, `/proc/net/sockstat`, `pidstat`, and `tcpdump` pcaps.
# Usage: sh labnet/capture_evidence.sh <label> <port> <duration_sec>

set -eu

LABEL="${1:-exp_run}"
PORT="${2:-9000}"
DURATION="${3:-15}"
OUTDIR="results/captures_${LABEL}"

mkdir -p "$OUTDIR"

echo "[capture] Recording baseline kernel counters into $OUTDIR ..."
sysctl net.core.somaxconn net.ipv4.tcp_max_syn_backlog net.ipv4.tcp_syncookies \
  net.ipv4.tcp_fin_timeout net.ipv4.tcp_congestion_control \
  > "$OUTDIR/sysctl_settings.txt" 2>&1 || true

nstat -rz > "$OUTDIR/nstat_before.txt" 2>&1 || netstat -s > "$OUTDIR/netstat_before.txt" 2>&1 || true
cat /proc/net/sockstat > "$OUTDIR/sockstat_before.txt" 2>&1 || true

# Optional packet capture (headers only -s 96 so pcaps stay compact and inspectable in Wireshark)
TCPDUMP_PID=""
if command -v tcpdump >/dev/null 2>&1; then
  tcpdump -i any -nn -s 96 "tcp port $PORT" -c 5000 -w "$OUTDIR/${LABEL}.pcap" >/dev/null 2>&1 &
  TCPDUMP_PID="$!"
fi

# Periodic 1-second snapshots of ss -s, ss -ti (cwnd, RTT, retrans), and pidstat
END_TS=$(( $(date +%s) + DURATION ))
SAMPLE=0
while [ "$(date +%s)" -lt "$END_TS" ]; do
  SAMPLE=$(( SAMPLE + 1 ))
  {
    echo "=== SAMPLE $SAMPLE ($(date -Iseconds)) ==="
    ss -s 2>/dev/null || true
    echo "--- Per-socket TCP info (first 30 sockets) ---"
    ss -tin "( sport = :$PORT or dport = :$PORT )" 2>/dev/null | head -n 65 || true
    cat /proc/net/sockstat 2>/dev/null || true
  } >> "$OUTDIR/ss_timeline.txt"
  sleep 1
done

if command -v pidstat >/dev/null 2>&1; then
  pidstat -u -r 1 2 > "$OUTDIR/pidstat_summary.txt" 2>&1 || true
fi

if [ -n "$TCPDUMP_PID" ]; then
  kill "$TCPDUMP_PID" 2>/dev/null || true
  wait "$TCPDUMP_PID" 2>/dev/null || true
fi

nstat -az > "$OUTDIR/nstat_after.txt" 2>&1 || netstat -s > "$OUTDIR/netstat_after.txt" 2>&1 || true
cat /proc/net/sockstat > "$OUTDIR/sockstat_after.txt" 2>&1 || true
echo "[capture] Evidence saved in $OUTDIR"
