"""
Lightweight Optional Monitoring Dashboard (HTML/CSS/JS) using stdlib http.server.

NOTE: All exam traffic runs strictly over custom length-prefixed TCP sockets.
This optional read-only dashboard simply renders `ServerMetrics.snapshot()` in a
browser during live demos (Deliverable D5) when `--dashboard-port` is enabled.
"""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>Online-Exam TCP Server Live Telemetry</title>
<style>
  :root { --bg: #0f172a; --card: #1e293b; --fg: #f8fafc; --muted: #94a3b8; --accent: #38bdf8; --ok: #22c55e; --warn: #f59e0b; }
  body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--fg); margin: 0; padding: 24px; }
  h1 { margin: 0 0 6px 0; font-size: 1.4rem; }
  .sub { color: var(--muted); font-size: 0.9rem; margin-bottom: 20px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 14px; margin-bottom: 20px; }
  .card { background: var(--card); border-radius: 10px; padding: 16px; border: 1px solid #334155; }
  .label { color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.05em; }
  .val { font-size: 1.7rem; font-weight: 700; margin-top: 6px; color: var(--accent); }
  table { width: 100%; border-collapse: collapse; background: var(--card); border-radius: 10px; overflow: hidden; }
  th, td { padding: 10px 14px; text-align: left; border-bottom: 1px solid #334155; font-size: 0.9rem; }
  th { color: var(--muted); font-weight: 600; background: #162032; }
</style>
</head>
<body>
  <h1>Online-Exam TCP Server — Real-Time Transport & Durability Telemetry</h1>
  <div class="sub" id="meta">Connecting to server metrics...</div>
  <div class="grid">
    <div class="card"><div class="label">Active TCP Connections</div><div class="val" id="active">0</div></div>
    <div class="card"><div class="label">Peak Connections</div><div class="val" id="peak">0</div></div>
    <div class="card"><div class="label">Total Requests</div><div class="val" id="reqs">0</div></div>
    <div class="card"><div class="label">Throughput (req/s)</div><div class="val" id="rps">0</div></div>
    <div class="card"><div class="label">Rejected / Rate-Limited</div><div class="val" id="rej">0</div></div>
    <div class="card"><div class="label">CPU / RSS Memory</div><div class="val" id="res">0% / 0 MB</div></div>
  </div>
  <table>
    <thead>
      <tr><th>Message Type</th><th>Count</th><th>Mean (ms)</th><th>p50 (ms)</th><th>p95 (ms)</th><th>p99 (ms)</th><th>Max (ms)</th></tr>
    </thead>
    <tbody id="latBody"></tbody>
  </table>
<script>
async function refresh() {
  try {
    const r = await fetch('/metrics.json');
    const d = await r.json();
    document.getElementById('meta').textContent =
      `Model: ${d.server_model} | Uptime: ${d.uptime_sec}s | Group-Commit Avg Batch: ${d.group_commit_avg_batch}`;
    document.getElementById('active').textContent = d.active_connections;
    document.getElementById('peak').textContent = d.peak_connections;
    document.getElementById('reqs').textContent = d.total_requests;
    document.getElementById('rps').textContent = d.throughput_rps;
    document.getElementById('rej').textContent = d.rejected_connections + d.rejected_requests;
    const pr = d.process_resources || {};
    document.getElementById('res').textContent = `${pr.cpu_percent ?? 0}% / ${pr.rss_mb ?? 0} MB`;
    const tbody = document.getElementById('latBody');
    tbody.innerHTML = '';
    for (const [k, v] of Object.entries(d.latency_ms || {})) {
      const tr = document.createElement('tr');
      tr.innerHTML = `<td><b>${k}</b></td><td>${v.count}</td><td>${v.mean_ms}</td><td>${v.p50_ms}</td><td>${v.p95_ms}</td><td>${v.p99_ms}</td><td>${v.max_ms}</td>`;
      tbody.appendChild(tr);
    }
  } catch (e) {}
}
setInterval(refresh, 1000);
refresh();
</script>
</body>
</html>
"""


def start_dashboard_server(
    host: str,
    port: int,
    snapshot_provider: Callable[[], dict],
) -> ThreadingHTTPServer:
    """Starts a background daemon HTTP server serving `/` and `/metrics.json`."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path.startswith("/metrics.json"):
                body = json.dumps(snapshot_provider()).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                body = DASHBOARD_HTML.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    httpd = ThreadingHTTPServer((host, port), Handler)
    t = threading.Thread(target=httpd.serve_forever, name="MetricsDashboardHTTP", daemon=True)
    t.start()
    return httpd
