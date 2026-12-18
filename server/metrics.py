"""
Server-Side Observability, Counters, Latency Histograms & Structured Logs (F9).

Thread-safe collector shared by V1 (Threaded), V2 (Pool), and V3 (Asyncio) servers
so all models expose identical telemetry for graphs and the optional live dashboard.
"""

from __future__ import annotations

import json
import math
import os
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

try:
    import psutil
except ImportError:  # pragma: no cover
    psutil = None


def percentile(sorted_vals: list[float], pct: float) -> float:
    """Linear-interpolated percentile (0..100) on a pre-sorted list."""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    low = int(math.floor(rank))
    high = int(math.ceil(rank))
    if low == high:
        return sorted_vals[low]
    weight = rank - low
    return sorted_vals[low] * (1.0 - weight) + sorted_vals[high] * weight


class ServerMetrics:
    """Thread-safe observability counters and per-request latency tracker."""

    def __init__(self, server_model: str, log_path: str = "") -> None:
        self.server_model = server_model
        self.started_at = time.time()
        self._lock = threading.Lock()

        self.total_accepts = 0
        self.active_connections = 0
        self.peak_connections = 0
        self.rejected_connections = 0
        self.rejected_requests = 0
        self.timeout_disconnects = 0
        self.protocol_errors = 0
        self.inflight_requests = 0
        self.peak_inflight_requests = 0
        self.bytes_received = 0
        self.bytes_sent = 0
        self.group_commit_batches = 0
        self.group_commit_items = 0

        self.request_counts: dict[str, int] = defaultdict(int)
        self.error_counts: dict[str, int] = defaultdict(int)
        self._latencies_ms: dict[str, list[float]] = defaultdict(list)
        self._max_samples_per_type = 50_000

        self._process = psutil.Process(os.getpid()) if psutil else None
        if self._process:
            try:
                self._process.cpu_percent(interval=None)
            except Exception:
                pass

        self._log_file = None
        if log_path:
            p = Path(log_path)
            p.parent.mkdir(parents=True, exist_ok=True)
            self._log_file = open(p, "a", encoding="utf-8")

    def on_accept(self) -> None:
        with self._lock:
            self.total_accepts += 1
            self.active_connections += 1
            if self.active_connections > self.peak_connections:
                self.peak_connections = self.active_connections

    def on_disconnect(self, timed_out: bool = False) -> None:
        with self._lock:
            self.active_connections = max(0, self.active_connections - 1)
            if timed_out:
                self.timeout_disconnects += 1

    def on_connection_rejected(self, reason: str) -> None:
        with self._lock:
            self.rejected_connections += 1
            self.error_counts[f"CONN_{reason}"] += 1

    def on_request_start(self) -> None:
        with self._lock:
            self.inflight_requests += 1
            if self.inflight_requests > self.peak_inflight_requests:
                self.peak_inflight_requests = self.inflight_requests

    def on_request_end(
        self,
        req_type: str,
        latency_ms: float,
        ok: bool = True,
        error_code: str = "",
        req_bytes: int = 0,
        resp_bytes: int = 0,
    ) -> None:
        with self._lock:
            self.inflight_requests = max(0, self.inflight_requests - 1)
            self.request_counts[req_type] += 1
            self.bytes_received += req_bytes
            self.bytes_sent += resp_bytes
            if not ok:
                if error_code == "OVERLOADED" or error_code == "RATE_LIMITED":
                    self.rejected_requests += 1
                if error_code:
                    self.error_counts[error_code] += 1
            bucket = self._latencies_ms[req_type]
            if len(bucket) < self._max_samples_per_type:
                bucket.append(latency_ms)

    def on_protocol_error(self) -> None:
        with self._lock:
            self.protocol_errors += 1
            self.error_counts["PROTOCOL_ERROR"] += 1

    def on_group_commit(self, batch_size: int) -> None:
        with self._lock:
            self.group_commit_batches += 1
            self.group_commit_items += batch_size

    def snapshot(self) -> dict[str, Any]:
        """Produces a JSON-serializable telemetry snapshot including CPU, RAM, and FDs."""
        with self._lock:
            uptime = max(0.001, time.time() - self.started_at)
            total_reqs = sum(self.request_counts.values())
            lat_summary: dict[str, dict[str, float]] = {}
            for rtype, vals in self._latencies_ms.items():
                if not vals:
                    continue
                s = sorted(vals)
                lat_summary[rtype] = {
                    "count": len(s),
                    "mean_ms": round(sum(s) / len(s), 3),
                    "p50_ms": round(percentile(s, 50), 3),
                    "p95_ms": round(percentile(s, 95), 3),
                    "p99_ms": round(percentile(s, 99), 3),
                    "max_ms": round(s[-1], 3),
                }

            base = {
                "timestamp": round(time.time(), 3),
                "server_model": self.server_model,
                "uptime_sec": round(uptime, 2),
                "total_accepts": self.total_accepts,
                "active_connections": self.active_connections,
                "peak_connections": self.peak_connections,
                "rejected_connections": self.rejected_connections,
                "rejected_requests": self.rejected_requests,
                "timeout_disconnects": self.timeout_disconnects,
                "protocol_errors": self.protocol_errors,
                "inflight_requests": self.inflight_requests,
                "peak_inflight_requests": self.peak_inflight_requests,
                "total_requests": total_reqs,
                "throughput_rps": round(total_reqs / uptime, 2),
                "bytes_received": self.bytes_received,
                "bytes_sent": self.bytes_sent,
                "group_commit_batches": self.group_commit_batches,
                "group_commit_avg_batch": round(
                    self.group_commit_items / self.group_commit_batches, 2
                )
                if self.group_commit_batches
                else 0.0,
                "request_counts": dict(self.request_counts),
                "error_counts": dict(self.error_counts),
                "latency_ms": lat_summary,
            }

        # Collect OS process resource usage outside the lock
        sys_info: dict[str, Any] = {}
        if self._process:
            try:
                mem = self._process.memory_info()
                sys_info["cpu_percent"] = round(self._process.cpu_percent(interval=None), 2)
                sys_info["rss_mb"] = round(mem.rss / (1024 * 1024), 2)
                sys_info["num_threads"] = self._process.num_threads()
                if hasattr(self._process, "num_handles"):
                    sys_info["open_handles_or_fds"] = self._process.num_handles()
                elif hasattr(self._process, "num_fds"):
                    sys_info["open_handles_or_fds"] = self._process.num_fds()
            except Exception:
                pass
        base["process_resources"] = sys_info

        if self._log_file:
            try:
                self._log_file.write(json.dumps(base) + "\n")
                self._log_file.flush()
            except Exception:
                pass
        return base

    def close(self) -> None:
        with self._lock:
            if self._log_file:
                try:
                    self._log_file.close()
                except Exception:
                    pass
                self._log_file = None
