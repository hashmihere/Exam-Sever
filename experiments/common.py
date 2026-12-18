"""
Shared Multi-Seed Statistical Harness, Subprocess Server Launcher & OS Telemetry (`experiments/common.py`).

Methodology compliance (Section 4.2):
- Launches the server (V1, V2, or V3) in an isolated OS subprocess so CPU%, RSS memory,
  thread count, and open file descriptors/handles belong strictly to the server process
  (zero GIL or memory contamination from the 2,000-client load generator!).
- Runs >= 5 repetitions per configuration with distinct random seeds `[101, 202, 303, 404, 505]`.
- Computes sample mean, standard deviation, and two-sided 95% confidence interval
  using Student's t-distribution critical values (for n=5, df=4, t_0.975 = 2.7764).
- Records exact host OS, Python runtime, CPU core count, RAM, and `netstat -s` TCP counters.
"""

from __future__ import annotations

import csv
import json
import math
import os
import platform
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

try:
    import psutil
except ImportError:  # pragma: no cover
    psutil = None

DEFAULT_SEEDS = [101, 202, 303, 404, 505]
RESULTS_DIR = ROOT_DIR / "results"
GRAPHS_DIR = ROOT_DIR / "graphs"

_T_CRIT_95 = {
    1: 12.706,
    2: 4.303,
    3: 3.182,
    4: 2.7764,
    5: 2.571,
    6: 2.447,
    7: 2.365,
    8: 2.306,
    9: 2.262,
    10: 2.228,
}

SERVER_SCRIPT_BY_MODEL = {
    "V1_threaded": ROOT_DIR / "server" / "server_threaded.py",
    "V2_thread_pool": ROOT_DIR / "server" / "server_pool.py",
    "V3_asyncio": ROOT_DIR / "server" / "server_async.py",
}


def pick_free_tcp_port(host: str = "127.0.0.1") -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((host, 0))
        return int(s.getsockname()[1])


class ServerSubprocess:
    """Manages an isolated server OS process and samples its real CPU%, RSS MB, and handles/FDs."""

    def __init__(
        self,
        model: str,
        db_path: str | Path,
        host: str = "127.0.0.1",
        port: int = 0,
        extra_args: list[str] | None = None,
    ) -> None:
        self.model = model
        self.script = SERVER_SCRIPT_BY_MODEL[model]
        self.db_path = str(db_path)
        self.host = host
        self.requested_port = port  # 0 lets the OS kernel atomically assign a race-free port!
        self.port = port
        self.extra_args = extra_args or []
        self.proc: subprocess.Popen | None = None
        self.ps_proc = None
        self.cpu_samples: list[float] = []
        self.rss_mb_samples: list[float] = []
        self.handle_samples: list[int] = []

    def start(self, ready_timeout_sec: float = 20.0) -> int:
        import re
        import threading

        cmd = [
            sys.executable,
            "-u",
            str(self.script),
            "--host",
            self.host,
            "--port",
            str(self.requested_port),
            "--db",
            self.db_path,
            "--skip-seed",
            *self.extra_args,
        ]
        self.proc = subprocess.Popen(
            cmd,
            cwd=str(ROOT_DIR),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        if psutil is not None:
            try:
                self.ps_proc = psutil.Process(self.proc.pid)
                self.ps_proc.cpu_percent(interval=None)
            except Exception:
                self.ps_proc = None

        ready_ev = threading.Event()
        startup_lines: list[str] = []

        def _reader() -> None:
            assert self.proc is not None and self.proc.stdout is not None
            for line in self.proc.stdout:
                startup_lines.append(line.rstrip())
                m = re.search(r"Listening on [^:]+:(\d+)", line)
                if m:
                    self.port = int(m.group(1))
                    ready_ev.set()

        t = threading.Thread(target=_reader, daemon=True)
        t.start()

        if not ready_ev.wait(timeout=ready_timeout_sec):
            rc = self.proc.poll()
            self.stop()
            details = "\n".join(startup_lines[-10:])
            raise TimeoutError(
                f"Server subprocess {self.model} failed to start within {ready_timeout_sec}s (rc={rc}): {details}"
            )
        return self.port

    def sample_resources(self) -> dict[str, float]:
        if self.ps_proc is None:
            return {"cpu_percent": 0.0, "rss_mb": 0.0, "handles_or_fds": 0.0}
        try:
            cpu = self.ps_proc.cpu_percent(interval=None)
            rss_mb = self.ps_proc.memory_info().rss / (1024 * 1024)
            if hasattr(self.ps_proc, "num_handles"):
                h = self.ps_proc.num_handles()
            elif hasattr(self.ps_proc, "num_fds"):
                h = self.ps_proc.num_fds()
            else:
                h = self.ps_proc.num_threads()
            self.cpu_samples.append(cpu)
            self.rss_mb_samples.append(rss_mb)
            self.handle_samples.append(h)
            return {"cpu_percent": round(cpu, 2), "rss_mb": round(rss_mb, 2), "handles_or_fds": float(h)}
        except Exception:
            return {"cpu_percent": 0.0, "rss_mb": 0.0, "handles_or_fds": 0.0}

    def resource_summary(self) -> dict[str, float]:
        self.sample_resources()
        return {
            "peak_cpu_percent": round(max(self.cpu_samples), 2) if self.cpu_samples else 0.0,
            "mean_cpu_percent": round(sum(self.cpu_samples) / len(self.cpu_samples), 2)
            if self.cpu_samples
            else 0.0,
            "peak_rss_mb": round(max(self.rss_mb_samples), 2) if self.rss_mb_samples else 0.0,
            "peak_handles_or_fds": int(max(self.handle_samples)) if self.handle_samples else 0,
        }

    def crash_kill(self) -> None:
        """Abruptly kills the server OS process (SIGKILL / TerminateProcess) for E5 crash test."""
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5.0)

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3.0)

    def __enter__(self) -> "ServerSubprocess":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


def mean_and_ci95(samples: list[float]) -> dict[str, float]:
    """Computes mean, sample std dev, and 95% confidence interval half-width."""
    n = len(samples)
    if n == 0:
        return {"n": 0, "mean": 0.0, "std": 0.0, "ci95": 0.0, "min": 0.0, "max": 0.0}
    mean_val = sum(samples) / n
    if n == 1:
        return {
            "n": 1,
            "mean": round(mean_val, 4),
            "std": 0.0,
            "ci95": 0.0,
            "min": round(samples[0], 4),
            "max": round(samples[0], 4),
        }
    variance = sum((x - mean_val) ** 2 for x in samples) / (n - 1)
    std_val = math.sqrt(variance)
    t_crit = _T_CRIT_95.get(n - 1, 1.96)
    ci95 = t_crit * (std_val / math.sqrt(n))
    return {
        "n": n,
        "mean": round(mean_val, 4),
        "std": round(std_val, 4),
        "ci95": round(ci95, 4),
        "min": round(min(samples), 4),
        "max": round(max(samples), 4),
    }


def collect_environment_metadata() -> dict[str, Any]:
    meta: dict[str, Any] = {
        "captured_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "platform": platform.platform(),
        "system": platform.system(),
        "release": platform.release(),
        "python_version": platform.python_version(),
        "sqlite_version": sqlite3.sqlite_version,
        "cpu_logical_cores": os.cpu_count() or 1,
    }
    if psutil is not None:
        try:
            meta["cpu_physical_cores"] = psutil.cpu_count(logical=False) or meta["cpu_logical_cores"]
            vm = psutil.virtual_memory()
            meta["total_ram_gb"] = round(vm.total / (1024 ** 3), 2)
        except Exception:
            pass
    return meta


def capture_os_tcp_statistics() -> dict[str, int]:
    counters: dict[str, int] = {}
    try:
        proc = subprocess.run(
            ["netstat", "-s"],
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        in_tcp = False
        for raw_line in proc.stdout.splitlines():
            line = raw_line.strip()
            if "TCP Statistics for IPv4" in line or line.startswith("Tcp:"):
                in_tcp = True
                continue
            if in_tcp and (line.startswith("UDP") or line.startswith("Udp:") or line.startswith("ICMP")):
                if counters:
                    break
            if not in_tcp or not line:
                continue
            if "=" in line:
                k, _, v = line.partition("=")
                v_clean = v.strip().split()[0].replace(",", "")
                if v_clean.isdigit():
                    counters[k.strip()] = int(v_clean)
            else:
                parts = line.split(None, 1)
                if len(parts) == 2 and parts[0].isdigit():
                    counters[parts[1].strip()] = int(parts[0])
    except Exception:
        pass
    return counters


def diff_tcp_statistics(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    deltas: dict[str, int] = {}
    for k, v_after in after.items():
        delta = v_after - before.get(k, v_after)
        if delta != 0:
            deltas[k] = delta
    return deltas


def run_repeated_seeds(
    seeds: list[int],
    single_seed_fn: Callable[[int], dict[str, Any]],
    metric_extractors: dict[str, Callable[[dict[str, Any]], float]],
) -> dict[str, Any]:
    raw_runs: list[dict[str, Any]] = []
    for seed in seeds:
        res = single_seed_fn(seed)
        res["seed"] = seed
        raw_runs.append(res)

    aggregated: dict[str, dict[str, float]] = {}
    for metric_name, extractor in metric_extractors.items():
        vals = [float(extractor(r)) for r in raw_runs]
        aggregated[metric_name] = mean_and_ci95(vals)

    return {
        "seeds": seeds,
        "repetitions": len(seeds),
        "aggregated": aggregated,
        "raw_runs": raw_runs,
    }


def save_experiment_output(
    exp_id: str,
    payload: dict[str, Any],
    csv_rows: list[dict[str, Any]] | None = None,
) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    json_path = RESULTS_DIR / f"{exp_id}.json"
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    if csv_rows:
        csv_path = RESULTS_DIR / f"{exp_id}_summary.csv"
        fieldnames = list(csv_rows[0].keys())
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(csv_rows)

    return json_path
