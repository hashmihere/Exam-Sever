"""Centralized configuration for all Online-Exam Server concurrency models."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

FlushPolicy = Literal["per_save_full", "wal_normal", "group_commit"]


@dataclass
class ServerConfig:
    """Tunable transport, durability, timeout, and overload-protection settings."""

    # Network & concurrency
    host: str = "127.0.0.1"
    port: int = 9000
    backlog: int = 2048
    worker_pool_size: int = 128  # Used by V2 bounded thread-pool server

    # Storage & durability (F5)
    db_path: str = str(Path(__file__).resolve().parent.parent / "data" / "exam.db")
    flush_policy: FlushPolicy = "group_commit"
    group_commit_window_ms: float = 8.0
    group_commit_max_batch: int = 128

    # Authoritative exam timer (F1)
    exam_duration_sec: float = 3600.0
    preserve_timer_across_restart: bool = True

    # TCP transport options (Section 3.4 & E3/E4/E8)
    tcp_nodelay: bool = True
    tcp_keepalive: bool = True
    keepalive_idle_sec: int = 30
    keepalive_interval_sec: int = 10
    keepalive_probes: int = 3
    so_sndbuf: int = 0  # 0 = OS kernel auto-tuning default
    so_rcvbuf: int = 0  # 0 = OS kernel auto-tuning default
    server_closes_after_request: bool = False  # Toggle in E4 to study server vs client TIME_WAIT

    # Timeouts & dead-peer / Slowloris detection (F7, E7)
    pre_auth_timeout_sec: float = 10.0
    frame_body_timeout_sec: float = 8.0
    idle_timeout_sec: float = 45.0  # 3x client 15s heartbeat interval

    # Framing guard (F2, E7)
    max_frame_bytes: int = 262_144  # 256 KiB cap prevents memory exhaustion

    # Overload & NAT-aware rate/connection limits (F8, Section 2.4, E7)
    max_connections: int = 2600
    max_inflight_requests: int = 512
    # Loose pre-login per-IP limits so a 500-seat campus NAT lab can log in together,
    # paired with strict per-session limits after authentication.
    pre_auth_max_conns_per_ip: int = 600
    pre_auth_conn_rate_per_ip: float = 250.0
    pre_auth_conn_burst_per_ip: float = 600.0
    # Strict mode toggle for E7 to demonstrate naive per-IP lockout of NAT labs
    naive_strict_per_ip_limit: int = 0  # >0 enforces naive total per-IP cap (for E7 comparison)
    max_conns_per_session: int = 2
    session_rate_per_sec: float = 12.0
    session_burst: float = 25.0

    # Observability (F9)
    metrics_log_path: str = ""
    dashboard_port: int = 0  # >0 starts lightweight live monitoring HTTP dashboard
    skip_seed_on_start: bool = False

    def to_dict(self) -> dict:
        return asdict(self)
