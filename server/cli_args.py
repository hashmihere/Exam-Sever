"""Shared CLI argument parser for V1, V2, and V3 server entrypoints."""

from __future__ import annotations

import argparse

from server.config import ServerConfig


def parse_server_args(description: str, argv: list[str] | None = None) -> ServerConfig:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--host", default="127.0.0.1", help="Bind IP address")
    parser.add_argument("--port", type=int, default=9000, help="TCP listen port")
    parser.add_argument("--backlog", type=int, default=2048, help="TCP listen() backlog")
    parser.add_argument("--pool-size", type=int, default=128, help="Worker count for V2 pool server")
    parser.add_argument("--db", default=ServerConfig.db_path, help="SQLite WAL database path")
    parser.add_argument(
        "--flush-policy",
        choices=["per_save_full", "wal_normal", "group_commit"],
        default="group_commit",
        help="Durability commit policy (F5)",
    )
    parser.add_argument("--group-window-ms", type=float, default=8.0, help="Group commit window (ms)")
    parser.add_argument("--exam-duration", type=float, default=3600.0, help="Exam duration (seconds)")
    parser.add_argument("--no-nodelay", action="store_true", help="Disable TCP_NODELAY (enable Nagle)")
    parser.add_argument("--no-keepalive", action="store_true", help="Disable SO_KEEPALIVE")
    parser.add_argument("--sndbuf", type=int, default=0, help="SO_SNDBUF bytes (0 = kernel default)")
    parser.add_argument("--rcvbuf", type=int, default=0, help="SO_RCVBUF bytes (0 = kernel default)")
    parser.add_argument(
        "--server-closes",
        action="store_true",
        help="Close TCP socket from server side after request (E4 TIME_WAIT experiment)",
    )
    parser.add_argument("--idle-timeout", type=float, default=45.0, help="Authenticated idle timeout (s)")
    parser.add_argument("--pre-auth-timeout", type=float, default=10.0, help="Pre-login timeout (s)")
    parser.add_argument("--body-timeout", type=float, default=8.0, help="Frame body read timeout (s)")
    parser.add_argument("--max-connections", type=int, default=2600, help="Global max active connections")
    parser.add_argument("--max-inflight", type=int, default=512, help="Global max in-flight requests")
    parser.add_argument(
        "--pre-auth-ip-max",
        type=int,
        default=600,
        help="Max concurrent unauthenticated connections per IP (NAT-friendly)",
    )
    parser.add_argument(
        "--naive-ip-limit",
        type=int,
        default=0,
        help="If >0, enforce naive total per-IP cap (E7 NAT lockout demonstration)",
    )
    parser.add_argument("--metrics-log", default="", help="Optional JSONL telemetry output file")
    parser.add_argument("--dashboard-port", type=int, default=0, help="Optional live HTML dashboard port")
    parser.add_argument("--skip-seed", action="store_true", help="Skip DB seeding if caller pre-seeded DB")

    args = parser.parse_args(argv)
    return ServerConfig(
        host=args.host,
        port=args.port,
        backlog=args.backlog,
        worker_pool_size=args.pool_size,
        db_path=args.db,
        flush_policy=args.flush_policy,
        group_commit_window_ms=args.group_window_ms,
        exam_duration_sec=args.exam_duration,
        tcp_nodelay=not args.no_nodelay,
        tcp_keepalive=not args.no_keepalive,
        so_sndbuf=args.sndbuf,
        so_rcvbuf=args.rcvbuf,
        server_closes_after_request=args.server_closes,
        idle_timeout_sec=args.idle_timeout,
        pre_auth_timeout_sec=args.pre_auth_timeout,
        frame_body_timeout_sec=args.body_timeout,
        max_connections=args.max_connections,
        max_inflight_requests=args.max_inflight,
        pre_auth_max_conns_per_ip=args.pre_auth_ip_max,
        naive_strict_per_ip_limit=args.naive_ip_limit,
        metrics_log_path=args.metrics_log,
        dashboard_port=args.dashboard_port,
        skip_seed_on_start=args.skip_seed,
    )
