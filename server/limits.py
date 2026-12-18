"""
NAT-Aware Connection, Rate, and In-Flight Overload Protection (F8, Section 2.4, E7).

Design Rationale:
- Campus computer labs often place 100-500 students behind a single public NAT IP.
- A naive per-IP limit (e.g., 10 connections per IP) locks out legitimate lab students.
- Therefore, we separate limits into two stages:
    1. Pre-Authentication (per-IP): High burst/concurrency cap (`pre_auth_max_conns_per_ip`,
       default 600) + short pre-auth timeout (10 s) so 500 lab PCs can complete LOGIN,
       while an unauthenticated connection flood from one host is still bounded.
    2. Post-Authentication (per-session token): Once LOGIN or RESUME succeeds, the socket
       leaves the pre-auth IP counter and binds to the student's `session_token` (max 2
       concurrent sockets per session to permit seamless overlap during half-open mobile
       reconnects, plus a per-session token-bucket request rate limit).
- An optional `naive_strict_per_ip_limit` (>0) is included specifically so Experiment E7
  can quantitatively demonstrate the false-positive lockout of NAT-ed lab students when
  naive IP limiting is used.
"""

from __future__ import annotations

import threading
import time
from collections import defaultdict
from dataclasses import dataclass

from server.config import ServerConfig


@dataclass
class TokenBucket:
    rate: float
    capacity: float
    tokens: float
    updated_at: float

    def allow(self, cost: float = 1.0, now: float | None = None) -> bool:
        t = now if now is not None else time.monotonic()
        elapsed = max(0.0, t - self.updated_at)
        self.updated_at = t
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        if self.tokens >= cost:
            self.tokens -= cost
            return True
        return False


class OverloadAndLimitController:
    """Thread-safe connection admission, NAT-aware IP/session limiter, and request gate."""

    def __init__(self, config: ServerConfig) -> None:
        self.cfg = config
        self._lock = threading.Lock()

        self.total_connections = 0
        self.inflight_requests = 0

        self.total_per_ip: dict[str, int] = defaultdict(int)
        self.pre_auth_per_ip: dict[str, int] = defaultdict(int)
        self.ip_conn_buckets: dict[str, TokenBucket] = {}

        self.conns_per_session: dict[str, int] = defaultdict(int)
        self.session_req_buckets: dict[str, TokenBucket] = {}

    def try_admit_connection(self, client_ip: str) -> tuple[bool, str]:
        """Checks global connection cap, optional naive IP cap, and pre-auth NAT-aware IP limits."""
        now = time.monotonic()
        with self._lock:
            if self.total_connections >= self.cfg.max_connections:
                return False, "GLOBAL_MAX_CONNECTIONS"

            # Optional naive per-IP cap for Experiment E7 comparison
            if (
                self.cfg.naive_strict_per_ip_limit > 0
                and self.total_per_ip[client_ip] >= self.cfg.naive_strict_per_ip_limit
            ):
                return False, "NAIVE_PER_IP_LIMIT"

            if self.pre_auth_per_ip[client_ip] >= self.cfg.pre_auth_max_conns_per_ip:
                return False, "PRE_AUTH_IP_CONCURRENCY"

            bucket = self.ip_conn_buckets.get(client_ip)
            if bucket is None:
                bucket = TokenBucket(
                    rate=self.cfg.pre_auth_conn_rate_per_ip,
                    capacity=self.cfg.pre_auth_conn_burst_per_ip,
                    tokens=self.cfg.pre_auth_conn_burst_per_ip,
                    updated_at=now,
                )
                self.ip_conn_buckets[client_ip] = bucket

            if not bucket.allow(1.0, now=now):
                return False, "PRE_AUTH_IP_RATE"

            self.total_connections += 1
            self.total_per_ip[client_ip] += 1
            self.pre_auth_per_ip[client_ip] += 1
            return True, "OK"

    def upgrade_to_authenticated(
        self,
        client_ip: str,
        session_token: str,
        previous_token: str | None = None,
    ) -> tuple[bool, str]:
        """
        Moves a socket out of the pre-auth per-IP pool into its per-session quota.
        Allows campus NAT labs to hold hundreds of authenticated connections behind 1 IP.
        """
        with self._lock:
            if previous_token == session_token:
                return True, "OK"

            if self.conns_per_session[session_token] >= self.cfg.max_conns_per_session:
                return False, "SESSION_MAX_CONNECTIONS"

            if previous_token is None:
                self.pre_auth_per_ip[client_ip] = max(0, self.pre_auth_per_ip[client_ip] - 1)
            else:
                self.conns_per_session[previous_token] = max(
                    0, self.conns_per_session[previous_token] - 1
                )

            self.conns_per_session[session_token] += 1
            return True, "OK"

    def release_connection(self, client_ip: str, session_token: str | None) -> None:
        """Releases all per-connection counters upon disconnect."""
        with self._lock:
            self.total_connections = max(0, self.total_connections - 1)
            self.total_per_ip[client_ip] = max(0, self.total_per_ip[client_ip] - 1)
            if self.total_per_ip[client_ip] == 0:
                self.total_per_ip.pop(client_ip, None)

            if session_token is None:
                self.pre_auth_per_ip[client_ip] = max(0, self.pre_auth_per_ip[client_ip] - 1)
                if self.pre_auth_per_ip[client_ip] == 0:
                    self.pre_auth_per_ip.pop(client_ip, None)
            else:
                self.conns_per_session[session_token] = max(
                    0, self.conns_per_session[session_token] - 1
                )
                if self.conns_per_session[session_token] == 0:
                    self.conns_per_session.pop(session_token, None)

    def try_begin_request(self, session_token: str | None) -> tuple[bool, str, int]:
        """
        Checks global in-flight request queue limit and per-session token bucket.
        Returns (allowed, reason_code, retry_after_ms).
        """
        now = time.monotonic()
        with self._lock:
            if self.inflight_requests >= self.cfg.max_inflight_requests:
                return False, "OVERLOADED", 250

            if session_token is not None:
                bucket = self.session_req_buckets.get(session_token)
                if bucket is None:
                    bucket = TokenBucket(
                        rate=self.cfg.session_rate_per_sec,
                        capacity=self.cfg.session_burst,
                        tokens=self.cfg.session_burst,
                        updated_at=now,
                    )
                    self.session_req_buckets[session_token] = bucket
                if not bucket.allow(1.0, now=now):
                    return False, "RATE_LIMITED", 200

            self.inflight_requests += 1
            return True, "OK", 0

    def end_request(self) -> None:
        with self._lock:
            self.inflight_requests = max(0, self.inflight_requests - 1)
