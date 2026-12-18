"""
In-Memory Active Session Liveness Cache & Authoritative Clock Helper (F3, F7).

Works alongside `DurableExamStore`:
- All durable state (session tokens, saved answers, sequence numbers, submissions)
  lives in SQLite WAL so server crashes lose zero state.
- `SessionRegistry` tracks live socket heartbeats (`last_heartbeat_monotonic`) in memory
  so heartbeats stay ultra-fast (zero disk fsync cost) while providing instant dead-peer
  visibility for metrics and the monitoring dashboard.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass


@dataclass
class LiveSessionEntry:
    session_token: str
    student_id: str
    client_ip: str
    last_heartbeat_mono: float
    last_seq: int = 0


class SessionRegistry:
    """Thread-safe active session tracker for fast heartbeat validation and telemetry."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_token: dict[str, LiveSessionEntry] = {}

    def register(self, session_token: str, student_id: str, client_ip: str, seq: int = 0) -> None:
        now = time.monotonic()
        with self._lock:
            self._by_token[session_token] = LiveSessionEntry(
                session_token=session_token,
                student_id=student_id,
                client_ip=client_ip,
                last_heartbeat_mono=now,
                last_seq=seq,
            )

    def touch_heartbeat(self, session_token: str, seq: int) -> bool:
        now = time.monotonic()
        with self._lock:
            entry = self._by_token.get(session_token)
            if entry is None:
                return False
            entry.last_heartbeat_mono = now
            if seq > entry.last_seq:
                entry.last_seq = seq
            return True

    def active_count(self, stale_after_sec: float = 45.0) -> int:
        cutoff = time.monotonic() - stale_after_sec
        with self._lock:
            return sum(1 for e in self._by_token.values() if e.last_heartbeat_mono >= cutoff)
