"""
Configurable Scalable TCP Exam Load Generator (`loadgen/simulator.py`) — F10.

Simulates 10 to 2,000+ concurrent students over real TCP sockets:
- Start-of-exam arrival burst (`arrival_window_sec`, e.g., 10 s or 60 s).
- Question paper download (`GET_PAPER`).
- Steady-state rounds: automatic answer saving (`SAVE`, default every 30 s, configurable)
  and periodic application heartbeats (`HEARTBEAT`).
- Random mid-exam disconnections & reconnections with exponential backoff + jitter
  and full `RESUME` verification (asserting zero lost acknowledged answers).
- Optional slow/misbehaving clients (byte-drip writers or stalled readers for E7/E8).
- Persistent vs per-request TCP connection modes (for E4 TIME_WAIT analysis).
- Simultaneous deadline submission spike (`SUBMIT` within `submit_window_sec`, e.g., 5 s).
- Heterogeneous client groups: Campus Lab (50%, shared NAT IP), Hostel (30%), Mobile (20%).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import socket
import sys
import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

try:
    import psutil
except ImportError:  # pragma: no cover
    psutil = None

from database.seed_db import default_password_for
from loadgen.profiles import (
    ClientGroupProfile,
    compute_emulated_link_delay_sec,
    profile_for_student_index,
    source_ip_for_client,
)
from server.metrics import percentile
from server.protocol import (
    FrameReadTimeoutError,
    MSG_GET_PAPER,
    MSG_HEARTBEAT,
    MSG_LOGIN,
    MSG_PING_STATS,
    MSG_RESUME,
    MSG_SAVE,
    MSG_SUBMIT,
    PeerDisconnectedError,
    STATUS_OK,
    apply_tcp_socket_options,
    encode_frame,
    read_frame_async,
    write_frame_async,
)


def jains_fairness_index(values: list[float]) -> float:
    """Computes Jain's Fairness Index: (sum x_i)^2 / (n * sum x_i^2), range (0, 1]."""
    positive = [v for v in values if v > 0]
    n = len(positive)
    if n == 0:
        return 1.0
    s1 = sum(positive)
    s2 = sum(v * v for v in positive)
    if s2 <= 0:
        return 1.0
    return (s1 * s1) / (n * s2)


def count_os_tcp_states(server_port: int) -> dict[str, int]:
    """Counts real OS TCP socket states (ESTABLISHED, TIME_WAIT, SYN_SENT, etc.) involving `server_port`."""
    counts: dict[str, int] = defaultdict(int)
    if psutil is None:
        return dict(counts)
    try:
        for c in psutil.net_connections(kind="tcp"):
            lport = c.laddr.port if c.laddr else 0
            rport = c.raddr.port if c.raddr else 0
            if lport == server_port or rport == server_port:
                counts[str(c.status)] += 1
    except Exception:
        pass
    return dict(counts)


@dataclass
class LoadGenConfig:
    host: str = "127.0.0.1"
    port: int = 9000
    num_clients: int = 100
    student_id_offset: int = 1
    seed: int = 42

    # Workload timing
    arrival_window_sec: float = 5.0
    num_saves_per_client: int = 2
    save_interval_sec: float = 30.0
    num_heartbeats_per_save: int = 1
    submit_window_sec: float = 5.0
    download_paper: bool = True
    do_submit: bool = True

    # Transport & failure behaviors
    persistent_connections: bool = True
    tcp_nodelay: bool = True
    so_rcvbuf: int = 0
    connect_timeout_sec: float = 6.0
    request_timeout_sec: float = 15.0
    max_retries: int = 5
    use_loopback_nat_aliases: bool = True
    emulate_network_profiles: bool = False
    disconnect_prob_override: float = -1.0  # >=0 overrides profile default
    duplicate_retry_prob: float = 0.02      # Simulates lost-ACK client retry to test F4

    # Slow / hostile client injection (E7 / E8)
    num_slowloris_clients: int = 0
    slowloris_byte_delay_sec: float = 2.5
    slow_reader_delay_sec: float = 0.0      # >0 pauses mid-download in E8


@dataclass
class ClientRunRecord:
    student_id: str
    group: str
    source_ip: str
    connect_ms: float = 0.0
    login_ok: bool = False
    submitted_ok: bool = False
    connect_failures_initial: int = 0
    failed_after_retries: bool = False
    reconnects: int = 0
    reconnect_times_ms: list[float] = field(default_factory=list)
    lost_acked_answers: int = 0
    duplicate_anomalies: int = 0
    timer_anomalies: int = 0
    mean_req_latency_ms: float = 0.0
    goodput_bytes: int = 0


class LoadGenerator:
    """Asyncio TCP workload generator supporting 2,000+ simultaneous exam sessions."""

    def __init__(self, config: LoadGenConfig) -> None:
        self.cfg = config
        self._latencies_by_type: dict[str, list[float]] = defaultdict(list)
        self._latencies_by_group: dict[str, list[float]] = defaultdict(list)
        self._connect_latencies_ms: list[float] = []
        self._errors_by_code: dict[str, int] = defaultdict(int)
        self._records: list[ClientRunRecord] = []
        self._submit_barrier_event = asyncio.Event()
        self._ready_for_submit = 0

    async def _open_tcp_socket(
        self,
        source_ip: str,
        profile: ClientGroupProfile,
        rng: random.Random,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, float]:
        t0 = time.perf_counter()
        if self.cfg.emulate_network_profiles:
            # Emulate 3-way handshake RTT + SYN loss RTO (1.0 s initial RTO per RFC 6298)
            syn_delay = (2.0 * profile.one_way_delay_ms) / 1000.0
            if profile.packet_loss_pct > 0 and rng.random() < (profile.packet_loss_pct / 100.0):
                syn_delay += 1.0
            await asyncio.sleep(syn_delay)

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setblocking(False)
        if source_ip:
            try:
                sock.bind((source_ip, 0))
            except OSError:
                # Fallback to wildcard ephemeral address if alias is saturated
                pass
        apply_tcp_socket_options(
            sock,
            tcp_nodelay=self.cfg.tcp_nodelay,
            tcp_keepalive=True,
            so_rcvbuf=self.cfg.so_rcvbuf,
        )

        loop = asyncio.get_running_loop()
        await asyncio.wait_for(
            loop.sock_connect(sock, (self.cfg.host, self.cfg.port)),
            timeout=self.cfg.connect_timeout_sec,
        )
        reader, writer = await asyncio.open_connection(sock=sock)
        connect_ms = (time.perf_counter() - t0) * 1000.0
        return reader, writer, connect_ms

    @staticmethod
    async def _close_writer(writer: asyncio.StreamWriter | None) -> None:
        if writer is None:
            return
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    async def _rpc(
        self,
        rec: ClientRunRecord,
        profile: ClientGroupProfile,
        rng: random.Random,
        conn_holder: list[ Any ],
        payload: dict[str, Any],
        session_token_holder: list[str | None],
    ) -> dict[str, Any]:
        """Executes one framed TCP request-response with retries, backoff+jitter, and auto-RESUME."""
        req_type = str(payload["type"])
        last_exc: Exception | None = None

        for attempt in range(self.cfg.max_retries + 1):
            reader: asyncio.StreamReader | None = conn_holder[0]
            writer: asyncio.StreamWriter | None = conn_holder[1]
            try:
                if reader is None or writer is None:
                    t_rec0 = time.perf_counter()
                    reader, writer, c_ms = await self._open_tcp_socket(rec.source_ip, profile, rng)
                    self._connect_latencies_ms.append(c_ms)
                    if rec.connect_ms == 0.0:
                        rec.connect_ms = c_ms
                    conn_holder[0], conn_holder[1] = reader, writer

                    # Auto-RESUME if reconnecting mid-exam with an active session token
                    tok = session_token_holder[0]
                    if tok and req_type not in (MSG_LOGIN, MSG_RESUME) and self.cfg.persistent_connections:
                        res_req = {"type": MSG_RESUME, "seq": int(payload["seq"]), "token": tok}
                        await write_frame_async(writer, res_req, write_timeout_sec=self.cfg.request_timeout_sec)
                        res_resp = await read_frame_async(
                            reader,
                            idle_timeout_sec=self.cfg.request_timeout_sec,
                            body_timeout_sec=self.cfg.request_timeout_sec,
                        )
                        if res_resp.get("status") != STATUS_OK:
                            raise ConnectionError(f"Auto-RESUME failed: {res_resp}")
                        rec.reconnects += 1
                        rec.reconnect_times_ms.append((time.perf_counter() - t_rec0) * 1000.0)

                raw_req = encode_frame(payload)
                if self.cfg.emulate_network_profiles:
                    await asyncio.sleep(compute_emulated_link_delay_sec(profile, len(raw_req), rng) * 0.5)

                t_req0 = time.perf_counter()
                await write_frame_async(writer, payload, write_timeout_sec=self.cfg.request_timeout_sec)
                if self.cfg.slow_reader_delay_sec > 0 and req_type == MSG_GET_PAPER:
                    await asyncio.sleep(self.cfg.slow_reader_delay_sec)
                resp = await read_frame_async(
                    reader,
                    idle_timeout_sec=self.cfg.request_timeout_sec,
                    body_timeout_sec=self.cfg.request_timeout_sec,
                )
                raw_resp_len = len(encode_frame(resp))
                if self.cfg.emulate_network_profiles:
                    await asyncio.sleep(compute_emulated_link_delay_sec(profile, raw_resp_len, rng) * 0.5)

                lat_ms = (time.perf_counter() - t_req0) * 1000.0

                if resp.get("status") != STATUS_OK:
                    code = str(resp.get("code", "ERROR"))
                    self._errors_by_code[code] += 1
                    if code in (
                        "OVERLOADED",
                        "RATE_LIMITED",
                        "GLOBAL_MAX_CONNECTIONS",
                        "PRE_AUTH_IP_RATE",
                        "PRE_AUTH_IP_CONCURRENCY",
                    ) and attempt < self.cfg.max_retries:
                        if resp.get("ack_for") == "CONNECT":
                            await self._close_writer(writer)
                            conn_holder[0], conn_holder[1] = None, None
                        backoff = min(3.0, 0.1 * (2 ** attempt)) * rng.uniform(0.5, 1.2)
                        retry_hint = float(resp.get("retry_after_ms", 0)) / 1000.0
                        await asyncio.sleep(max(backoff, retry_hint))
                        continue
                    return resp

                self._latencies_by_type[req_type].append(lat_ms)
                self._latencies_by_group[profile.name].append(lat_ms)
                rec.goodput_bytes += len(raw_req) + raw_resp_len

                if not self.cfg.persistent_connections:
                    await self._close_writer(writer)
                    conn_holder[0], conn_holder[1] = None, None

                return resp

            except (
                 asyncio.TimeoutError,
                FrameReadTimeoutError,
                PeerDisconnectedError,
                ConnectionError,
                OSError,
            ) as exc:
                last_exc = exc
                if conn_holder[1] is None:
                    rec.connect_failures_initial += 1
                self._errors_by_code[type(exc).__name__] += 1
                await self._close_writer(conn_holder[1])
                conn_holder[0], conn_holder[1] = None, None
                if attempt >= self.cfg.max_retries:
                    break
                backoff = min(3.5, 0.12 * (2 ** attempt)) * rng.uniform(0.4, 1.1)
                await asyncio.sleep(backoff)

        raise ConnectionError(f"{rec.student_id} {req_type} failed after retries: {last_exc}")

    async def _run_single_student(self, index_1_based: int) -> ClientRunRecord:
        student_num = self.cfg.student_id_offset + index_1_based - 1
        student_id = f"STU{student_num:04d}"
        password = default_password_for(student_id)
        rng = random.Random(self.cfg.seed * 100_003 + index_1_based)
        profile = profile_for_student_index(index_1_based)
        src_ip = source_ip_for_client(
            index_1_based, profile, enable_loopback_aliases=self.cfg.use_loopback_nat_aliases
        )

        rec = ClientRunRecord(student_id=student_id, group=profile.name, source_ip=src_ip)
        conn_holder: list[Any] = [None, None]
        token_holder: list[str | None] = [None]
        client_reqs_lat: list[float] = []
        acked_answers: dict[str, str] = {}
        last_rem_time: float | None = None
        seq = 0

        def next_seq() -> int:
            nonlocal seq
            seq += 1
            return seq

        def check_timer(resp: dict[str, Any]) -> None:
            nonlocal last_rem_time
            rem = float(resp.get("remaining_time", 0.0))
            # Remaining authoritative exam time must never jump forward unexpectedly (>1.0s clock skew tolerance)
            if last_rem_time is not None and rem > last_rem_time + 1.0:
                rec.timer_anomalies += 1
            last_rem_time = rem

        try:
            # 1. Start-of-exam arrival burst jitter
            if self.cfg.arrival_window_sec > 0:
                await asyncio.sleep(rng.uniform(0.0, self.cfg.arrival_window_sec))

            # 2. LOGIN
            t0 = time.perf_counter()
            login_resp = await self._rpc(
                rec,
                profile,
                rng,
                conn_holder,
                {"type": MSG_LOGIN, "seq": next_seq(), "student_id": student_id, "password": password},
                token_holder,
            )
            client_reqs_lat.append((time.perf_counter() - t0) * 1000.0)
            if login_resp.get("status") != STATUS_OK:
                rec.failed_after_retries = True
                return rec

            rec.login_ok = True
            token_holder[0] = login_resp["session_token"]
            check_timer(login_resp)

            # 3. GET_PAPER
            question_ids = [f"Q{i:02d}" for i in range(1, 11)]
            if self.cfg.download_paper:
                t0 = time.perf_counter()
                paper_resp = await self._rpc(
                    rec,
                    profile,
                    rng,
                    conn_holder,
                    {"type": MSG_GET_PAPER, "seq": next_seq(), "token": token_holder[0]},
                    token_holder,
                )
                client_reqs_lat.append((time.perf_counter() - t0) * 1000.0)
                if paper_resp.get("status") == STATUS_OK:
                    check_timer(paper_resp)
                    qs = paper_resp.get("questions", [])
                    if qs:
                        question_ids = [q["question_id"] for q in qs]

            # 4. Steady-state auto-saves, heartbeats, random disconnects & RESUME verification
            drop_prob = (
                self.cfg.disconnect_prob_override
                if self.cfg.disconnect_prob_override >= 0
                else profile.mid_exam_disconnect_prob
            )

            for save_idx in range(self.cfg.num_saves_per_client):
                # Periodic heartbeats between saves
                hb_count = max(0, self.cfg.num_heartbeats_per_save)
                sub_interval = self.cfg.save_interval_sec / max(1, hb_count + 1)
                for _ in range(hb_count):
                    if sub_interval > 0:
                        await asyncio.sleep(sub_interval * rng.uniform(0.85, 1.15))
                    t0 = time.perf_counter()
                    hb_resp = await self._rpc(
                        rec,
                        profile,
                        rng,
                        conn_holder,
                        {"type": MSG_HEARTBEAT, "seq": next_seq(), "token": token_holder[0]},
                        token_holder,
                    )
                    client_reqs_lat.append((time.perf_counter() - t0) * 1000.0)
                    if hb_resp.get("status") == STATUS_OK:
                        check_timer(hb_resp)

                if sub_interval > 0:
                    await asyncio.sleep(sub_interval * rng.uniform(0.85, 1.15))

                qid = question_ids[save_idx % len(question_ids)]
                choice = rng.choice(["A", "B", "C", "D"])
                ans_val = f"{choice}_r{save_idx}"
                cur_seq = next_seq()

                t0 = time.perf_counter()
                save_resp = await self._rpc(
                    rec,
                    profile,
                    rng,
                    conn_holder,
                    {
                        "type": MSG_SAVE,
                        "seq": cur_seq,
                        "token": token_holder[0],
                        "question_id": qid,
                        "answer": ans_val,
                    },
                    token_holder,
                )
                client_reqs_lat.append((time.perf_counter() - t0) * 1000.0)
                if save_resp.get("status") == STATUS_OK:
                    acked_answers[qid] = ans_val
                    check_timer(save_resp)

                    # Simulate occasional duplicate SAVE retry (lost ACK test, F4)
                    if self.cfg.duplicate_retry_prob > 0 and rng.random() < self.cfg.duplicate_retry_prob:
                        dup_resp = await self._rpc(
                            rec,
                            profile,
                            rng,
                            conn_holder,
                            {
                                "type": MSG_SAVE,
                                "seq": cur_seq,
                                "token": token_holder[0],
                                "question_id": qid,
                                "answer": ans_val,
                            },
                            token_holder,
                        )
                        if dup_resp.get("status") == STATUS_OK and not dup_resp.get("duplicate", False):
                            rec.duplicate_anomalies += 1

                # Simulate random mid-exam network drop & explicit RESUME verification
                if drop_prob > 0 and rng.random() < drop_prob:
                    await self._close_writer(conn_holder[1])
                    conn_holder[0], conn_holder[1] = None, None
                    await asyncio.sleep(rng.uniform(0.05, 0.35))

                    t_rec0 = time.perf_counter()
                    resume_resp = await self._rpc(
                        rec,
                        profile,
                        rng,
                        conn_holder,
                        {"type": MSG_RESUME, "seq": next_seq(), "token": token_holder[0]},
                        token_holder,
                    )
                    if resume_resp.get("status") == STATUS_OK:
                        rec.reconnects += 1
                        rec.reconnect_times_ms.append((time.perf_counter() - t_rec0) * 1000.0)
                        check_timer(resume_resp)
                        srv_saved = resume_resp.get("saved_answers", {})
                        for k_qid, expected_ans in acked_answers.items():
                            if k_qid not in srv_saved or srv_saved[k_qid].get("answer") != expected_ans:
                                rec.lost_acked_answers += 1

            # 5. Deadline submission spike
            if self.cfg.do_submit:
                self._ready_for_submit += 1
                if self._ready_for_submit >= self.cfg.num_clients:
                    self._submit_barrier_event.set()
                else:
                    # Wait briefly so all active clients synchronize for the deadline spike
                    try:
                        await asyncio.wait_for(
                            self._submit_barrier_event.wait(),
                            timeout=max(2.0, self.cfg.arrival_window_sec + 5.0),
                        )
                    except asyncio.TimeoutError:
                        pass

                if self.cfg.submit_window_sec > 0:
                    await asyncio.sleep(rng.uniform(0.0, self.cfg.submit_window_sec))

                sub_seq = next_seq()
                t0 = time.perf_counter()
                sub_resp = await self._rpc(
                    rec,
                    profile,
                    rng,
                    conn_holder,
                    {"type": MSG_SUBMIT, "seq": sub_seq, "token": token_holder[0]},
                    token_holder,
                )
                client_reqs_lat.append((time.perf_counter() - t0) * 1000.0)
                if sub_resp.get("status") == STATUS_OK:
                    rec.submitted_ok = True
                    check_timer(sub_resp)
                else:
                    rec.failed_after_retries = True

        except Exception:
            rec.failed_after_retries = True
        finally:
            await self._close_writer(conn_holder[1])
            if client_reqs_lat:
                rec.mean_req_latency_ms = sum(client_reqs_lat) / len(client_reqs_lat)

        return rec

    async def _run_slowloris_client(self, idx: int) -> dict[str, Any]:
        """
        Isolated-lab / loopback slow-client tester (E7): holds a TCP socket open while
        dripping 1 byte every `slowloris_byte_delay_sec` to test server frame/pre-auth timeouts.
        Strictly refuses non-local/non-private target addresses!
        """
        if not (
            self.cfg.host.startswith("127.")
            or self.cfg.host in ("localhost", "::1")
            or self.cfg.host.startswith("10.99.")
            or self.cfg.host.startswith("172.28.")
        ):
            raise PermissionError(
                "ETHICS GUARD: Slow-client security tests may ONLY target isolated lab or loopback addresses!"
            )

        t0 = time.perf_counter()
        disconnected_by_server = False
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.cfg.host, self.cfg.port),
                timeout=3.0,
            )
            fake_frame = encode_frame({"type": MSG_LOGIN, "seq": 1, "student_id": "SLOW", "password": "x"})
            for b in fake_frame[:10]:
                writer.write(bytes([b]))
                await writer.drain()
                await asyncio.sleep(self.cfg.slowloris_byte_delay_sec)
            # Check if server timed us out and closed
            data = await asyncio.wait_for(reader.read(1024), timeout=2.0)
            if not data or b"TIMEOUT" in data or b"ERROR" in data:
                disconnected_by_server = True
            await self._close_writer(writer)
        except Exception:
            disconnected_by_server = True
        return {
            "slow_idx": idx,
            "held_sec": round(time.perf_counter() - t0, 2),
            "disconnected_by_server": disconnected_by_server,
        }

    async def _query_server_telemetry(self) -> dict[str, Any]:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.cfg.host, self.cfg.port), timeout=4.0
            )
            await write_frame_async(writer, {"type": MSG_PING_STATS, "seq": 1})
            resp = await read_frame_async(reader, idle_timeout_sec=4.0, body_timeout_sec=4.0)
            await self._close_writer(writer)
            return resp.get("stats", {})
        except Exception:
            return {}

    async def run_async(self) -> dict[str, Any]:
        t_start = time.perf_counter()

        student_tasks = [
            asyncio.create_task(self._run_single_student(i))
            for i in range(1, self.cfg.num_clients + 1)
        ]
        slow_tasks = [
            asyncio.create_task(self._run_slowloris_client(i))
            for i in range(self.cfg.num_slowloris_clients)
        ]

        # Sample OS TCP socket states mid-run while connections are active
        mid_tcp_states: dict[str, int] = {}

        async def _sampler() -> None:
            nonlocal mid_tcp_states
            await asyncio.sleep(min(1.5, max(0.2, self.cfg.arrival_window_sec * 0.7)))
            mid_tcp_states = count_os_tcp_states(self.cfg.port)

        sampler_task = asyncio.create_task(_sampler())

        self._records = list(await asyncio.gather(*student_tasks))
        slow_results = list(await asyncio.gather(*slow_tasks)) if slow_tasks else []
        await sampler_task

        duration_sec = max(0.001, time.perf_counter() - t_start)
        end_tcp_states = count_os_tcp_states(self.cfg.port)
        server_stats = await self._query_server_telemetry()

        return self._summarize(duration_sec, mid_tcp_states, end_tcp_states, server_stats, slow_results)

    def _summarize(
        self,
        duration_sec: float,
        mid_tcp_states: dict[str, int],
        end_tcp_states: dict[str, int],
        server_stats: dict[str, Any],
        slow_results: list[dict[str, Any]],
    ) -> dict[str, Any]:
        def _stats_list(vals: list[float]) -> dict[str, float]:
            if not vals:
                return {"count": 0, "mean_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
            s = sorted(vals)
            return {
                "count": len(s),
                "mean_ms": round(sum(s) / len(s), 3),
                "p50_ms": round(percentile(s, 50), 3),
                "p95_ms": round(percentile(s, 95), 3),
                "p99_ms": round(percentile(s, 99), 3),
                "max_ms": round(s[-1], 3),
            }

        all_lats = [x for vals in self._latencies_by_type.values() for x in vals]
        total_reqs = len(all_lats)
        logins_ok = sum(1 for r in self._records if r.login_ok)
        submits_ok = sum(1 for r in self._records if r.submitted_ok)
        failed_clients = sum(1 for r in self._records if r.failed_after_retries)
        initial_conn_fails = sum(r.connect_failures_initial for r in self._records)
        total_reconnects = sum(r.reconnects for r in self._records)
        all_rec_times = [t for r in self._records for t in r.reconnect_times_ms]
        lost_answers = sum(r.lost_acked_answers for r in self._records)
        dup_anomalies = sum(r.duplicate_anomalies for r in self._records)
        timer_anomalies = sum(r.timer_anomalies for r in self._records)

        # Jain's Fairness Index across all clients & within comparable network groups (Section 2.3)
        overall_fairness_lat = jains_fairness_index(
            [1000.0 / max(0.1, r.mean_req_latency_ms) for r in self._records if r.mean_req_latency_ms > 0]
        )
        overall_fairness_goodput = jains_fairness_index([float(r.goodput_bytes) for r in self._records if r.login_ok])

        fairness_by_group: dict[str, float] = {}
        for grp in ("campus_lab", "hostel_broadband", "mobile_data"):
            grp_rates = [
                1000.0 / max(0.1, r.mean_req_latency_ms)
                for r in self._records
                if r.group == grp and r.mean_req_latency_ms > 0
            ]
            if grp_rates:
                fairness_by_group[grp] = round(jains_fairness_index(grp_rates), 4)

        return {
            "config": asdict(self.cfg),
            "duration_sec": round(duration_sec, 3),
            "num_clients": self.cfg.num_clients,
            "logins_succeeded": logins_ok,
            "submits_succeeded": submits_ok,
            "failed_clients_after_retries": failed_clients,
            "failure_rate_pct": round((failed_clients / max(1, self.cfg.num_clients)) * 100.0, 3),
            "initial_connect_failures": initial_conn_fails,
            "total_requests_completed": total_reqs,
            "throughput_rps": round(total_reqs / duration_sec, 2),
            "connect_setup_ms": _stats_list(self._connect_latencies_ms),
            "overall_latency_ms": _stats_list(all_lats),
            "latency_by_type_ms": {k: _stats_list(v) for k, v in self._latencies_by_type.items()},
            "latency_by_group_ms": {k: _stats_list(v) for k, v in self._latencies_by_group.items()},
            "reconnect_count": total_reconnects,
            "reconnect_time_ms": _stats_list(all_rec_times),
            "lost_acked_answers": lost_answers,
            "duplicate_anomalies": dup_anomalies,
            "timer_anomalies": timer_anomalies,
            "jains_fairness_response_rate": round(overall_fairness_lat, 4),
            "jains_fairness_goodput": round(overall_fairness_goodput, 4),
            "jains_fairness_by_comparable_group": fairness_by_group,
            "errors_by_code": dict(self._errors_by_code),
            "os_tcp_states_mid_run": mid_tcp_states,
            "os_tcp_states_end_run": end_tcp_states,
            "slowloris_summary": {
                "count": len(slow_results),
                "evicted_by_server": sum(1 for x in slow_results if x["disconnected_by_server"]),
            }
            if slow_results
            else {},
            "server_telemetry": server_stats,
        }


def run_load_simulation(cfg: LoadGenConfig) -> dict[str, Any]:
    gen = LoadGenerator(cfg)
    return asyncio.run(gen.run_async())


def main() -> None:
    parser = argparse.ArgumentParser(description="Configurable TCP Online-Exam Load Generator")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--clients", type=int, default=100, help="Number of simulated students (e.g. 10..2000)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--arrival-sec", type=float, default=5.0)
    parser.add_argument("--saves", type=int, default=2)
    parser.add_argument("--save-interval", type=float, default=2.0)
    parser.add_argument("--submit-window", type=float, default=2.0)
    parser.add_argument("--per-request-conn", action="store_true", help="Disable persistent socket reuse (E4)")
    parser.add_argument("--emulate-profiles", action="store_true", help="Enable user-space WAN/mobile delay & loss")
    parser.add_argument("--disconnect-prob", type=float, default=-1.0)
    parser.add_argument("--slowloris", type=int, default=0)
    parser.add_argument("--out", default="", help="Optional JSON output path")
    args = parser.parse_args()

    cfg = LoadGenConfig(
        host=args.host,
        port=args.port,
        num_clients=args.clients,
        seed=args.seed,
        arrival_window_sec=args.arrival_sec,
        num_saves_per_client=args.saves,
        save_interval_sec=args.save_interval,
        submit_window_sec=args.submit_window,
        persistent_connections=not args.per_request_conn,
        emulate_network_profiles=args.emulate_profiles,
        disconnect_prob_override=args.disconnect_prob,
        num_slowloris_clients=args.slowloris,
    )
    summary = run_load_simulation(cfg)
    output_json = json.dumps(summary, indent=2)
    if args.out:
        p = Path(args.out)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(output_json, encoding="utf-8")
    print(output_json)


if __name__ == "__main__":
    main()
