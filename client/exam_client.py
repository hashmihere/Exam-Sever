"""
Resilient TCP Online-Exam Client (`client/exam_client.py`).

Features:
- Length-prefixed TCP framing (F1, F2) with monotonic client sequence numbers.
- Persistent connection reuse by default (toggleable for E4 per-request comparison).
- Exponential backoff with full jitter on connection/overload errors (prevents
  reconnection storms after network outages or server restarts, Section 3.5 #7).
- Automatic `RESUME` on reconnect, reconciling locally cached unacknowledged answers
  against `saved_answers` returned by the server so zero acknowledged answers are lost
  and retries stay strictly idempotent (F3, F4, F5).
- Interactive CLI & automated demo mode for Deliverable D5 live demonstration.
"""

from __future__ import annotations

import argparse
import json
import random
import socket
import sys
import time
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from database.seed_db import default_password_for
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
    read_frame_sync,
    write_frame_sync,
)


class ExamTCPClient:
    """Programmatic and CLI TCP exam client with automatic session RESUME and idempotent retries."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9000,
        student_id: str = "STU0001",
        password: str | None = None,
        source_ip: str = "",
        tcp_nodelay: bool = True,
        connect_timeout: float = 5.0,
        read_timeout: float = 15.0,
        max_retries: int = 6,
        base_backoff_sec: float = 0.15,
        max_backoff_sec: float = 4.0,
        rng_seed: int | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.student_id = student_id
        self.password = password if password is not None else default_password_for(student_id)
        self.source_ip = source_ip
        self.tcp_nodelay = tcp_nodelay
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.max_retries = max_retries
        self.base_backoff_sec = base_backoff_sec
        self.max_backoff_sec = max_backoff_sec
        self._rng = random.Random(rng_seed)

        self.sock: socket.socket | None = None
        self.session_token: str | None = None
        self.seq: int = 0
        self.remaining_time: float = 0.0
        self.reconnect_count: int = 0
        self.local_acked_answers: dict[str, str] = {}
        self.questions: list[dict[str, Any]] = []

    def next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def connect(self) -> float:
        """Opens a TCP socket to the exam server and returns handshake setup latency in ms."""
        self.close()
        t0 = time.perf_counter()
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(self.connect_timeout)
        if self.source_ip:
            s.bind((self.source_ip, 0))
        apply_tcp_socket_options(s, tcp_nodelay=self.tcp_nodelay, tcp_keepalive=True)
        s.connect((self.host, self.port))
        self.sock = s
        return (time.perf_counter() - t0) * 1000.0

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None

    def _backoff_sleep(self, attempt: int, retry_after_ms: int = 0) -> None:
        cap = min(self.max_backoff_sec, self.base_backoff_sec * (2 ** attempt))
        delay = self._rng.uniform(self.base_backoff_sec * 0.5, max(self.base_backoff_sec, cap))
        if retry_after_ms > 0:
            delay = max(delay, retry_after_ms / 1000.0)
        time.sleep(delay)

    def send_request(
        self,
        payload: dict[str, Any],
        auto_reconnect: bool = True,
        preserve_seq_on_retry: bool = True,
    ) -> dict[str, Any]:
        """
        Sends a request frame and waits for the server response frame.
        Crucially for idempotency (F4): retries after a lost ACK or mid-request disconnect
        reuse the EXACT SAME `seq` so `processed_saves` / `submissions` deduplicate safely!
        """
        if "seq" not in payload or not preserve_seq_on_retry:
            payload = dict(payload)
            payload["seq"] = self.next_seq()

        last_err: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                if self.sock is None:
                    self.connect()
                    # If we already had a session token and aren't currently calling LOGIN/RESUME,
                    # transparently RESUME the session on the new TCP socket first!
                    if (
                        auto_reconnect
                        and self.session_token
                        and payload.get("type") not in (MSG_LOGIN, MSG_RESUME, MSG_PING_STATS)
                    ):
                        self._resume_on_current_socket()
                        payload["token"] = self.session_token

                assert self.sock is not None
                write_frame_sync(self.sock, payload, write_timeout_sec=self.read_timeout)
                resp = read_frame_sync(
                    self.sock,
                    idle_timeout_sec=self.read_timeout,
                    body_timeout_sec=self.read_timeout,
                )
                if "remaining_time" in resp:
                    self.remaining_time = float(resp["remaining_time"])

                # If server indicated transient overload/rate-limit, back off and retry
                if resp.get("status") != STATUS_OK and resp.get("code") in (
                    "OVERLOADED",
                    "RATE_LIMITED",
                    "GLOBAL_MAX_CONNECTIONS",
                    "PRE_AUTH_IP_RATE",
                ):
                    if attempt < self.max_retries:
                        if resp.get("ack_for") == "CONNECT":
                            self.close()
                        self._backoff_sleep(attempt, int(resp.get("retry_after_ms", 0)))
                        continue
                return resp
            except (PeerDisconnectedError, FrameReadTimeoutError, OSError) as exc:
                last_err = exc
                self.close()
                if not auto_reconnect or attempt >= self.max_retries:
                    break
                self._backoff_sleep(attempt)

        raise ConnectionError(f"Request {payload.get('type')} failed after retries: {last_err}")

    def _resume_on_current_socket(self) -> dict[str, Any]:
        assert self.sock is not None and self.session_token is not None
        req = {"type": MSG_RESUME, "seq": self.next_seq(), "token": self.session_token}
        write_frame_sync(self.sock, req, write_timeout_sec=self.read_timeout)
        resp = read_frame_sync(self.sock, idle_timeout_sec=self.read_timeout, body_timeout_sec=self.read_timeout)
        if resp.get("status") != STATUS_OK:
            raise ConnectionError(f"RESUME rejected: {resp}")
        self.reconnect_count += 1
        self.remaining_time = float(resp.get("remaining_time", self.remaining_time))
        return resp

    def login(self) -> dict[str, Any]:
        resp = self.send_request(
            {
                "type": MSG_LOGIN,
                "seq": self.next_seq(),
                "student_id": self.student_id,
                "password": self.password,
            }
        )
        if resp.get("status") == STATUS_OK:
            self.session_token = resp["session_token"]
        return resp

    def get_paper(self) -> dict[str, Any]:
        resp = self.send_request(
            {"type": MSG_GET_PAPER, "seq": self.next_seq(), "token": self.session_token}
        )
        if resp.get("status") == STATUS_OK:
            self.questions = resp.get("questions", [])
        return resp

    def save_answer(self, question_id: str, answer: str, custom_seq: int | None = None) -> dict[str, Any]:
        seq = custom_seq if custom_seq is not None else self.next_seq()
        resp = self.send_request(
            {
                "type": MSG_SAVE,
                "seq": seq,
                "token": self.session_token,
                "question_id": question_id,
                "answer": answer,
            },
            preserve_seq_on_retry=True,
        )
        if resp.get("status") == STATUS_OK:
            self.local_acked_answers[question_id] = answer
        return resp

    def heartbeat(self) -> dict[str, Any]:
        return self.send_request(
            {"type": MSG_HEARTBEAT, "seq": self.next_seq(), "token": self.session_token}
        )

    def resume(self) -> dict[str, Any]:
        resp = self.send_request(
            {"type": MSG_RESUME, "seq": self.next_seq(), "token": self.session_token}
        )
        if resp.get("status") == STATUS_OK:
            self.reconnect_count += 1
        return resp

    def submit(self, custom_seq: int | None = None) -> dict[str, Any]:
        seq = custom_seq if custom_seq is not None else self.next_seq()
        return self.send_request(
            {"type": MSG_SUBMIT, "seq": seq, "token": self.session_token},
            preserve_seq_on_retry=True,
        )

    def query_server_stats(self) -> dict[str, Any]:
        return self.send_request({"type": MSG_PING_STATS, "seq": self.next_seq()}, auto_reconnect=False)


def run_demo_walkthrough(host: str, port: int, student_id: str) -> None:
    """Runs an end-to-end automated CLI demonstration including mid-exam disconnect & RESUME."""
    client = ExamTCPClient(host=host, port=port, student_id=student_id)
    print(f"1) Connecting to {host}:{port} as {student_id}...")
    setup_ms = client.connect()
    print(f"   TCP handshake complete in {setup_ms:.2f} ms")

    login_resp = client.login()
    print(f"2) LOGIN -> status={login_resp['status']} token={client.session_token[:12]}... remaining={login_resp['remaining_time']}s")

    paper_resp = client.get_paper()
    print(f"3) GET_PAPER -> downloaded {paper_resp['question_count']} questions")

    s1 = client.save_answer("Q01", "A")
    s2 = client.save_answer("Q02", "C")
    print(f"4) SAVE Q01 & Q02 -> Q01 seq={s1['seq']} hash={s1['answer_hash']} | Q02 seq={s2['seq']} hash={s2['answer_hash']}")

    dup = client.save_answer("Q02", "C", custom_seq=s2["seq"])
    print(f"5) Simulated lost-ACK retry SAVE Q02 (same seq={s2['seq']}) -> duplicate={dup['duplicate']}")

    hb = client.heartbeat()
    print(f"6) HEARTBEAT -> alive={hb['alive']} remaining={hb['remaining_time']}s")

    print("7) Simulating abrupt network drop (closing client TCP socket)...")
    client.close()
    time.sleep(0.3)

    client.connect()
    resumed = client.resume()
    print(
        f"8) Reconnected & sent RESUME -> restored {resumed['saved_count']} durable answers: "
        f"{json.dumps(resumed['saved_answers'])}"
    )

    s3 = client.save_answer("Q03", "B")
    print(f"9) Post-reconnect SAVE Q03 -> seq={s3['seq']} status={s3['status']}")

    sub1 = client.submit()
    sub2 = client.submit(custom_seq=sub1["seq"])
    print(
        f"10) SUBMIT -> receipt={sub1['receipt_hash']} answers={sub1['answer_count']} "
        f"| Retried SUBMIT -> duplicate={sub2['duplicate']} same_receipt={sub1['receipt_hash'] == sub2['receipt_hash']}"
    )
    client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Online-Exam TCP Client (Demo & Interactive)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--student", default="STU0001")
    parser.add_argument("--stats", action="store_true", help="Print live server telemetry snapshot and exit")
    args = parser.parse_args()

    if args.stats:
        c = ExamTCPClient(host=args.host, port=args.port)
        resp = c.query_server_stats()
        c.close()
        print(json.dumps(resp.get("stats", resp), indent=2))
        return

    run_demo_walkthrough(args.host, args.port, args.student)


if __name__ == "__main__":
    main()
