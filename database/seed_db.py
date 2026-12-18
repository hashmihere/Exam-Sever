"""Database seeding utility for the Scalable Online-Exam Server."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path

SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


def hash_password(student_id: str, plain_password: str) -> str:
    """Deterministic salted SHA-256 hash for student credentials."""
    material = f"exam_salt_2026::{student_id}::{plain_password}".encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def default_password_for(student_id: str) -> str:
    """Standard test credential format used by CLI client and load generator."""
    return f"pass_{student_id}"


def assign_group(index_1_based: int) -> str:
    """Assigns client network group according to PDF Section 3.2 (50% / 30% / 20%)."""
    bucket = (index_1_based - 1) % 10
    if bucket < 5:
        return "campus_lab"
    if bucket < 8:
        return "hostel_broadband"
    return "mobile_data"


def build_questions(num_questions: int = 25, payload_padding_bytes: int = 700) -> list[tuple]:
    """
    Creates realistic Computer Networks exam questions.
    Includes configurable context text so GET_PAPER produces a realistic multi-KB
    payload (~25-30 KB default, or larger in E8 buffer/flow-control tests) that
    exercises TCP segmentation, send/receive socket buffers, and cwnd growth.
    """
    topics = [
        ("TCP Three-Way Handshake & SYN Queue", "Analyze how net.ipv4.tcp_max_syn_backlog and SYN cookies interact during a start-of-exam burst."),
        ("Accept Queue & Listen Backlog", "Explain what happens when complete handshakes arrive faster than accept() drains the listen queue."),
        ("TIME_WAIT State & Ephemeral Ports", "Determine why 2*MSL exists and which endpoint accumulates TIME_WAIT sockets."),
        ("Nagle's Algorithm vs Delayed ACK", "Evaluate the latency penalty of combining small writes without TCP_NODELAY and delayed ACKs."),
        ("TCP Flow Control & Receive Window", "Calculate maximum throughput when a slow client advertises a shrinking rwnd."),
        ("Congestion Control (CUBIC vs BBR)", "Compare cwnd evolution over a 2% loss, 60 ms one-way delay mobile link."),
        ("Retransmission Timeout (RFC 6298)", "Compute SRTT, RTTVAR, and RTO after an initial SYN or data segment drop."),
        ("Dead-Peer Detection: Keep-Alive vs Heartbeats", "Contrast SO_KEEPALIVE kernel probes with application-layer HEARTBEAT frames across NAT."),
        ("Application Framing over Byte Streams", "Explain why recv(4096) does not preserve message boundaries on a TCP stream."),
        ("Idempotency under ACK Loss", "Design sequence-number tracking so retried SAVE and SUBMIT messages remain side-effect free."),
        ("WAL Durability & Group Commit", "Quantify the fsync latency vs throughput trade-off during a 2,000-student deadline spike."),
        ("NAT-Aware Rate Limiting", "Explain why naive per-IP connection limits lock out campus computer labs."),
    ]
    rows = []
    for i in range(1, num_questions + 1):
        qid = f"Q{i:02d}"
        base_title, base_prompt = topics[(i - 1) % len(topics)]
        context_block = (
            f"Scenario {i}: Consider an online exam server handling 2,000 concurrent TCP flows "
            f"across campus NAT labs (100 Mbps, 2 ms), hostel broadband (10 Mbps, 15 ms, 0.1% loss), "
            f"and mobile cellular links (2 Mbps, 60 ms +/- 20 ms, 2% loss). "
        )
        if payload_padding_bytes > len(context_block):
            extra = "Reference notes: RFC 9293 Section 3.5, RFC 6298 Section 2, RFC 5681 Section 3.1. "
            repeats = max(1, (payload_padding_bytes - len(context_block)) // len(extra))
            context_block += extra * repeats
        prompt = f"{base_prompt}\n\n{context_block}"
        options = json.dumps([
            f"A) Increase backlog and apply session-scoped token buckets for {qid}",
            f"B) Enforce strict per-IP limit of 5 sockets regardless of NAT for {qid}",
            f"C) Acknowledge SAVE in memory before SQLite WAL commit for {qid}",
            f"D) Open a fresh TCP connection for every 30-second heartbeat for {qid}",
        ])
        rows.append((qid, i, f"{base_title} (Part {i})", prompt, options, 4))
    return rows


def initialize_and_seed_db(
    db_path: str | os.PathLike,
    num_students: int = 2500,
    num_questions: int = 25,
    question_padding_bytes: int = 700,
    reset_exam_state: bool = False,
) -> dict[str, int]:
    """Initializes schema in WAL mode and seeds students and exam questions."""
    db_file = Path(db_path)
    db_file.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(db_file), timeout=30.0)
    try:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA foreign_keys = ON;")

        schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
        conn.executescript(schema_sql)

        if reset_exam_state:
            with conn:
                conn.execute("DELETE FROM submissions;")
                conn.execute("DELETE FROM processed_saves;")
                conn.execute("DELETE FROM student_answers;")
                conn.execute("DELETE FROM exam_sessions;")
                conn.execute("DELETE FROM questions;")

        student_rows = [
            (
                f"STU{i:04d}",
                f"Student {i:04d}",
                hash_password(f"STU{i:04d}", default_password_for(f"STU{i:04d}")),
                assign_group(i),
            )
            for i in range(1, num_students + 1)
        ]
        question_rows = build_questions(num_questions, question_padding_bytes)

        with conn:
            conn.executemany(
                """
                INSERT OR IGNORE INTO students (student_id, full_name, password_hash, client_group)
                VALUES (?, ?, ?, ?)
                """,
                student_rows,
            )
            conn.executemany(
                """
                INSERT OR REPLACE INTO questions
                (question_id, question_num, title, prompt, options_json, marks)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                question_rows,
            )

        s_count = conn.execute("SELECT COUNT(*) FROM students").fetchone()[0]
        q_count = conn.execute("SELECT COUNT(*) FROM questions").fetchone()[0]
        return {"students": s_count, "questions": q_count}
    finally:
        conn.close()


if __name__ == "__main__":
    default_db = Path(__file__).resolve().parent.parent / "data" / "exam.db"
    stats = initialize_and_seed_db(default_db, reset_exam_state=True)
    print(f"Initialized WAL database at {default_db}: {stats}")
