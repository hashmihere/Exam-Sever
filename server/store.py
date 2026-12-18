"""
Durable SQLite WAL Storage Engine with Configurable Flush Policies (F3, F4, F5).

Guarantees:
1. WAL Mode (`PRAGMA journal_mode=WAL`) + Foreign Keys (`PRAGMA foreign_keys=ON`).
2. Never acknowledges SAVE or SUBMIT before SQLite `COMMIT` completes on disk (F5).
3. Idempotent SAVE and SUBMIT (F4):
   - Repeated SAVE with an already-processed `(session_id, client_seq)` returns
     `duplicate=True` without creating duplicate rows or mutating state.
   - Out-of-order stale retries (older `client_seq` for a question already updated
     by a newer `client_seq`) never overwrite newer answers.
   - Repeated SUBMIT returns the original durable submission receipt (`duplicate=True`).
4. Three flush policies for Experiment E3 comparison:
   - `per_save_full`: `PRAGMA synchronous=FULL`, every write commits in its own individual
     disk transaction (`batch=1`, full fsync per operation).
   - `wal_normal`: `PRAGMA synchronous=NORMAL`, individual commits without batch coalescing.
   - `group_commit`: `PRAGMA synchronous=FULL`, coalesces concurrent writes arriving within
     `group_commit_window_ms` (e.g., 8 ms, up to 128 ops) into a single `COMMIT` fsync,
     notifying all waiting threads/coroutines only *after* `conn.commit()` succeeds.
5. Crash & Restart Recovery (E5):
   - Persists authoritative exam deadline in `exam_meta` so mid-exam server restarts keep
     consistent `remaining_time` and restore all sessions, saved answers, and submissions.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import queue
import secrets
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from database.seed_db import SCHEMA_PATH, hash_password
from server.config import FlushPolicy
from server.metrics import ServerMetrics


@dataclass
class _WriteRequest:
    fn: Callable[[sqlite3.Connection], Any]
    sync_event: threading.Event | None = None
    async_loop: asyncio.AbstractEventLoop | None = None
    async_future: asyncio.Future | None = None
    result: Any = None
    error: BaseException | None = None


class DurableExamStore:
    """Thread-safe and asyncio-compatible SQLite WAL storage manager."""

    def __init__(
        self,
        db_path: str | Path,
        flush_policy: FlushPolicy = "group_commit",
        group_commit_window_ms: float = 8.0,
        group_commit_max_batch: int = 128,
        exam_duration_sec: float = 3600.0,
        preserve_timer_across_restart: bool = True,
        metrics: ServerMetrics | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.flush_policy: FlushPolicy = flush_policy
        self.group_commit_window_sec = max(0.0, group_commit_window_ms / 1000.0)
        self.group_commit_max_batch = max(1, group_commit_max_batch)
        self.metrics = metrics

        self._local = threading.local()
        self._reader_conns: list[sqlite3.Connection] = []
        self._reader_lock = threading.Lock()

        # Cached immutable exam paper for fast reads after initial DB load
        self._paper_cache: list[dict[str, Any]] | None = None

        # Bootstrap schema and exam clock metadata synchronously before starting worker
        init_conn = self._open_connection(is_writer=True)
        try:
            schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
            init_conn.executescript(schema_sql)
            init_conn.execute(
                """
                CREATE TABLE IF NOT EXISTS exam_meta (
                    meta_key   TEXT PRIMARY KEY,
                    meta_value TEXT NOT NULL
                );
                """
            )
            now = time.time()
            row = init_conn.execute(
                "SELECT meta_value FROM exam_meta WHERE meta_key = 'exam_deadline'"
            ).fetchone()
            if row and preserve_timer_across_restart:
                loaded_deadline = float(row[0])
                # If an old expired DB is reused beyond deadline, only keep if still active
                if loaded_deadline > now:
                    self.exam_deadline = loaded_deadline
                else:
                    self.exam_deadline = now + exam_duration_sec
                    with init_conn:
                        init_conn.execute(
                            "INSERT OR REPLACE INTO exam_meta (meta_key, meta_value) VALUES ('exam_deadline', ?)",
                            (str(self.exam_deadline),),
                        )
            else:
                self.exam_deadline = now + exam_duration_sec
                with init_conn:
                    init_conn.execute(
                        "INSERT OR REPLACE INTO exam_meta (meta_key, meta_value) VALUES ('exam_deadline', ?)",
                        (str(self.exam_deadline),),
                    )
        finally:
            init_conn.close()

        self._write_queue: queue.Queue[_WriteRequest | None] = queue.Queue()
        self._closed = False
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name="SQLiteDurableCommitWorker",
            daemon=True,
        )
        self._writer_thread.start()

    def _open_connection(self, is_writer: bool = False) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 30000;")
        if is_writer:
            if self.flush_policy in ("per_save_full", "group_commit"):
                conn.execute("PRAGMA synchronous = FULL;")
            else:
                conn.execute("PRAGMA synchronous = NORMAL;")
        else:
            conn.execute("PRAGMA synchronous = NORMAL;")
        return conn

    def _get_reader(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._open_connection(is_writer=False)
            self._local.conn = conn
            with self._reader_lock:
                self._reader_conns.append(conn)
        return conn

    def remaining_exam_time(self, now: float | None = None) -> float:
        t = now if now is not None else time.time()
        return max(0.0, self.exam_deadline - t)

    # ------------------------------------------------------------------
    # Background Durable Writer Loop (Supports Per-Save & Group-Commit)
    # ------------------------------------------------------------------

    def _writer_loop(self) -> None:
        conn = self._open_connection(is_writer=True)
        try:
            while True:
                first = self._write_queue.get()
                if first is None:
                    break

                batch = [first]
                if self.flush_policy == "group_commit" and self.group_commit_max_batch > 1:
                    deadline = time.monotonic() + self.group_commit_window_sec
                    while len(batch) < self.group_commit_max_batch:
                        rem = deadline - time.monotonic()
                        if rem <= 0:
                            # Drain any immediately queued items without waiting further
                            try:
                                item = self._write_queue.get_nowait()
                            except queue.Empty:
                                break
                        else:
                            try:
                                item = self._write_queue.get(timeout=rem)
                            except queue.Empty:
                                break

                        if item is None:
                            self._write_queue.put(None)
                            break
                        batch.append(item)

                if self.flush_policy == "group_commit" and len(batch) > 0:
                    self._execute_batch_commit(conn, batch)
                else:
                    # per_save_full or wal_normal: commit each operation individually
                    for req in batch:
                        self._execute_batch_commit(conn, [req])
        finally:
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            except Exception:
                pass
            conn.close()

    def _execute_batch_commit(self, conn: sqlite3.Connection, batch: list[_WriteRequest]) -> None:
        """
        Executes all operations in `batch` inside a single atomic transaction using
        SAVEPOINT isolation per operation so one logical validation error rolls back
        only that item while valid operations commit durably together.
        Crucially (F5): callers are notified ONLY AFTER `COMMIT` completes on disk.
        """
        try:
            conn.execute("BEGIN IMMEDIATE;")
            for idx, req in enumerate(batch):
                sp_name = f"sp_{idx}"
                try:
                    conn.execute(f"SAVEPOINT {sp_name};")
                    req.result = req.fn(conn)
                    conn.execute(f"RELEASE SAVEPOINT {sp_name};")
                except BaseException as exc:
                    conn.execute(f"ROLLBACK TO SAVEPOINT {sp_name};")
                    conn.execute(f"RELEASE SAVEPOINT {sp_name};")
                    req.error = exc
            conn.execute("COMMIT;")
            if self.metrics and len(batch) > 0:
                self.metrics.on_group_commit(len(batch))
        except BaseException as commit_exc:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
            for req in batch:
                if req.error is None:
                    req.error = commit_exc

        # Notify callers ONLY AFTER durable COMMIT has finished
        for req in batch:
            if req.sync_event is not None:
                req.sync_event.set()
            elif req.async_loop is not None and req.async_future is not None:
                req.async_loop.call_soon_threadsafe(self._resolve_future, req)

    @staticmethod
    def _resolve_future(req: _WriteRequest) -> None:
        fut = req.async_future
        if fut is None or fut.done():
            return
        if req.error is not None:
            fut.set_exception(req.error)
        else:
            fut.set_result(req.result)

    def _submit_write_sync(self, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        if self._closed:
            raise RuntimeError("DurableExamStore is closed")
        ev = threading.Event()
        req = _WriteRequest(fn=fn, sync_event=ev)
        self._write_queue.put(req)
        ev.wait()
        if req.error is not None:
            raise req.error
        return req.result

    async def _submit_write_async(self, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        if self._closed:
            raise RuntimeError("DurableExamStore is closed")
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        req = _WriteRequest(fn=fn, async_loop=loop, async_future=fut)
        self._write_queue.put(req)
        return await fut

    # ------------------------------------------------------------------
    # Read & Write Domain Operations (Sync + Async Frontends)
    # ------------------------------------------------------------------

    def _build_login_tx(
        self, student_id: str, password: str, client_ip: str, seq: int
    ) -> Callable[[sqlite3.Connection], dict[str, Any]]:
        expected_hash = hash_password(student_id, password)
        now = time.time()

        def _tx(conn: sqlite3.Connection) -> dict[str, Any]:
            stu = conn.execute(
                "SELECT student_id, full_name, password_hash, client_group FROM students WHERE student_id = ?",
                (student_id,),
            ).fetchone()
            if stu is None or stu["password_hash"] != expected_hash:
                return {"ok": False, "code": "AUTH_FAILED", "message": "Invalid student_id or password"}

            existing = conn.execute(
                """
                SELECT session_id, session_token, status, last_client_seq, reconnect_count
                FROM exam_sessions WHERE student_id = ?
                """,
                (student_id,),
            ).fetchone()

            if existing is not None:
                session_id = existing["session_id"]
                token = existing["session_token"]
                status = existing["status"]
                new_seq = max(int(existing["last_client_seq"]), int(seq))
                conn.execute(
                    """
                    UPDATE exam_sessions
                    SET last_seen_at = ?, client_ip = ?, last_client_seq = ?
                    WHERE session_id = ?
                    """,
                    (now, client_ip, new_seq, session_id),
                )
                saved_count = conn.execute(
                    "SELECT COUNT(*) FROM student_answers WHERE session_id = ?",
                    (session_id,),
                ).fetchone()[0]
                return {
                    "ok": True,
                    "session_id": session_id,
                    "session_token": token,
                    "student_name": stu["full_name"],
                    "client_group": stu["client_group"],
                    "exam_status": status,
                    "saved_answer_count": saved_count,
                    "resumed_existing": True,
                }

            session_id = str(uuid.uuid4())
            token = secrets.token_urlsafe(24)
            conn.execute(
                """
                INSERT INTO exam_sessions
                (session_id, student_id, session_token, client_ip, created_at, last_seen_at, status, last_client_seq)
                VALUES (?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                """,
                (session_id, student_id, token, client_ip, now, now, int(seq)),
            )
            return {
                "ok": True,
                "session_id": session_id,
                "session_token": token,
                "student_name": stu["full_name"],
                "client_group": stu["client_group"],
                "exam_status": "ACTIVE",
                "saved_answer_count": 0,
                "resumed_existing": False,
            }

        return _tx

    def login_sync(self, student_id: str, password: str, client_ip: str, seq: int) -> dict[str, Any]:
        return self._submit_write_sync(self._build_login_tx(student_id, password, client_ip, seq))

    async def login_async(self, student_id: str, password: str, client_ip: str, seq: int) -> dict[str, Any]:
        return await self._submit_write_async(self._build_login_tx(student_id, password, client_ip, seq))

    def get_paper_sync(self, session_token: str) -> dict[str, Any]:
        conn = self._get_reader()
        sess = conn.execute(
            "SELECT session_id, status FROM exam_sessions WHERE session_token = ?",
            (session_token,),
        ).fetchone()
        if sess is None:
            return {"ok": False, "code": "INVALID_SESSION", "message": "Unknown session token"}

        if self._paper_cache is None:
            rows = conn.execute(
                """
                SELECT question_id, question_num, title, prompt, options_json, marks
                FROM questions ORDER BY question_num ASC
                """
            ).fetchall()
            self._paper_cache = [
                {
                    "question_id": r["question_id"],
                    "question_num": r["question_num"],
                    "title": r["title"],
                    "prompt": r["prompt"],
                    "options": json.loads(r["options_json"]),
                    "marks": r["marks"],
                }
                for r in rows
            ]
        return {
            "ok": True,
            "exam_status": sess["status"],
            "question_count": len(self._paper_cache),
            "questions": self._paper_cache,
        }

    async def get_paper_async(self, session_token: str) -> dict[str, Any]:
        # Fast read once paper is cached; falls back to thread on initial cache miss
        if self._paper_cache is not None:
            return await asyncio.to_thread(self.get_paper_sync, session_token)
        return await asyncio.to_thread(self.get_paper_sync, session_token)

    def _build_save_tx(
        self, session_token: str, question_id: str, answer_text: str, seq: int
    ) -> Callable[[sqlite3.Connection], dict[str, Any]]:
        now = time.time()
        ans_hash = hashlib.sha256(f"{question_id}::{answer_text}".encode("utf-8")).hexdigest()[:16]

        def _tx(conn: sqlite3.Connection) -> dict[str, Any]:
            if self.remaining_exam_time(now) <= 0:
                return {"ok": False, "code": "EXAM_EXPIRED", "message": "Exam timer has expired"}

            sess = conn.execute(
                "SELECT session_id, status, last_client_seq FROM exam_sessions WHERE session_token = ?",
                (session_token,),
            ).fetchone()
            if sess is None:
                return {"ok": False, "code": "INVALID_SESSION", "message": "Unknown session token"}
            if sess["status"] == "SUBMITTED":
                return {"ok": False, "code": "ALREADY_SUBMITTED", "message": "Exam already submitted"}

            session_id = sess["session_id"]

            # 1. Strict idempotency check: has this exact (session_id, client_seq) been processed?
            dup = conn.execute(
                "SELECT question_id, answer_hash, processed_at FROM processed_saves WHERE session_id = ? AND client_seq = ?",
                (session_id, int(seq)),
            ).fetchone()
            if dup is not None:
                return {
                    "ok": True,
                    "duplicate": True,
                    "question_id": dup["question_id"],
                    "saved_at": dup["processed_at"],
                    "answer_hash": dup["answer_hash"],
                }

            # Verify question exists
            q_exists = conn.execute(
                "SELECT 1 FROM questions WHERE question_id = ?",
                (question_id,),
            ).fetchone()
            if q_exists is None:
                return {"ok": False, "code": "INVALID_QUESTION", "message": f"Unknown question {question_id}"}

            # Record in processed_saves first
            conn.execute(
                """
                INSERT INTO processed_saves (session_id, client_seq, question_id, answer_hash, processed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (session_id, int(seq), question_id, ans_hash, now),
            )

            # Upsert student_answers ONLY if incoming client_seq >= existing client_seq for that question
            cur_ans = conn.execute(
                "SELECT client_seq, update_count FROM student_answers WHERE session_id = ? AND question_id = ?",
                (session_id, question_id),
            ).fetchone()
            if cur_ans is None:
                conn.execute(
                    """
                    INSERT INTO student_answers
                    (session_id, question_id, answer_text, client_seq, saved_at, update_count)
                    VALUES (?, ?, ?, ?, ?, 1)
                    """,
                    (session_id, question_id, answer_text, int(seq), now),
                )
            elif int(seq) >= int(cur_ans["client_seq"]):
                conn.execute(
                    """
                    UPDATE student_answers
                    SET answer_text = ?, client_seq = ?, saved_at = ?, update_count = update_count + 1
                    WHERE session_id = ? AND question_id = ?
                    """,
                    (answer_text, int(seq), now, session_id, question_id),
                )

            new_last_seq = max(int(sess["last_client_seq"]), int(seq))
            conn.execute(
                "UPDATE exam_sessions SET last_seen_at = ?, last_client_seq = ? WHERE session_id = ?",
                (now, new_last_seq, session_id),
            )
            return {
                "ok": True,
                "duplicate": False,
                "question_id": question_id,
                "saved_at": round(now, 3),
                "answer_hash": ans_hash,
            }

        return _tx

    def save_answer_sync(
        self, session_token: str, question_id: str, answer_text: str, seq: int
    ) -> dict[str, Any]:
        return self._submit_write_sync(self._build_save_tx(session_token, question_id, answer_text, seq))

    async def save_answer_async(
        self, session_token: str, question_id: str, answer_text: str, seq: int
    ) -> dict[str, Any]:
        return await self._submit_write_async(
            self._build_save_tx(session_token, question_id, answer_text, seq)
        )

    def _build_resume_tx(
        self, session_token: str, client_ip: str, seq: int
    ) -> Callable[[sqlite3.Connection], dict[str, Any]]:
        now = time.time()

        def _tx(conn: sqlite3.Connection) -> dict[str, Any]:
            sess = conn.execute(
                """
                SELECT session_id, student_id, status, last_client_seq, reconnect_count
                FROM exam_sessions WHERE session_token = ?
                """,
                (session_token,),
            ).fetchone()
            if sess is None:
                return {"ok": False, "code": "INVALID_SESSION", "message": "Cannot resume unknown session"}

            session_id = sess["session_id"]
            new_reconnects = int(sess["reconnect_count"]) + 1
            new_seq = max(int(sess["last_client_seq"]), int(seq))
            conn.execute(
                """
                UPDATE exam_sessions
                SET last_seen_at = ?, client_ip = ?, reconnect_count = ?, last_client_seq = ?
                WHERE session_id = ?
                """,
                (now, client_ip, new_reconnects, new_seq, session_id),
            )

            ans_rows = conn.execute(
                """
                SELECT question_id, answer_text, client_seq, saved_at
                FROM student_answers WHERE session_id = ?
                ORDER BY question_id ASC
                """,
                (session_id,),
            ).fetchall()
            saved_answers = {
                r["question_id"]: {
                    "answer": r["answer_text"],
                    "seq": r["client_seq"],
                    "saved_at": round(r["saved_at"], 3),
                }
                for r in ans_rows
            }

            sub_row = conn.execute(
                "SELECT submission_id, receipt_hash, submitted_at FROM submissions WHERE session_id = ?",
                (session_id,),
            ).fetchone()

            return {
                "ok": True,
                "student_id": sess["student_id"],
                "session_id": session_id,
                "exam_status": sess["status"],
                "last_server_seq": new_seq,
                "reconnect_count": new_reconnects,
                "saved_answers": saved_answers,
                "saved_count": len(saved_answers),
                "submission": {
                    "submission_id": sub_row["submission_id"],
                    "receipt_hash": sub_row["receipt_hash"],
                    "submitted_at": round(sub_row["submitted_at"], 3),
                }
                if sub_row
                else None,
            }

        return _tx

    def resume_sync(self, session_token: str, client_ip: str, seq: int) -> dict[str, Any]:
        return self._submit_write_sync(self._build_resume_tx(session_token, client_ip, seq))

    async def resume_async(self, session_token: str, client_ip: str, seq: int) -> dict[str, Any]:
        return await self._submit_write_async(self._build_resume_tx(session_token, client_ip, seq))

    def _build_submit_tx(self, session_token: str, seq: int) -> Callable[[sqlite3.Connection], dict[str, Any]]:
        now = time.time()

        def _tx(conn: sqlite3.Connection) -> dict[str, Any]:
            sess = conn.execute(
                "SELECT session_id, student_id, status, last_client_seq FROM exam_sessions WHERE session_token = ?",
                (session_token,),
            ).fetchone()
            if sess is None:
                return {"ok": False, "code": "INVALID_SESSION", "message": "Unknown session token"}

            session_id = sess["session_id"]
            student_id = sess["student_id"]

            # Idempotent check: if already submitted, return exact original receipt!
            existing_sub = conn.execute(
                """
                SELECT submission_id, answer_count, receipt_hash, submitted_at
                FROM submissions WHERE session_id = ?
                """,
                (session_id,),
            ).fetchone()
            if existing_sub is not None:
                return {
                    "ok": True,
                    "duplicate": True,
                    "submission_id": existing_sub["submission_id"],
                    "answer_count": existing_sub["answer_count"],
                    "receipt_hash": existing_sub["receipt_hash"],
                    "submitted_at": round(existing_sub["submitted_at"], 3),
                }

            # Allow brief 5s grace window at deadline for in-flight packets, else reject expired
            if self.remaining_exam_time(now) <= -5.0:
                return {"ok": False, "code": "EXAM_EXPIRED", "message": "Submission deadline passed"}

            ans_rows = conn.execute(
                "SELECT question_id, answer_text FROM student_answers WHERE session_id = ? ORDER BY question_id ASC",
                (session_id,),
            ).fetchall()
            digest_input = "|".join(f"{r['question_id']}={r['answer_text']}" for r in ans_rows)
            receipt_hash = hashlib.sha256(
                f"{session_id}::{student_id}::{digest_input}".encode("utf-8")
            ).hexdigest()[:24]
            submission_id = str(uuid.uuid4())

            conn.execute(
                """
                INSERT INTO submissions
                (submission_id, session_id, student_id, client_seq, answer_count, receipt_hash, submitted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (submission_id, session_id, student_id, int(seq), len(ans_rows), receipt_hash, now),
            )
            new_seq = max(int(sess["last_client_seq"]), int(seq))
            conn.execute(
                "UPDATE exam_sessions SET status = 'SUBMITTED', last_seen_at = ?, last_client_seq = ? WHERE session_id = ?",
                (now, new_seq, session_id),
            )
            return {
                "ok": True,
                "duplicate": False,
                "submission_id": submission_id,
                "answer_count": len(ans_rows),
                "receipt_hash": receipt_hash,
                "submitted_at": round(now, 3),
            }

        return _tx

    def submit_sync(self, session_token: str, seq: int) -> dict[str, Any]:
        return self._submit_write_sync(self._build_submit_tx(session_token, seq))

    async def submit_async(self, session_token: str, seq: int) -> dict[str, Any]:
        return await self._submit_write_async(self._build_submit_tx(session_token, seq))

    def validate_heartbeat_sync(self, session_token: str) -> bool:
        """Fast WAL read check confirming session token exists without disk write overhead."""
        conn = self._get_reader()
        row = conn.execute(
            "SELECT 1 FROM exam_sessions WHERE session_token = ?",
            (session_token,),
        ).fetchone()
        return row is not None

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._write_queue.put(None)
        self._writer_thread.join(timeout=10.0)
        with self._reader_lock:
            for c in self._reader_conns:
                try:
                    c.close()
                except Exception:
                    pass
            self._reader_conns.clear()
