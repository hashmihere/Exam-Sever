"""
Shared Application-Protocol Request Processor for V1, V2, and V3 Servers.

Keeping business and validation logic identical across Thread-per-Connection (V1),
Bounded Thread-Pool (V2), and Event-Driven Asyncio (V3) guarantees an apples-to-apples
transport and concurrency comparison in Experiment E1.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from server.config import ServerConfig
from server.limits import OverloadAndLimitController
from server.metrics import ServerMetrics
from server.protocol import (
    MSG_GET_PAPER,
    MSG_HEARTBEAT,
    MSG_LOGIN,
    MSG_PING_STATS,
    MSG_RESUME,
    MSG_SAVE,
    MSG_SUBMIT,
    VALID_MESSAGE_TYPES,
    build_ack,
    build_error,
)
from server.session import SessionRegistry
from server.store import DurableExamStore


@dataclass
class ConnectionContext:
    """Per-TCP-connection state tracked by the server."""

    client_ip: str
    client_port: int
    session_token: str | None = None
    student_id: str | None = None
    authenticated: bool = False


class ExamProtocolHandler:
    """Processes decoded protocol messages synchronously (V1/V2) or asynchronously (V3)."""

    def __init__(
        self,
        config: ServerConfig,
        store: DurableExamStore,
        sessions: SessionRegistry,
        limits: OverloadAndLimitController,
        metrics: ServerMetrics,
    ) -> None:
        self.cfg = config
        self.store = store
        self.sessions = sessions
        self.limits = limits
        self.metrics = metrics

    def current_timeout_for(self, ctx: ConnectionContext) -> float:
        """Uses shorter pre-auth timeout before LOGIN/RESUME, then full idle timeout."""
        return self.cfg.idle_timeout_sec if ctx.authenticated else self.cfg.pre_auth_timeout_sec

    @staticmethod
    def _extract_common(msg: dict[str, Any], ctx: ConnectionContext) -> tuple[str, int, str | None]:
        req_type = str(msg.get("type", "")).upper().strip()
        raw_seq = msg.get("seq", 0)
        try:
            seq = int(raw_seq)
        except (TypeError, ValueError):
            seq = 0
        token = msg.get("token") or msg.get("session_token") or ctx.session_token
        if token is not None:
            token = str(token)
        return req_type, seq, token

    # ------------------------------------------------------------------
    # Synchronous Request Execution (Used by V1 Threaded & V2 Pool)
    # ------------------------------------------------------------------

    def process_sync(self, msg: dict[str, Any], ctx: ConnectionContext) -> dict[str, Any]:
        req_type, seq, token = self._extract_common(msg, ctx)
        rem = self.store.remaining_exam_time()

        if req_type not in VALID_MESSAGE_TYPES:
            return build_error("UNKNOWN_TYPE", f"Unsupported message type '{req_type}'", seq, rem, req_type=req_type or "UNKNOWN")

        if req_type == MSG_PING_STATS:
            return build_ack(MSG_PING_STATS, seq, rem, data={"stats": self.metrics.snapshot()})

        allowed, reason, retry_ms = self.limits.try_begin_request(ctx.session_token)
        if not allowed:
            return build_error(reason, "Server busy or session rate limit reached", seq, rem, retry_after_ms=retry_ms, req_type=req_type)

        try:
            if req_type == MSG_LOGIN:
                student_id = str(msg.get("student_id", "")).strip()
                password = str(msg.get("password", ""))
                if not student_id or not password:
                    return build_error("BAD_REQUEST", "student_id and password required", seq, rem, req_type=req_type)

                res = self.store.login_sync(student_id, password, ctx.client_ip, seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)

                new_tok = res["session_token"]
                ok_up, up_reason = self.limits.upgrade_to_authenticated(
                    ctx.client_ip, new_tok, previous_token=ctx.session_token
                )
                if not ok_up:
                    return build_error(up_reason, "Too many active connections for this session", seq, rem, req_type=req_type)

                ctx.session_token = new_tok
                ctx.student_id = student_id
                ctx.authenticated = True
                self.sessions.register(new_tok, student_id, ctx.client_ip, seq=seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_LOGIN, seq, self.store.remaining_exam_time(), data=payload)

            if req_type == MSG_RESUME:
                if not token:
                    return build_error("AUTH_REQUIRED", "session token required for RESUME", seq, rem, req_type=req_type)
                res = self.store.resume_sync(token, ctx.client_ip, seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)

                ok_up, up_reason = self.limits.upgrade_to_authenticated(
                    ctx.client_ip, token, previous_token=ctx.session_token
                )
                if not ok_up:
                    return build_error(up_reason, "Too many active connections for this session", seq, rem, req_type=req_type)

                ctx.session_token = token
                ctx.student_id = res["student_id"]
                ctx.authenticated = True
                self.sessions.register(token, res["student_id"], ctx.client_ip, seq=seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_RESUME, seq, self.store.remaining_exam_time(), data=payload)

            # All remaining operations require a valid session token
            if not token:
                return build_error("AUTH_REQUIRED", f"{req_type} requires an active session token", seq, rem, req_type=req_type)

            if req_type == MSG_HEARTBEAT:
                if not self.sessions.touch_heartbeat(token, seq):
                    if not self.store.validate_heartbeat_sync(token):
                        return build_error("INVALID_SESSION", "Unknown session token", seq, rem, req_type=req_type)
                    self.sessions.register(token, ctx.student_id or "recovered", ctx.client_ip, seq=seq)
                return build_ack(MSG_HEARTBEAT, seq, self.store.remaining_exam_time(), data={"alive": True})

            if req_type == MSG_GET_PAPER:
                res = self.store.get_paper_sync(token)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_GET_PAPER, seq, self.store.remaining_exam_time(), data=payload)

            if req_type == MSG_SAVE:
                qid = str(msg.get("question_id", "")).strip()
                answer = msg.get("answer")
                if not qid or answer is None:
                    return build_error("BAD_REQUEST", "question_id and answer required", seq, rem, req_type=req_type)
                res = self.store.save_answer_sync(token, qid, str(answer), seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)
                self.sessions.touch_heartbeat(token, seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_SAVE, seq, self.store.remaining_exam_time(), data=payload)

            if req_type == MSG_SUBMIT:
                res = self.store.submit_sync(token, seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)
                self.sessions.touch_heartbeat(token, seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_SUBMIT, seq, self.store.remaining_exam_time(), data=payload)

            return build_error("UNKNOWN_TYPE", f"Unhandled message type '{req_type}'", seq, rem, req_type=req_type)
        finally:
            self.limits.end_request()

    # ------------------------------------------------------------------
    # Asynchronous Request Execution (Used by V3 Event-Driven Asyncio)
    # ------------------------------------------------------------------

    async def process_async(self, msg: dict[str, Any], ctx: ConnectionContext) -> dict[str, Any]:
        req_type, seq, token = self._extract_common(msg, ctx)
        rem = self.store.remaining_exam_time()

        if req_type not in VALID_MESSAGE_TYPES:
            return build_error("UNKNOWN_TYPE", f"Unsupported message type '{req_type}'", seq, rem, req_type=req_type or "UNKNOWN")

        if req_type == MSG_PING_STATS:
            return build_ack(MSG_PING_STATS, seq, rem, data={"stats": self.metrics.snapshot()})

        allowed, reason, retry_ms = self.limits.try_begin_request(ctx.session_token)
        if not allowed:
            return build_error(reason, "Server busy or session rate limit reached", seq, rem, retry_after_ms=retry_ms, req_type=req_type)

        try:
            if req_type == MSG_LOGIN:
                student_id = str(msg.get("student_id", "")).strip()
                password = str(msg.get("password", ""))
                if not student_id or not password:
                    return build_error("BAD_REQUEST", "student_id and password required", seq, rem, req_type=req_type)

                res = await self.store.login_async(student_id, password, ctx.client_ip, seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)

                new_tok = res["session_token"]
                ok_up, up_reason = self.limits.upgrade_to_authenticated(
                    ctx.client_ip, new_tok, previous_token=ctx.session_token
                )
                if not ok_up:
                    return build_error(up_reason, "Too many active connections for this session", seq, rem, req_type=req_type)

                ctx.session_token = new_tok
                ctx.student_id = student_id
                ctx.authenticated = True
                self.sessions.register(new_tok, student_id, ctx.client_ip, seq=seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_LOGIN, seq, self.store.remaining_exam_time(), data=payload)

            if req_type == MSG_RESUME:
                if not token:
                    return build_error("AUTH_REQUIRED", "session token required for RESUME", seq, rem, req_type=req_type)
                res = await self.store.resume_async(token, ctx.client_ip, seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)

                ok_up, up_reason = self.limits.upgrade_to_authenticated(
                    ctx.client_ip, token, previous_token=ctx.session_token
                )
                if not ok_up:
                    return build_error(up_reason, "Too many active connections for this session", seq, rem, req_type=req_type)

                ctx.session_token = token
                ctx.student_id = res["student_id"]
                ctx.authenticated = True
                self.sessions.register(token, res["student_id"], ctx.client_ip, seq=seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_RESUME, seq, self.store.remaining_exam_time(), data=payload)

            if not token:
                return build_error("AUTH_REQUIRED", f"{req_type} requires an active session token", seq, rem, req_type=req_type)

            if req_type == MSG_HEARTBEAT:
                if not self.sessions.touch_heartbeat(token, seq):
                    valid = await asyncio.to_thread(self.store.validate_heartbeat_sync, token)
                    if not valid:
                        return build_error("INVALID_SESSION", "Unknown session token", seq, rem, req_type=req_type)
                    self.sessions.register(token, ctx.student_id or "recovered", ctx.client_ip, seq=seq)
                return build_ack(MSG_HEARTBEAT, seq, self.store.remaining_exam_time(), data={"alive": True})

            if req_type == MSG_GET_PAPER:
                res = await self.store.get_paper_async(token)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_GET_PAPER, seq, self.store.remaining_exam_time(), data=payload)

            if req_type == MSG_SAVE:
                qid = str(msg.get("question_id", "")).strip()
                answer = msg.get("answer")
                if not qid or answer is None:
                    return build_error("BAD_REQUEST", "question_id and answer required", seq, rem, req_type=req_type)
                res = await self.store.save_answer_async(token, qid, str(answer), seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)
                self.sessions.touch_heartbeat(token, seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_SAVE, seq, self.store.remaining_exam_time(), data=payload)

            if req_type == MSG_SUBMIT:
                res = await self.store.submit_async(token, seq)
                if not res["ok"]:
                    return build_error(res["code"], res["message"], seq, rem, req_type=req_type)
                self.sessions.touch_heartbeat(token, seq)
                payload = {k: v for k, v in res.items() if k != "ok"}
                return build_ack(MSG_SUBMIT, seq, self.store.remaining_exam_time(), data=payload)

            return build_error("UNKNOWN_TYPE", f"Unhandled message type '{req_type}'", seq, rem, req_type=req_type)
        finally:
            self.limits.end_request()
