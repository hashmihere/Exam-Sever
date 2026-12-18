"""
V3 Concurrency Model: Event-Driven Asyncio TCP Exam Server (`server_async.py`).

Architecture:
- Single-threaded non-blocking event loop (`epoll` on Linux, `IOCP` via
  `ProactorEventLoop` on Windows, supporting thousands of concurrent sockets
  with minimal per-connection memory footprint ~4-8 KiB per coroutine).
- Disk commits are offloaded asynchronously to `DurableExamStore`'s background
  group-commit / WAL writer thread via non-blocking `asyncio.Future` notifications,
  so the event loop never stalls on `fsync()` while strictly preserving F5 durability!
"""

from __future__ import annotations

import asyncio
import socket
import sys
import threading
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from database.seed_db import initialize_and_seed_db
from server.cli_args import parse_server_args
from server.config import ServerConfig
from server.dashboard import start_dashboard_server
from server.handler import ConnectionContext, ExamProtocolHandler
from server.limits import OverloadAndLimitController
from server.metrics import ServerMetrics
from server.protocol import (
    FrameReadTimeoutError,
    PeerDisconnectedError,
    ProtocolError,
    STATUS_OK,
    apply_tcp_socket_options,
    build_error,
    encode_frame,
    read_frame_async,
    write_frame_async,
)
from server.session import SessionRegistry
from server.store import DurableExamStore


class AsyncExamServer:
    """V3: Event-driven asyncio TCP server implementation."""

    def __init__(self, config: ServerConfig) -> None:
        self.cfg = config
        self.metrics = ServerMetrics("V3_asyncio", log_path=config.metrics_log_path)
        self.store = DurableExamStore(
            db_path=config.db_path,
            flush_policy=config.flush_policy,
            group_commit_window_ms=config.group_commit_window_ms,
            group_commit_max_batch=config.group_commit_max_batch,
            exam_duration_sec=config.exam_duration_sec,
            preserve_timer_across_restart=config.preserve_timer_across_restart,
            metrics=self.metrics,
        )
        self.sessions = SessionRegistry()
        self.limits = OverloadAndLimitController(config)
        self.handler = ExamProtocolHandler(
            config=config,
            store=self.store,
            sessions=self.sessions,
            limits=self.limits,
            metrics=self.metrics,
        )

        self._server: asyncio.Server | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._dashboard = None
        self._bg_thread: threading.Thread | None = None
        self._closed = False
        self.bound_port: int = config.port

    def _create_listen_socket(self) -> socket.socket:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        apply_tcp_socket_options(
            sock,
            tcp_nodelay=self.cfg.tcp_nodelay,
            tcp_keepalive=self.cfg.tcp_keepalive,
            keepalive_idle_sec=self.cfg.keepalive_idle_sec,
            keepalive_interval_sec=self.cfg.keepalive_interval_sec,
            keepalive_probes=self.cfg.keepalive_probes,
            so_sndbuf=self.cfg.so_sndbuf,
            so_rcvbuf=self.cfg.so_rcvbuf,
        )
        sock.bind((self.cfg.host, self.cfg.port))
        sock.setblocking(False)
        self.bound_port = sock.getsockname()[1]
        return sock

    async def start_async(self) -> int:
        self._loop = asyncio.get_running_loop()
        sock = self._create_listen_socket()
        self._server = await asyncio.start_server(
            self._handle_client,
            sock=sock,
            backlog=self.cfg.backlog,
        )
        if self.cfg.dashboard_port > 0:
            self._dashboard = start_dashboard_server(
                self.cfg.host, self.cfg.dashboard_port, self.metrics.snapshot
            )
        return self.bound_port

    def start_background(self) -> int:
        """Runs the asyncio event loop in a dedicated background thread (useful for tests/harnesses)."""
        ready_ev = threading.Event()

        def _runner() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop
            loop.run_until_complete(self.start_async())
            ready_ev.set()
            try:
                loop.run_forever()
            finally:
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                loop.close()

        self._bg_thread = threading.Thread(target=_runner, name="V3AsyncEventLoop", daemon=True)
        self._bg_thread.start()
        ready_ev.wait(timeout=10.0)
        return self.bound_port

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer = writer.get_extra_info("peername") or ("0.0.0.0", 0)
        client_ip, client_port = str(peer[0]), int(peer[1])
        raw_sock: socket.socket | None = writer.get_extra_info("socket")

        admitted, reason = self.limits.try_admit_connection(client_ip)
        if not admitted:
            self.metrics.on_connection_rejected(reason)
            try:
                err = build_error(
                    reason,
                    f"Connection rejected by overload/NAT limiter ({reason})",
                    retry_after_ms=400,
                    req_type="CONNECT",
                )
                await write_frame_async(writer, err, write_timeout_sec=1.5)
            except Exception:
                pass
            finally:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:
                    pass
            return

        if raw_sock is not None:
            apply_tcp_socket_options(
                raw_sock,
                tcp_nodelay=self.cfg.tcp_nodelay,
                tcp_keepalive=self.cfg.tcp_keepalive,
                keepalive_idle_sec=self.cfg.keepalive_idle_sec,
                keepalive_interval_sec=self.cfg.keepalive_interval_sec,
                keepalive_probes=self.cfg.keepalive_probes,
                so_sndbuf=self.cfg.so_sndbuf,
                so_rcvbuf=self.cfg.so_rcvbuf,
            )

        self._writers.add(writer)
        self.metrics.on_accept()
        ctx = ConnectionContext(client_ip=client_ip, client_port=client_port)
        timed_out = False

        try:
            while not self._closed:
                idle_to = self.handler.current_timeout_for(ctx)
                msg = await read_frame_async(
                    reader,
                    idle_timeout_sec=idle_to,
                    body_timeout_sec=self.cfg.frame_body_timeout_sec,
                    max_frame_bytes=self.cfg.max_frame_bytes,
                )
                req_type = str(msg.get("type", "UNKNOWN")).upper()
                t0 = time.perf_counter()
                self.metrics.on_request_start()

                resp = await self.handler.process_async(msg, ctx)
                sent_bytes = await write_frame_async(
                    writer,
                    resp,
                    max_frame_bytes=self.cfg.max_frame_bytes,
                )
                lat_ms = (time.perf_counter() - t0) * 1000.0
                ok = resp.get("status") == STATUS_OK
                self.metrics.on_request_end(
                    req_type=req_type,
                    latency_ms=lat_ms,
                    ok=ok,
                    error_code="" if ok else str(resp.get("code", "ERR")),
                    req_bytes=len(encode_frame(msg, self.cfg.max_frame_bytes)),
                    resp_bytes=sent_bytes,
                )
                if self.cfg.server_closes_after_request:
                    break
        except FrameReadTimeoutError:
            timed_out = True
            try:
                err = build_error("TIMEOUT", "Idle or frame body read timeout", req_type="TIMEOUT")
                await write_frame_async(writer, err, write_timeout_sec=1.0)
            except Exception:
                pass
        except ProtocolError as exc:
            self.metrics.on_protocol_error()
            try:
                err = build_error("PROTOCOL_ERROR", str(exc), req_type="FRAME")
                await write_frame_async(writer, err, write_timeout_sec=1.0)
            except Exception:
                pass
        except (PeerDisconnectedError, asyncio.CancelledError):
            pass
        except Exception:
            self.metrics.on_protocol_error()
        finally:
            self._writers.discard(writer)
            self.limits.release_connection(client_ip, ctx.session_token)
            self.metrics.on_disconnect(timed_out=timed_out)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _shutdown_async(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
        writers = list(self._writers)
        self._writers.clear()
        for w in writers:
            try:
                w.close()
            except Exception:
                pass

    def stop(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._loop is not None and self._loop.is_running():
            fut = asyncio.run_coroutine_threadsafe(self._shutdown_async(), self._loop)
            try:
                fut.result(timeout=5.0)
            except Exception:
                pass
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._bg_thread is not None:
            self._bg_thread.join(timeout=5.0)
        if self._dashboard:
            try:
                self._dashboard.shutdown()
            except Exception:
                pass
        self.store.close()
        self.metrics.close()

    def serve_forever(self) -> None:
        async def _main() -> None:
            port = await self.start_async()
            print(
                f"[V3_asyncio] Listening on {self.cfg.host}:{port} "
                f"(backlog={self.cfg.backlog}, flush={self.cfg.flush_policy}, nodelay={self.cfg.tcp_nodelay})",
                flush=True,
            )
            assert self._server is not None
            async with self._server:
                await self._server.serve_forever()

        try:
            asyncio.run(_main())
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()


def main(argv: list[str] | None = None) -> None:
    cfg = parse_server_args("V3 Event-Driven Asyncio Online-Exam TCP Server", argv)
    if not cfg.skip_seed_on_start:
        initialize_and_seed_db(cfg.db_path, reset_exam_state=False)
    srv = AsyncExamServer(cfg)
    srv.serve_forever()


if __name__ == "__main__":
    main()
