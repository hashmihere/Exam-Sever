"""
V1 Concurrency Model: Thread-per-Connection TCP Exam Server (`server_threaded.py`).

Architecture:
- A dedicated accept loop drains the kernel listen queue (`listen(config.backlog)`).
- Every admitted TCP client socket spawns one dedicated OS thread (`daemon=True`).
- Thread stack size is tuned to 256 KiB so up to 2,000 concurrent threads can run
  on commodity RAM without immediate virtual-memory exhaustion, allowing Experiment E1
  to measure real OS context-switch and thread-allocation overhead versus V3 asyncio.
"""

from __future__ import annotations

import socket
import sys
import threading
import time
from pathlib import Path

# Allow running directly as `python server/server_threaded.py`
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
    read_frame_sync,
    write_frame_sync,
)
from server.session import SessionRegistry
from server.store import DurableExamStore

try:
    threading.stack_size(256 * 1024)
except (ValueError, RuntimeError):
    pass


class ThreadedExamServer:
    """V1: Thread-per-connection TCP server implementation."""

    def __init__(self, config: ServerConfig) -> None:
        self.cfg = config
        self.metrics = ServerMetrics("V1_threaded", log_path=config.metrics_log_path)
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

        self._listen_sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._client_socks: set[socket.socket] = set()
        self._socks_lock = threading.Lock()
        self._dashboard = None
        self.bound_port: int = config.port

    def start_background(self) -> int:
        """Binds listening socket immediately and launches accept loop in a background thread."""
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
        sock.listen(self.cfg.backlog)
        sock.settimeout(0.5)
        self._listen_sock = sock
        self.bound_port = sock.getsockname()[1]

        if self.cfg.dashboard_port > 0:
            self._dashboard = start_dashboard_server(
                self.cfg.host, self.cfg.dashboard_port, self.metrics.snapshot
            )

        t = threading.Thread(target=self._accept_loop, name="V1AcceptThread", daemon=True)
        t.start()
        self._accept_thread = t
        return self.bound_port

    def serve_forever(self) -> None:
        port = self.start_background()
        print(
            f"[V1_threaded] Listening on {self.cfg.host}:{port} "
            f"(backlog={self.cfg.backlog}, flush={self.cfg.flush_policy}, nodelay={self.cfg.tcp_nodelay})",
            flush=True,
        )
        try:
            while not self._stop_event.is_set():
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def _accept_loop(self) -> None:
        assert self._listen_sock is not None
        while not self._stop_event.is_set():
            try:
                conn, addr = self._listen_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            client_ip, client_port = addr[0], addr[1]
            admitted, reason = self.limits.try_admit_connection(client_ip)
            if not admitted:
                self.metrics.on_connection_rejected(reason)
                try:
                    apply_tcp_socket_options(conn, tcp_nodelay=True, tcp_keepalive=False)
                    err = build_error(
                        reason,
                        f"Connection rejected by overload/NAT limiter ({reason})",
                        retry_after_ms=400,
                        req_type="CONNECT",
                    )
                    write_frame_sync(conn, err, write_timeout_sec=1.5)
                except Exception:
                    pass
                finally:
                    try:
                        conn.close()
                    except Exception:
                        pass
                continue

            apply_tcp_socket_options(
                conn,
                tcp_nodelay=self.cfg.tcp_nodelay,
                tcp_keepalive=self.cfg.tcp_keepalive,
                keepalive_idle_sec=self.cfg.keepalive_idle_sec,
                keepalive_interval_sec=self.cfg.keepalive_interval_sec,
                keepalive_probes=self.cfg.keepalive_probes,
                so_sndbuf=self.cfg.so_sndbuf,
                so_rcvbuf=self.cfg.so_rcvbuf,
            )
            with self._socks_lock:
                self._client_socks.add(conn)
            self.metrics.on_accept()

            worker = threading.Thread(
                target=self._handle_client,
                args=(conn, client_ip, client_port),
                daemon=True,
            )
            worker.start()

    def _handle_client(self, conn: socket.socket, client_ip: str, client_port: int) -> None:
        ctx = ConnectionContext(client_ip=client_ip, client_port=client_port)
        timed_out = False
        try:
            while not self._stop_event.is_set():
                idle_to = self.handler.current_timeout_for(ctx)
                msg = read_frame_sync(
                    conn,
                    idle_timeout_sec=idle_to,
                    body_timeout_sec=self.cfg.frame_body_timeout_sec,
                    max_frame_bytes=self.cfg.max_frame_bytes,
                )
                req_type = str(msg.get("type", "UNKNOWN")).upper()
                t0 = time.perf_counter()
                self.metrics.on_request_start()

                resp = self.handler.process_sync(msg, ctx)
                sent_bytes = write_frame_sync(
                    conn,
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
                write_frame_sync(conn, err, write_timeout_sec=1.0)
            except Exception:
                pass
        except ProtocolError as exc:
            self.metrics.on_protocol_error()
            try:
                err = build_error("PROTOCOL_ERROR", str(exc), req_type="FRAME")
                write_frame_sync(conn, err, write_timeout_sec=1.0)
            except Exception:
                pass
        except PeerDisconnectedError:
            pass
        except Exception:
            self.metrics.on_protocol_error()
        finally:
            self.limits.release_connection(client_ip, ctx.session_token)
            self.metrics.on_disconnect(timed_out=timed_out)
            with self._socks_lock:
                self._client_socks.discard(conn)
            try:
                conn.close()
            except Exception:
                pass

    def stop(self) -> None:
        if self._stop_event.is_set():
            return
        self._stop_event.set()
        if self._listen_sock:
            try:
                self._listen_sock.close()
            except Exception:
                pass
        with self._socks_lock:
            socks = list(self._client_socks)
            self._client_socks.clear()
        for s in socks:
            try:
                s.close()
            except Exception:
                pass
        if self._dashboard:
            try:
                self._dashboard.shutdown()
            except Exception:
                pass
        self.store.close()
        self.metrics.close()


def main(argv: list[str] | None = None) -> None:
    cfg = parse_server_args("V1 Thread-per-Connection Online-Exam TCP Server", argv)
    if not cfg.skip_seed_on_start:
        initialize_and_seed_db(cfg.db_path, reset_exam_state=False)
    srv = ThreadedExamServer(cfg)
    srv.serve_forever()


if __name__ == "__main__":
    main()
