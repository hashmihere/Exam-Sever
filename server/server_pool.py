"""
V2 Concurrency Model (Bonus Comparison): Bounded Thread-Pool TCP Server (`server_pool.py`).

Engineering Note:
- With persistent TCP connections (2,000 clients staying connected for 60 minutes),
  handing an entire connection loop to a fixed 128-thread pool would immediately deadlock
  the 129th client!
- Therefore, V2 uses `selectors.DefaultSelector` to watch idle persistent sockets and
  dispatches *per-frame work units* to a bounded `ThreadPoolExecutor(max_workers=K)`,
  re-registering the socket with the selector once its response is written.
- Note on Windows CPython: `selectors.SelectSelector` uses WinSock `select()` which has a
  hard 512-socket `FD_SETSIZE` ceiling per selector; V2 shards across multiple selector
  loops automatically so it scales cleanly to 2,000+ connections on both Windows and Linux!
"""

from __future__ import annotations

import selectors
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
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
    read_frame_sync,
    write_frame_sync,
)
from server.session import SessionRegistry
from server.store import DurableExamStore


@dataclass
class _PooledConn:
    sock: socket.socket
    ctx: ConnectionContext
    shard_idx: int
    last_active_mono: float
    busy: bool = False


class _SelectorShard:
    """One selector shard (capped well below Windows 512 FD_SETSIZE limit)."""

    def __init__(self, shard_idx: int, on_readable, on_idle_sweep) -> None:
        self.shard_idx = shard_idx
        self.sel = selectors.DefaultSelector()
        self._lock = threading.Lock()
        self._pending_register: list[_PooledConn] = []
        self._conns: dict[socket.socket, _PooledConn] = {}
        self._on_readable = on_readable
        self._on_idle_sweep = on_idle_sweep

    def enqueue_register(self, pc: _PooledConn) -> None:
        with self._lock:
            self._pending_register.append(pc)

    def remove(self, pc: _PooledConn) -> None:
        with self._lock:
            self._conns.pop(pc.sock, None)
            try:
                self.sel.unregister(pc.sock)
            except Exception:
                pass

    def close_all(self) -> None:
        with self._lock:
            conns = list(self._conns.values()) + list(self._pending_register)
            self._conns.clear()
            self._pending_register.clear()
        for pc in conns:
            try:
                self.sel.unregister(pc.sock)
            except Exception:
                pass
            try:
                pc.sock.close()
            except Exception:
                pass
        try:
            self.sel.close()
        except Exception:
            pass

    def loop(self, stop_event: threading.Event) -> None:
        last_sweep = time.monotonic()
        while not stop_event.is_set():
            with self._lock:
                pending = self._pending_register[:]
                self._pending_register.clear()
                for pc in pending:
                    if stop_event.is_set():
                        break
                    try:
                        self._conns[pc.sock] = pc
                        self.sel.register(pc.sock, selectors.EVENT_READ, pc)
                    except Exception:
                        self._conns.pop(pc.sock, None)

                has_sockets = len(self._conns) > 0

            if not has_sockets:
                time.sleep(0.01)
                continue

            try:
                events = self.sel.select(timeout=0.05)
            except Exception:
                time.sleep(0.01)
                continue

            for key, _ in events:
                pc: _PooledConn = key.data
                with self._lock:
                    if pc.busy:
                        continue
                    pc.busy = True
                    try:
                        self.sel.unregister(pc.sock)
                    except Exception:
                        pass
                self._on_readable(pc)

            now = time.monotonic()
            if now - last_sweep >= 1.0:
                last_sweep = now
                with self._lock:
                    idle_candidates = [pc for pc in self._conns.values() if not pc.busy]
                self._on_idle_sweep(idle_candidates, now)


class BoundedPoolExamServer:
    """V2: Selector-multiplexed Bounded Thread-Pool TCP server."""

    def __init__(self, config: ServerConfig, num_shards: int = 8) -> None:
        self.cfg = config
        self.metrics = ServerMetrics("V2_thread_pool", log_path=config.metrics_log_path)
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

        self._stop_event = threading.Event()
        self._listen_sock: socket.socket | None = None
        self._pool = ThreadPoolExecutor(
            max_workers=max(4, config.worker_pool_size),
            thread_name_prefix="V2PoolWorker",
        )
        self._shards = [
            _SelectorShard(i, self._dispatch_work, self._sweep_idle)
            for i in range(num_shards)
        ]
        self._rr_counter = 0
        self._dashboard = None
        self.bound_port: int = config.port

    def start_background(self) -> int:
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

        for shard in self._shards:
            threading.Thread(
                target=shard.loop,
                args=(self._stop_event,),
                name=f"V2SelectorShard-{shard.shard_idx}",
                daemon=True,
            ).start()

        threading.Thread(target=self._accept_loop, name="V2AcceptThread", daemon=True).start()
        return self.bound_port

    def serve_forever(self) -> None:
        port = self.start_background()
        print(
            f"[V2_thread_pool] Listening on {self.cfg.host}:{port} "
            f"(workers={self.cfg.worker_pool_size}, backlog={self.cfg.backlog}, flush={self.cfg.flush_policy})",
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
                    err = build_error(reason, f"Connection rejected ({reason})", retry_after_ms=400, req_type="CONNECT")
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
            self.metrics.on_accept()
            shard_idx = self._rr_counter % len(self._shards)
            self._rr_counter += 1
            pc = _PooledConn(
                sock=conn,
                ctx=ConnectionContext(client_ip=client_ip, client_port=client_port),
                shard_idx=shard_idx,
                last_active_mono=time.monotonic(),
            )
            self._shards[shard_idx].enqueue_register(pc)

    def _dispatch_work(self, pc: _PooledConn) -> None:
        try:
            self._pool.submit(self._process_one_frame, pc)
        except RuntimeError:
            self._close_conn(pc, timed_out=False)

    def _process_one_frame(self, pc: _PooledConn) -> None:
        if self._stop_event.is_set():
            self._close_conn(pc, timed_out=False)
            return
        try:
            msg = read_frame_sync(
                pc.sock,
                idle_timeout_sec=self.cfg.frame_body_timeout_sec,
                body_timeout_sec=self.cfg.frame_body_timeout_sec,
                max_frame_bytes=self.cfg.max_frame_bytes,
            )
            pc.last_active_mono = time.monotonic()
            req_type = str(msg.get("type", "UNKNOWN")).upper()
            t0 = time.perf_counter()
            self.metrics.on_request_start()

            resp = self.handler.process_sync(msg, pc.ctx)
            sent_bytes = write_frame_sync(pc.sock, resp, max_frame_bytes=self.cfg.max_frame_bytes)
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
                self._close_conn(pc, timed_out=False)
                return

            pc.busy = False
            self._shards[pc.shard_idx].enqueue_register(pc)
        except FrameReadTimeoutError:
            try:
                write_frame_sync(pc.sock, build_error("TIMEOUT", "Frame read timeout", req_type="TIMEOUT"), 1.0)
            except Exception:
                pass
            self._close_conn(pc, timed_out=True)
        except ProtocolError as exc:
            self.metrics.on_protocol_error()
            try:
                write_frame_sync(pc.sock, build_error("PROTOCOL_ERROR", str(exc), req_type="FRAME"), 1.0)
            except Exception:
                pass
            self._close_conn(pc, timed_out=False)
        except PeerDisconnectedError:
            self._close_conn(pc, timed_out=False)
        except Exception:
            self.metrics.on_protocol_error()
            self._close_conn(pc, timed_out=False)

    def _sweep_idle(self, candidates: list[_PooledConn], now: float) -> None:
        for pc in candidates:
            limit = self.handler.current_timeout_for(pc.ctx)
            if now - pc.last_active_mono > limit:
                self._close_conn(pc, timed_out=True)

    def _close_conn(self, pc: _PooledConn, timed_out: bool) -> None:
        self._shards[pc.shard_idx].remove(pc)
        self.limits.release_connection(pc.ctx.client_ip, pc.ctx.session_token)
        self.metrics.on_disconnect(timed_out=timed_out)
        try:
            pc.sock.close()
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
        for shard in self._shards:
            shard.close_all()
        self._pool.shutdown(wait=False, cancel_futures=True)
        if self._dashboard:
            try:
                self._dashboard.shutdown()
            except Exception:
                pass
        self.store.close()
        self.metrics.close()


def main(argv: list[str] | None = None) -> None:
    cfg = parse_server_args("V2 Bounded Thread-Pool Online-Exam TCP Server", argv)
    if not cfg.skip_seed_on_start:
        initialize_and_seed_db(cfg.db_path, reset_exam_state=False)
    srv = BoundedPoolExamServer(cfg)
    srv.serve_forever()


if __name__ == "__main__":
    main()
