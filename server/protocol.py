"""
Application-Layer Wire Protocol & Length-Prefixed Framing over TCP (F1, F2).

Wire Format:
    +-------------------------------+-----------------------------------+
    | 4-byte uint32 length (Big-End)| UTF-8 JSON payload (length bytes) |
    +-------------------------------+-----------------------------------+

Handles arbitrary TCP stream fragmentation (partial reads down to 1 byte) and
partial writes, while enforcing strict maximum frame size and Slowloris body timeouts.
"""

from __future__ import annotations

import asyncio
import json
import socket
import struct
import time
from typing import Any

HEADER_STRUCT = struct.Struct("!I")  # 4-byte network-order unsigned int
HEADER_SIZE = HEADER_STRUCT.size     # 4 bytes
DEFAULT_MAX_FRAME = 262_144          # 256 KiB

# Supported Request Types (F1)
MSG_LOGIN = "LOGIN"
MSG_GET_PAPER = "GET_PAPER"
MSG_SAVE = "SAVE"
MSG_HEARTBEAT = "HEARTBEAT"
MSG_SUBMIT = "SUBMIT"
MSG_RESUME = "RESUME"
MSG_PING_STATS = "STATS"  # Internal/observability snapshot request

VALID_MESSAGE_TYPES = frozenset({
    MSG_LOGIN,
    MSG_GET_PAPER,
    MSG_SAVE,
    MSG_HEARTBEAT,
    MSG_SUBMIT,
    MSG_RESUME,
    MSG_PING_STATS,
})

# Response Status Codes
STATUS_OK = "ACK"
STATUS_ERROR = "ERROR"


class ProtocolError(Exception):
    """Raised when a client violates framing or sends malformed JSON."""


class FrameReadTimeoutError(TimeoutError):
    """Raised when a slow or stalled peer fails to complete a frame in time."""


class PeerDisconnectedError(EOFError):
    """Raised on clean EOF (0 bytes before header) or mid-frame reset."""

    def __init__(self, message: str, partial: bool = False) -> None:
        super().__init__(message)
        self.partial = partial


def encode_frame(payload: dict[str, Any], max_frame_bytes: int = DEFAULT_MAX_FRAME) -> bytes:
    """Serializes a dictionary into a 4-byte length-prefixed UTF-8 JSON frame."""
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    length = len(body)
    if length == 0 or length > max_frame_bytes:
        raise ProtocolError(f"Frame payload size {length} outside allowed 1..{max_frame_bytes}")
    return HEADER_STRUCT.pack(length) + body


def decode_json_body(raw_body: bytes) -> dict[str, Any]:
    """Decodes UTF-8 JSON frame payload and validates top-level object structure."""
    try:
        obj = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"Invalid UTF-8 JSON payload: {exc}") from exc
    if not isinstance(obj, dict):
        raise ProtocolError("Top-level protocol message must be a JSON object")
    return obj


def build_ack(
    req_type: str,
    seq: int,
    remaining_sec: float,
    server_time: float | None = None,
    data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Builds a standard F1 server ACK containing seq and authoritative remaining exam time."""
    now = server_time if server_time is not None else time.time()
    resp: dict[str, Any] = {
        "status": STATUS_OK,
        "ack_for": req_type,
        "seq": int(seq),
        "server_time": round(now, 3),
        "remaining_time": round(max(0.0, remaining_sec), 3),
    }
    if data:
        resp.update(data)
    return resp


def build_error(
    code: str,
    message: str,
    seq: int = 0,
    remaining_sec: float = 0.0,
    retry_after_ms: int = 0,
    req_type: str = "UNKNOWN",
) -> dict[str, Any]:
    """Builds a structured ERROR frame with optional overload backoff hint."""
    resp: dict[str, Any] = {
        "status": STATUS_ERROR,
        "ack_for": req_type,
        "code": code,
        "message": message,
        "seq": int(seq),
        "server_time": round(time.time(), 3),
        "remaining_time": round(max(0.0, remaining_sec), 3),
    }
    if retry_after_ms > 0:
        resp["retry_after_ms"] = int(retry_after_ms)
    return resp


# ---------------------------------------------------------------------------
# Blocking Socket Framing Helpers (Used by V1 Threaded, V2 Pool, & CLI Client)
# ---------------------------------------------------------------------------


def recv_exact_sync(
    sock: socket.socket,
    num_bytes: int,
    deadline_monotonic: float | None = None,
    is_header: bool = False,
) -> bytes:
    """
    Reads exactly `num_bytes` from a blocking/timeout TCP socket, looping across
    arbitrary partial TCP segment boundaries.
    """
    buf = bytearray()
    while len(buf) < num_bytes:
        if deadline_monotonic is not None:
            remaining = deadline_monotonic - time.monotonic()
            if remaining <= 0:
                raise FrameReadTimeoutError("Timed out while reading TCP frame")
            sock.settimeout(remaining)

        try:
            chunk = sock.recv(num_bytes - len(buf))
        except socket.timeout as exc:
            raise FrameReadTimeoutError("Socket read timeout") from exc
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError) as exc:
            raise PeerDisconnectedError(f"Connection closed during read: {exc}", partial=len(buf) > 0) from exc

        if not chunk:
            if is_header and len(buf) == 0:
                raise PeerDisconnectedError("Clean EOF from peer", partial=False)
            raise PeerDisconnectedError(
                f"Unexpected EOF mid-frame ({len(buf)}/{num_bytes} bytes)",
                partial=True,
            )
        buf.extend(chunk)
    return bytes(buf)


def read_frame_sync(
    sock: socket.socket,
    idle_timeout_sec: float = 45.0,
    body_timeout_sec: float = 8.0,
    max_frame_bytes: int = DEFAULT_MAX_FRAME,
) -> dict[str, Any]:
    """
    Reads one complete length-prefixed JSON frame synchronously.
    Uses `idle_timeout_sec` while waiting for the first byte of a header, then
    enforces a tight `body_timeout_sec` deadline to finish the header + body
    (protecting against Slowloris byte-drip clients).
    """
    # Wait up to idle_timeout_sec for the first header byte
    sock.settimeout(idle_timeout_sec)
    try:
        first_byte = sock.recv(1)
    except socket.timeout as exc:
        raise FrameReadTimeoutError("Idle timeout waiting for next frame") from exc
    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError) as exc:
        raise PeerDisconnectedError(f"Socket closed while idle: {exc}", partial=False) from exc

    if not first_byte:
        raise PeerDisconnectedError("Clean EOF from peer", partial=False)

    # Once a frame begins, enforce strict body_timeout_sec for remaining header + payload
    body_deadline = time.monotonic() + body_timeout_sec
    rest_header = recv_exact_sync(sock, HEADER_SIZE - 1, deadline_monotonic=body_deadline)
    (payload_len,) = HEADER_STRUCT.unpack(first_byte + rest_header)

    if payload_len == 0 or payload_len > max_frame_bytes:
        raise ProtocolError(f"Invalid frame length header: {payload_len} (max {max_frame_bytes})")

    raw_body = recv_exact_sync(sock, payload_len, deadline_monotonic=body_deadline)
    return decode_json_body(raw_body)


def write_frame_sync(
    sock: socket.socket,
    payload: dict[str, Any],
    write_timeout_sec: float = 15.0,
    max_frame_bytes: int = DEFAULT_MAX_FRAME,
    split_chunks_size: int = 0,
) -> int:
    """
    Encodes and sends a complete frame over a blocking socket, handling partial writes.
    `split_chunks_size` (>0) optionally splits writes in tests/experiments (e.g., Nagle/E8).
    """
    frame = encode_frame(payload, max_frame_bytes=max_frame_bytes)
    sock.settimeout(write_timeout_sec)
    if split_chunks_size > 0:
        total_sent = 0
        while total_sent < len(frame):
            end = min(len(frame), total_sent + split_chunks_size)
            sent = sock.send(frame[total_sent:end])
            if sent <= 0:
                raise PeerDisconnectedError("Socket send returned 0 bytes", partial=True)
            total_sent += sent
        return total_sent

    total_len = len(frame)
    view = memoryview(frame)
    sent_total = 0
    while sent_total < total_len:
        try:
            sent = sock.send(view[sent_total:])
        except socket.timeout as exc:
            raise FrameReadTimeoutError("Socket write timeout (slow reader)") from exc
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError) as exc:
            raise PeerDisconnectedError(f"Peer disconnected during send: {exc}", partial=True) from exc
        if sent <= 0:
            raise PeerDisconnectedError("Socket send returned 0 bytes", partial=True)
        sent_total += sent
    return total_len


# ---------------------------------------------------------------------------
# Asyncio Stream Framing Helpers (Used by V3 Async Server & Load Generator)
# ---------------------------------------------------------------------------


async def read_frame_async(
    reader: asyncio.StreamReader,
    idle_timeout_sec: float = 45.0,
    body_timeout_sec: float = 8.0,
    max_frame_bytes: int = DEFAULT_MAX_FRAME,
) -> dict[str, Any]:
    """
    Reads one complete length-prefixed JSON frame asynchronously.
    Applies `idle_timeout_sec` waiting for frame start, then `body_timeout_sec`
    for completing the header and body to prevent Slowloris stalls.
    """
    try:
        first_byte = await asyncio.wait_for(reader.readexactly(1), timeout=idle_timeout_sec)
    except asyncio.IncompleteReadError as exc:
        if len(exc.partial) == 0:
            raise PeerDisconnectedError("Clean EOF from peer", partial=False) from exc
        raise PeerDisconnectedError("Partial EOF on first byte", partial=True) from exc
    except asyncio.TimeoutError as exc:
        raise FrameReadTimeoutError("Idle timeout waiting for next frame") from exc
    except (ConnectionError, OSError) as exc:
        raise PeerDisconnectedError(f"Connection closed while idle: {exc}", partial=False) from exc

    deadline = time.monotonic() + body_timeout_sec
    try:
        rem_time = max(0.05, deadline - time.monotonic())
        rest_header = await asyncio.wait_for(
            reader.readexactly(HEADER_SIZE - 1),
            timeout=rem_time,
        )
        (payload_len,) = HEADER_STRUCT.unpack(first_byte + rest_header)
        if payload_len == 0 or payload_len > max_frame_bytes:
            raise ProtocolError(f"Invalid frame length header: {payload_len} (max {max_frame_bytes})")

        rem_time = max(0.05, deadline - time.monotonic())
        raw_body = await asyncio.wait_for(reader.readexactly(payload_len), timeout=rem_time)
    except asyncio.IncompleteReadError as exc:
        raise PeerDisconnectedError("Unexpected EOF mid-frame", partial=True) from exc
    except asyncio.TimeoutError as exc:
        raise FrameReadTimeoutError("Timed out reading frame body (slow client)") from exc
    except (ConnectionError, OSError) as exc:
        raise PeerDisconnectedError(f"Connection reset mid-frame: {exc}", partial=True) from exc

    return decode_json_body(raw_body)


async def write_frame_async(
    writer: asyncio.StreamWriter,
    payload: dict[str, Any],
    write_timeout_sec: float = 15.0,
    max_frame_bytes: int = DEFAULT_MAX_FRAME,
) -> int:
    """Encodes and flushes a frame over an asyncio StreamWriter with backpressure drain."""
    frame = encode_frame(payload, max_frame_bytes=max_frame_bytes)
    try:
        writer.write(frame)
        await asyncio.wait_for(writer.drain(), timeout=write_timeout_sec)
    except asyncio.TimeoutError as exc:
        raise FrameReadTimeoutError("Socket drain timeout (slow reader)") from exc
    except (ConnectionError, OSError) as exc:
        raise PeerDisconnectedError(f"Peer disconnected during drain: {exc}", partial=True) from exc
    return len(frame)


# ---------------------------------------------------------------------------
# Socket Option Helpers (TCP_NODELAY, SO_KEEPALIVE, Buffer Sizes)
# ---------------------------------------------------------------------------


def apply_tcp_socket_options(
    sock: socket.socket,
    tcp_nodelay: bool = True,
    tcp_keepalive: bool = True,
    keepalive_idle_sec: int = 30,
    keepalive_interval_sec: int = 10,
    keepalive_probes: int = 3,
    so_sndbuf: int = 0,
    so_rcvbuf: int = 0,
) -> None:
    """Applies cross-platform TCP transport tuning options to a connected or listening socket."""
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if tcp_nodelay else 0)
    except OSError:
        pass

    if so_sndbuf > 0:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, int(so_sndbuf))
        except OSError:
            pass

    if so_rcvbuf > 0:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(so_rcvbuf))
        except OSError:
            pass

    if tcp_keepalive:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            raw_sock = getattr(sock, "_sock", sock)
            # Windows supports SIO_KEEPALIVE_VALS via ioctl on the underlying socket
            if hasattr(socket, "SIO_KEEPALIVE_VALS") and hasattr(raw_sock, "ioctl"):
                raw_sock.ioctl(
                    socket.SIO_KEEPALIVE_VALS,
                    (1, int(keepalive_idle_sec * 1000), int(keepalive_interval_sec * 1000)),
                )
            else:
                # Linux / POSIX per-socket keep-alive parameters
                if hasattr(socket, "TCP_KEEPIDLE"):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, int(keepalive_idle_sec))
                if hasattr(socket, "TCP_KEEPINTVL"):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, int(keepalive_interval_sec))
                if hasattr(socket, "TCP_KEEPCNT"):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, int(keepalive_probes))
        except (OSError, AttributeError):
            pass
