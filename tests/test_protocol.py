"""Unit tests for length-prefixed TCP framing, partial reads/writes, and Slowloris timeouts."""

from __future__ import annotations

import socket
import threading
import time
import unittest

from server.protocol import (
    FrameReadTimeoutError,
    HEADER_STRUCT,
    ProtocolError,
    encode_frame,
    read_frame_sync,
    write_frame_sync,
)


class TestProtocolFraming(unittest.TestCase):
    def test_single_byte_drip_partial_reads_and_chunked_writes(self) -> None:
        """Verifies F2: arbitrary TCP stream segmentation (1-byte chunks) reassembles cleanly."""
        c_sock, s_sock = socket.socketpair()
        payload = {
            "type": "SAVE",
            "seq": 42,
            "question_id": "Q07",
            "answer": "TCP is a byte stream without inherent message boundaries! " * 15,
        }

        def _writer() -> None:
            # Drip 1 byte at a time across the socket to force worst-case partial reads
            write_frame_sync(c_sock, payload, split_chunks_size=1)

        t = threading.Thread(target=_writer)
        t.start()
        try:
            decoded = read_frame_sync(s_sock, idle_timeout_sec=5.0, body_timeout_sec=5.0)
            self.assertEqual(decoded, payload)
        finally:
            t.join(timeout=3.0)
            c_sock.close()
            s_sock.close()

    def test_back_to_back_coalesced_frames_in_single_tcp_send(self) -> None:
        """Verifies F2: multiple frames coalesced into one recv() buffer parse individually."""
        c_sock, s_sock = socket.socketpair()
        try:
            f1 = encode_frame({"type": "HEARTBEAT", "seq": 1})
            f2 = encode_frame({"type": "SAVE", "seq": 2, "question_id": "Q01", "answer": "B"})
            f3 = encode_frame({"type": "SUBMIT", "seq": 3})
            c_sock.sendall(f1 + f2 + f3)

            self.assertEqual(read_frame_sync(s_sock)["seq"], 1)
            self.assertEqual(read_frame_sync(s_sock)["seq"], 2)
            self.assertEqual(read_frame_sync(s_sock)["seq"], 3)
        finally:
            c_sock.close()
            s_sock.close()

    def test_oversized_frame_header_rejected_immediately(self) -> None:
        """Verifies oversized 4-byte length prefix raises ProtocolError before buffer allocation."""
        c_sock, s_sock = socket.socketpair()
        try:
            c_sock.sendall(HEADER_STRUCT.pack(10_000_000) + b"{}")
            with self.assertRaises(ProtocolError):
                read_frame_sync(s_sock, max_frame_bytes=4096)
        finally:
            c_sock.close()
            s_sock.close()

    def test_slowloris_mid_frame_stall_triggers_body_timeout(self) -> None:
        """Verifies F7/E7: sending partial header/body and stalling raises FrameReadTimeoutError."""
        c_sock, s_sock = socket.socketpair()

        def _stalled_sender() -> None:
            raw = encode_frame({"type": "LOGIN", "seq": 1, "student_id": "STU0001"})
            c_sock.sendall(raw[:6])  # Send 4-byte header + 2 body bytes, then stall
            time.sleep(0.6)

        t = threading.Thread(target=_stalled_sender)
        t.start()
        try:
            with self.assertRaises(FrameReadTimeoutError):
                read_frame_sync(s_sock, idle_timeout_sec=2.0, body_timeout_sec=0.2)
        finally:
            t.join(timeout=2.0)
            c_sock.close()
            s_sock.close()


if __name__ == "__main__":
    unittest.main()
