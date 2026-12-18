"""End-to-end integration tests across V1 (Threaded), V2 (Pool), and V3 (Asyncio) TCP servers."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from client.exam_client import ExamTCPClient
from database.seed_db import initialize_and_seed_db
from server.config import ServerConfig
from server.protocol import STATUS_OK
from server.server_async import AsyncExamServer
from server.server_pool import BoundedPoolExamServer
from server.server_threaded import ThreadedExamServer


class TestAllServerModelsE2E(unittest.TestCase):
    def _verify_lifecycle_and_crash_recovery(self, server_cls) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / f"e2e_{server_cls.__name__}.db"
            initialize_and_seed_db(db_path, num_students=30, num_questions=8, reset_exam_state=True)

            # Phase 1: Start server instance #1
            cfg1 = ServerConfig(host="127.0.0.1", port=0, db_path=str(db_path), exam_duration_sec=2400.0)
            srv1 = server_cls(cfg1)
            port1 = srv1.start_background()

            client = ExamTCPClient(host="127.0.0.1", port=port1, student_id="STU0007")
            try:
                client.connect()
                login = client.login()
                self.assertEqual(login["status"], STATUS_OK)
                rem_before_crash = login["remaining_time"]
                saved_token = client.session_token
                self.assertIsNotNone(saved_token)

                paper = client.get_paper()
                self.assertEqual(paper["status"], STATUS_OK)
                self.assertEqual(paper["question_count"], 8)

                # Save answers & test duplicate seq retry
                s1 = client.save_answer("Q01", "A")
                self.assertEqual(s1["status"], STATUS_OK)
                self.assertFalse(s1["duplicate"])

                s1_retry = client.save_answer("Q01", "A", custom_seq=s1["seq"])
                self.assertEqual(s1_retry["status"], STATUS_OK)
                self.assertTrue(s1_retry["duplicate"])

                s2 = client.save_answer("Q04", "D")
                self.assertEqual(s2["status"], STATUS_OK)

                hb = client.heartbeat()
                self.assertEqual(hb["status"], STATUS_OK)

                # Client disconnect & reconnect against same running server
                client.close()
                client.connect()
                res1 = client.resume()
                self.assertEqual(res1["status"], STATUS_OK)
                self.assertEqual(res1["saved_count"], 2)
                self.assertEqual(res1["saved_answers"]["Q01"]["answer"], "A")
                self.assertEqual(res1["saved_answers"]["Q04"]["answer"], "D")
            finally:
                client.close()
                srv1.stop()

            # Phase 2: Simulate mid-exam SERVER CRASH & RESTART on same SQLite WAL database
            cfg2 = ServerConfig(host="127.0.0.1", port=0, db_path=str(db_path), exam_duration_sec=2400.0)
            srv2 = server_cls(cfg2)
            port2 = srv2.start_background()
            client2 = ExamTCPClient(host="127.0.0.1", port=port2, student_id="STU0007")
            client2.session_token = saved_token
            client2.seq = 20
            try:
                client2.connect()
                res2 = client2.resume()
                self.assertEqual(res2["status"], STATUS_OK)
                self.assertEqual(res2["saved_count"], 2)
                self.assertEqual(res2["saved_answers"]["Q01"]["answer"], "A")
                self.assertEqual(res2["saved_answers"]["Q04"]["answer"], "D")
                # Authoritative exam timer must not jump higher than pre-crash remaining_time
                self.assertLessEqual(res2["remaining_time"], rem_before_crash + 0.5)

                s3 = client2.save_answer("Q08", "B")
                self.assertEqual(s3["status"], STATUS_OK)

                sub = client2.submit()
                self.assertEqual(sub["status"], STATUS_OK)
                self.assertEqual(sub["answer_count"], 3)
                self.assertFalse(sub["duplicate"])

                sub_dup = client2.submit(custom_seq=sub["seq"])
                self.assertEqual(sub_dup["status"], STATUS_OK)
                self.assertTrue(sub_dup["duplicate"])
                self.assertEqual(sub["receipt_hash"], sub_dup["receipt_hash"])
            finally:
                client2.close()
                srv2.stop()

    def test_v1_threaded_server_full_lifecycle(self) -> None:
        self._verify_lifecycle_and_crash_recovery(ThreadedExamServer)

    def test_v2_bounded_pool_server_full_lifecycle(self) -> None:
        self._verify_lifecycle_and_crash_recovery(BoundedPoolExamServer)

    def test_v3_asyncio_server_full_lifecycle(self) -> None:
        self._verify_lifecycle_and_crash_recovery(AsyncExamServer)


if __name__ == "__main__":
    unittest.main()
