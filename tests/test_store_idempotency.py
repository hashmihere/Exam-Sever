"""Unit tests for SQLite WAL durability, SAVE/SUBMIT idempotency, and crash recovery."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from database.seed_db import default_password_for, initialize_and_seed_db
from server.store import DurableExamStore


class TestDurableStoreAndIdempotency(unittest.TestCase):
    def test_wal_mode_idempotency_and_stale_retry_protection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "store_test.db"
            initialize_and_seed_db(db_path, num_students=10, num_questions=5, reset_exam_state=True)

            store = DurableExamStore(db_path, flush_policy="group_commit", exam_duration_sec=1800.0)
            try:
                # Check WAL journal mode directly
                check_conn = sqlite3.connect(str(db_path))
                mode = check_conn.execute("PRAGMA journal_mode;").fetchone()[0].lower()
                check_conn.close()
                self.assertEqual(mode, "wal")

                login = store.login_sync("STU0001", default_password_for("STU0001"), "127.0.1.1", seq=1)
                self.assertTrue(login["ok"])
                tok = login["session_token"]

                # First SAVE for Q01 (seq=2)
                s1 = store.save_answer_sync(tok, "Q01", "A", seq=2)
                self.assertTrue(s1["ok"])
                self.assertFalse(s1["duplicate"])

                # Duplicate retry of seq=2 (e.g. lost ACK) -> must be idempotent
                s1_dup = store.save_answer_sync(tok, "Q01", "A", seq=2)
                self.assertTrue(s1_dup["ok"])
                self.assertTrue(s1_dup["duplicate"])
                self.assertEqual(s1["answer_hash"], s1_dup["answer_hash"])

                # Newer SAVE for Q01 (seq=5 -> answer 'D')
                s2 = store.save_answer_sync(tok, "Q01", "D", seq=5)
                self.assertTrue(s2["ok"])
                self.assertFalse(s2["duplicate"])

                # Out-of-order delayed network retry with older seq=3 -> must NOT overwrite 'D'!
                s_stale = store.save_answer_sync(tok, "Q01", "B_stale", seq=3)
                self.assertTrue(s_stale["ok"])
                resumed = store.resume_sync(tok, "127.0.1.1", seq=6)
                self.assertEqual(resumed["saved_answers"]["Q01"]["answer"], "D")
                self.assertEqual(resumed["saved_answers"]["Q01"]["seq"], 5)

                # SUBMIT idempotency
                sub1 = store.submit_sync(tok, seq=7)
                self.assertTrue(sub1["ok"])
                self.assertFalse(sub1["duplicate"])

                sub2 = store.submit_sync(tok, seq=7)
                self.assertTrue(sub2["ok"])
                self.assertTrue(sub2["duplicate"])
                self.assertEqual(sub1["submission_id"], sub2["submission_id"])
                self.assertEqual(sub1["receipt_hash"], sub2["receipt_hash"])

                # Post-submit SAVE must be rejected cleanly
                late_save = store.save_answer_sync(tok, "Q02", "C", seq=8)
                self.assertFalse(late_save["ok"])
                self.assertEqual(late_save["code"], "ALREADY_SUBMITTED")
            finally:
                store.close()

    def test_all_flush_policies_persist_across_restart(self) -> None:
        for policy in ("per_save_full", "wal_normal", "group_commit"):
            with tempfile.TemporaryDirectory() as td:
                db_path = Path(td) / f"{policy}.db"
                initialize_and_seed_db(db_path, num_students=5, num_questions=4, reset_exam_state=True)

                store1 = DurableExamStore(db_path, flush_policy=policy, exam_duration_sec=1200.0)
                login = store1.login_sync("STU0002", default_password_for("STU0002"), "127.0.1.1", seq=1)
                tok = login["session_token"]
                deadline_before = store1.exam_deadline
                store1.save_answer_sync(tok, "Q01", "Option_X", seq=2)
                store1.save_answer_sync(tok, "Q03", "Option_Y", seq=3)
                store1.close()

                # Reopen simulating server restart after crash
                store2 = DurableExamStore(db_path, flush_policy=policy, exam_duration_sec=1200.0)
                try:
                    self.assertAlmostEqual(store2.exam_deadline, deadline_before, places=2)
                    resumed = store2.resume_sync(tok, "127.0.1.1", seq=4)
                    self.assertTrue(resumed["ok"])
                    self.assertEqual(resumed["saved_count"], 2)
                    self.assertEqual(resumed["saved_answers"]["Q01"]["answer"], "Option_X")
                    self.assertEqual(resumed["saved_answers"]["Q03"]["answer"], "Option_Y")
                finally:
                    store2.close()


if __name__ == "__main__":
    unittest.main()
