"""
Experiment E5: Connection Failures, Mid-Exam Server Crash & Reconnection Storm
(`experiments/e5_failure_recovery.py`).

Tests two failure modes across 5 random seeds each:
1. `random_5pct_client_drops`: 5% random mid-exam client disconnections + RESUME across 3 save rounds.
2. `mid_exam_server_crash_and_storm`: 200 concurrent students log in and receive ACKs for 2 saved
   answers each (400 durable answers); the server OS process is abruptly killed (`SIGKILL` /
   `TerminateProcess`), restarted 250 ms later on the same port and SQLite WAL file, and all 200
   clients reconnect simultaneously using exponential backoff + jitter (`RESUME` -> 3rd `SAVE` -> `SUBMIT`).
   Directly audits the SQLite database to verify:
   - `lost_acked_answers == 0`
   - `duplicate_answer_rows == 0`
   - `duplicate_submission_rows == 0`
"""

from __future__ import annotations

import argparse
import asyncio
import random
import sqlite3
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from database.seed_db import default_password_for, initialize_and_seed_db
from experiments.common import (
    DEFAULT_SEEDS,
    ServerSubprocess,
    collect_environment_metadata,
    pick_free_tcp_port,
    run_repeated_seeds,
    save_experiment_output,
)
from loadgen.simulator import LoadGenConfig, run_load_simulation
from server.metrics import percentile
from server.protocol import (
    MSG_LOGIN,
    MSG_RESUME,
    MSG_SAVE,
    MSG_SUBMIT,
    STATUS_OK,
    read_frame_async,
    write_frame_async,
)


async def _crash_recovery_storm_async(
    host: str,
    port: int,
    db_path: Path,
    num_clients: int,
    seed: int,
    use_jitter_backoff: bool = True,
) -> dict[str, Any]:
    """Executes authentic mid-exam server SIGKILL crash, restart, and reconnection storm."""
    srv1 = ServerSubprocess(
        model="V3_asyncio",
        db_path=db_path,
        host=host,
        port=port,
        extra_args=["--backlog", "2048", "--flush-policy", "group_commit", "--max-connections", "3000"],
    )
    srv1.start()

    tokens: dict[int, str] = {}
    acked_before_crash: dict[int, dict[str, str]] = {}
    active_writers: list[asyncio.StreamWriter] = []

    async def _phase1_client(idx: int) -> None:
        sid = f"STU{idx:04d}"
        reader, writer = await asyncio.open_connection(host, port)
        active_writers.append(writer)
        await write_frame_async(
            writer,
            {"type": MSG_LOGIN, "seq": 1, "student_id": sid, "password": default_password_for(sid)},
        )
        r_login = await read_frame_async(reader)
        assert r_login["status"] == STATUS_OK, f"Login failed: {r_login}"
        tok = r_login["session_token"]
        tokens[idx] = tok
        acked_before_crash[idx] = {}

        for s_num, qid in ((2, "Q01"), (3, "Q02")):
            ans = f"Ans_{sid}_{qid}"
            await write_frame_async(
                writer,
                {"type": MSG_SAVE, "seq": s_num, "token": tok, "question_id": qid, "answer": ans},
            )
            r_save = await read_frame_async(reader)
            assert r_save["status"] == STATUS_OK
            acked_before_crash[idx][qid] = ans

    try:
        await asyncio.gather(*[_phase1_client(i) for i in range(1, num_clients + 1)])

        # ABRUPT SERVER CRASH (hard OS process kill while all 200 sockets are open!)
        t_crash = time.perf_counter()
        srv1.crash_kill()
        for w in active_writers:
            try:
                w.close()
            except Exception:
                pass
        await asyncio.sleep(0.20)

        # Restart fresh server instance #2 on the EXACT same TCP port & SQLite WAL database
        srv2 = ServerSubprocess(
            model="V3_asyncio",
            db_path=db_path,
            host=host,
            port=port,
            extra_args=["--backlog", "2048", "--flush-policy", "group_commit", "--max-connections", "3000"],
        )
        srv2.start()
    except Exception:
        srv1.stop()
        raise

    recovery_times_ms: list[float] = []
    lost_answers = 0
    reconnect_retries = 0
    recovered_submits = 0

    async def _phase2_storm_client(idx: int) -> None:
        nonlocal lost_answers, reconnect_retries, recovered_submits
        rng = random.Random(seed * 9973 + idx)
        tok = tokens[idx]
        sid = f"STU{idx:04d}"
        t0 = time.perf_counter()

        for attempt in range(8):
            try:
                if use_jitter_backoff and attempt > 0:
                    cap = min(2.0, 0.08 * (2 ** attempt))
                    await asyncio.sleep(rng.uniform(0.02, cap))
                elif attempt > 0:
                    await asyncio.sleep(0.05)
                elif use_jitter_backoff:
                    # Initial client detection jitter prevents synchronized thundering herd
                    await asyncio.sleep(rng.uniform(0.0, 0.25))

                reader, writer = await asyncio.open_connection(host, port)
                try:
                    await write_frame_async(writer, {"type": MSG_RESUME, "seq": 4, "token": tok})
                    r_res = await read_frame_async(reader)
                    if r_res.get("status") != STATUS_OK:
                        raise ConnectionError(f"RESUME error: {r_res}")

                    rec_ms = (time.perf_counter() - t0) * 1000.0
                    recovery_times_ms.append(rec_ms)

                    # Verify zero pre-crash acknowledged answers were lost
                    srv_ans = r_res.get("saved_answers", {})
                    for qid, expected in acked_before_crash[idx].items():
                        if srv_ans.get(qid, {}).get("answer") != expected:
                            lost_answers += 1

                    # Save post-crash answer Q03 and SUBMIT
                    await write_frame_async(
                        writer,
                        {
                            "type": MSG_SAVE,
                            "seq": 5,
                            "token": tok,
                            "question_id": "Q03",
                            "answer": f"PostCrash_{sid}",
                        },
                    )
                    r_s3 = await read_frame_async(reader)
                    assert r_s3["status"] == STATUS_OK

                    await write_frame_async(writer, {"type": MSG_SUBMIT, "seq": 6, "token": tok})
                    r_sub = await read_frame_async(reader)
                    if r_sub.get("status") == STATUS_OK:
                        recovered_submits += 1
                    return
                finally:
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except Exception:
                        pass
            except Exception:
                reconnect_retries += 1

    try:
        await asyncio.gather(*[_phase2_storm_client(i) for i in range(1, num_clients + 1)])
        total_outage_to_all_done_ms = (time.perf_counter() - t_crash) * 1000.0
    finally:
        srv2.stop()

    # Direct SQLite audit for lost or duplicated answers/submissions
    conn = sqlite3.connect(str(db_path))
    try:
        total_ans_rows = conn.execute("SELECT COUNT(*) FROM student_answers").fetchone()[0]
        total_sub_rows = conn.execute("SELECT COUNT(*) FROM submissions").fetchone()[0]
    finally:
        conn.close()

    expected_ans_rows = num_clients * 3  # Q01, Q02 pre-crash + Q03 post-crash
    s_rec = sorted(recovery_times_ms)
    return {
        "num_clients": num_clients,
        "use_jitter_backoff": use_jitter_backoff,
        "recovered_submits": recovered_submits,
        "lost_acked_answers": lost_answers + max(0, expected_ans_rows - total_ans_rows),
        "duplicate_rows": max(0, total_ans_rows - expected_ans_rows) + max(0, total_sub_rows - num_clients),
        "reconnect_retries": reconnect_retries,
        "recovery_mean_ms": round(sum(s_rec) / max(1, len(s_rec)), 2),
        "recovery_p95_ms": round(percentile(s_rec, 95), 2),
        "total_cluster_recovery_ms": round(total_outage_to_all_done_ms, 2),
    }


def run_e5(num_clients: int, seeds: list[int]) -> dict[str, Any]:
    env = collect_environment_metadata()
    csv_rows: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as td:
        # Part 1: 5% random mid-exam disconnects & RESUME
        print(f"[E5-PartA] 5% random client disconnects across {num_clients} students ({len(seeds)} seeds)...", flush=True)

        def _part_a_seed(seed: int) -> dict[str, Any]:
            db_path = Path(td) / f"e5_partA_{seed}.db"
            initialize_and_seed_db(db_path, num_students=num_clients + 50, num_questions=10, reset_exam_state=True)
            with ServerSubprocess(
                model="V3_asyncio",
                db_path=db_path,
                extra_args=["--backlog", "2048", "--flush-policy", "group_commit"],
            ) as srv:
                return run_load_simulation(
                    LoadGenConfig(
                        host="127.0.0.1",
                        port=srv.port,
                        num_clients=num_clients,
                        seed=seed,
                        arrival_window_sec=0.5,
                        num_saves_per_client=3,
                        save_interval_sec=0.1,
                        submit_window_sec=0.4,
                        disconnect_prob_override=0.05,
                        duplicate_retry_prob=0.05,
                    )
                )

        part_a = run_repeated_seeds(
            seeds=seeds,
            single_seed_fn=_part_a_seed,
            metric_extractors={
                "reconnect_count": lambda r: float(r["reconnect_count"]),
                "reconnect_mean_ms": lambda r: r["reconnect_time_ms"]["mean_ms"],
                "reconnect_p95_ms": lambda r: r["reconnect_time_ms"]["p95_ms"],
                "lost_acked_answers": lambda r: float(r["lost_acked_answers"]),
                "duplicate_anomalies": lambda r: float(r["duplicate_anomalies"]),
                "submits_succeeded": lambda r: float(r["submits_succeeded"]),
            },
        )
        aa = part_a["aggregated"]
        csv_rows.append(
            {
                "scenario": "5pct_client_disconnects",
                "num_clients": num_clients,
                "lost_acked_answers": aa["lost_acked_answers"]["mean"],
                "duplicate_anomalies": aa["duplicate_anomalies"]["mean"],
                "recovery_mean_ms": aa["reconnect_mean_ms"]["mean"],
                "recovery_p95_ms": aa["reconnect_p95_ms"]["mean"],
                "completed_submits": aa["submits_succeeded"]["mean"],
            }
        )

        # Part 2: Mid-exam Server Crash (SIGKILL) + Reconnection Storm (With vs Without Jitter)
        crash_clients = min(num_clients, 200)
        crash_results: dict[str, Any] = {}
        for jitter_flag, label in ((True, "crash_storm_exp_backoff_jitter"), (False, "crash_storm_no_jitter")):
            print(f"[E5-PartB] Server SIGKILL crash & restart ({label}, {crash_clients} clients)...", flush=True)

            def _part_b_seed(seed: int) -> dict[str, Any]:
                db_path = Path(td) / f"e5_{label}_{seed}.db"
                initialize_and_seed_db(db_path, num_students=crash_clients + 20, num_questions=10, reset_exam_state=True)
                port = pick_free_tcp_port("127.0.0.1")
                return asyncio.run(
                    _crash_recovery_storm_async(
                        "127.0.0.1", port, db_path, crash_clients, seed, use_jitter_backoff=jitter_flag
                    )
                )

            bundle = run_repeated_seeds(
                seeds=seeds,
                single_seed_fn=_part_b_seed,
                metric_extractors={
                    "lost_acked_answers": lambda r: float(r["lost_acked_answers"]),
                    "duplicate_rows": lambda r: float(r["duplicate_rows"]),
                    "recovery_mean_ms": lambda r: float(r["recovery_mean_ms"]),
                    "recovery_p95_ms": lambda r: float(r["recovery_p95_ms"]),
                    "reconnect_retries": lambda r: float(r["reconnect_retries"]),
                    "recovered_submits": lambda r: float(r["recovered_submits"]),
                },
            )
            crash_results[label] = bundle
            ab = bundle["aggregated"]
            csv_rows.append(
                {
                    "scenario": label,
                    "num_clients": crash_clients,
                    "lost_acked_answers": ab["lost_acked_answers"]["mean"],
                    "duplicate_anomalies": ab["duplicate_rows"]["mean"],
                    "recovery_mean_ms": ab["recovery_mean_ms"]["mean"],
                    "recovery_p95_ms": ab["recovery_p95_ms"]["mean"],
                    "completed_submits": ab["recovered_submits"]["mean"],
                }
            )

    payload = {
        "experiment": "E5_Connection_Failures_Crash_Recovery_and_Storm",
        "environment": env,
        "part_a_random_disconnects": part_a,
        "part_b_server_crash_storm": crash_results,
    }
    out_path = save_experiment_output("e5_failure_recovery", payload, csv_rows)
    print(f"[E5] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E5: Failures, Server Crash & Recovery")
    parser.add_argument("--clients", type=int, default=300)
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e5(args.clients, args.seeds)


if __name__ == "__main__":
    main()
