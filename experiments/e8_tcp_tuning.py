"""
Experiment E8: TCP Transport Tuning — `TCP_NODELAY` & Socket Buffer Sizing (`experiments/e8_tcp_tuning.py`).

Evaluates two transport-layer tuning knobs across 5 random seeds each:
1. Part A — Nagle's Algorithm + Delayed ACK Interaction:
   Sends small request frames (`HEARTBEAT` and `SAVE`) using split 4-byte header + body `send()`
   calls (the classic write-write-read pattern described in Section 3.4 #5) comparing
   `TCP_NODELAY=True` vs `TCP_NODELAY=False`.
2. Part B — Socket Send/Receive Buffers (`SO_SNDBUF` / `SO_RCVBUF` = 4 KiB, 32 KiB, 256 KiB):
   Downloads a large ~110 KiB exam paper (`25 questions * 4,200 bytes`) across 150 concurrent
   clients (including slow-reading peers), measuring `GET_PAPER` download latency and Jain's fairness.
"""

from __future__ import annotations

import argparse
import socket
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
    run_repeated_seeds,
    save_experiment_output,
)
from loadgen.simulator import LoadGenConfig, run_load_simulation
from server.metrics import percentile
from server.protocol import (
    MSG_HEARTBEAT,
    MSG_LOGIN,
    apply_tcp_socket_options,
    encode_frame,
    read_frame_sync,
    write_frame_sync,
)


def _measure_split_write_nagle_rtt(port: int, tcp_nodelay: bool, iterations: int = 40) -> dict[str, float]:
    """
    Executes write(header) -> write(body) -> read(ACK) over a real TCP socket.
    Without TCP_NODELAY, Nagle's algorithm holds the second small write while waiting
    for an ACK of the 4-byte header, interacting directly with TCP Delayed ACK!
    """
    sock = socket.create_connection(("127.0.0.1", port), timeout=5.0)
    apply_tcp_socket_options(sock, tcp_nodelay=tcp_nodelay, tcp_keepalive=True)
    try:
        write_frame_sync(
            sock,
            {"type": MSG_LOGIN, "seq": 1, "student_id": "STU0001", "password": default_password_for("STU0001")},
        )
        login_resp = read_frame_sync(sock)
        tok = login_resp["session_token"]

        rtts_ms: list[float] = []
        for i in range(2, iterations + 2):
            frame = encode_frame({"type": MSG_HEARTBEAT, "seq": i, "token": tok})
            t0 = time.perf_counter()
            # Split write: 4-byte length header first, then small JSON body
            sock.send(frame[:4])
            sock.send(frame[4:])
            _ = read_frame_sync(sock)
            rtts_ms.append((time.perf_counter() - t0) * 1000.0)

        s = sorted(rtts_ms)
        return {
            "mean_ms": round(sum(s) / len(s), 3),
            "p95_ms": round(percentile(s, 95), 3),
            "p99_ms": round(percentile(s, 99), 3),
        }
    finally:
        sock.close()


def run_e8(seeds: list[int]) -> dict[str, Any]:
    env = collect_environment_metadata()
    csv_rows: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as td:
        # Part A: Nagle vs TCP_NODELAY on split-write small request-response frames
        nagle_results: dict[str, Any] = {}
        for nodelay in (True, False):
            label = "TCP_NODELAY_ON" if nodelay else "TCP_NODELAY_OFF_Nagle"
            print(f"[E8-PartA] Measuring split-write small frame RTT ({label})...", flush=True)

            def _nagle_seed(seed: int) -> dict[str, Any]:
                db = Path(td) / f"e8_nagle_{nodelay}_{seed}.db"
                initialize_and_seed_db(db, num_students=10, num_questions=5, reset_exam_state=True)
                extra = [] if nodelay else ["--no-nodelay"]
                with ServerSubprocess(model="V3_asyncio", db_path=db, extra_args=extra) as srv:
                    return _measure_split_write_nagle_rtt(srv.port, tcp_nodelay=nodelay, iterations=30)

            bundle = run_repeated_seeds(
                seeds=seeds,
                single_seed_fn=_nagle_seed,
                metric_extractors={
                    "mean_ms": lambda r: r["mean_ms"],
                    "p95_ms": lambda r: r["p95_ms"],
                    "p99_ms": lambda r: r["p99_ms"],
                },
            )
            nagle_results[label] = bundle
            a = bundle["aggregated"]
            csv_rows.append(
                {
                    "experiment_part": "Nagle_SplitWrite",
                    "setting": label,
                    "mean_ms": a["mean_ms"]["mean"],
                    "mean_ci95": a["mean_ms"]["ci95"],
                    "p95_ms": a["p95_ms"]["mean"],
                    "p95_ci95": a["p95_ms"]["ci95"],
                    "fairness_jain": 1.0,
                }
            )

        # Part B: Socket Buffers (4 KiB vs 32 KiB vs 256 KiB) for Large ~110 KiB Paper Downloads
        buffer_results: dict[str, Any] = {}
        for buf_bytes in (4096, 32768, 262144):
            label = f"SO_BUF_{buf_bytes // 1024}KB"
            print(f"[E8-PartB] Large 110KB paper download across 150 clients ({label})...", flush=True)

            def _buf_seed(seed: int) -> dict[str, Any]:
                db = Path(td) / f"e8_buf_{buf_bytes}_{seed}.db"
                initialize_and_seed_db(
                    db,
                    num_students=200,
                    num_questions=25,
                    question_padding_bytes=4200,  # ~110 KiB GET_PAPER frame!
                    reset_exam_state=True,
                )
                extra = [
                    "--sndbuf", str(buf_bytes),
                    "--rcvbuf", str(buf_bytes),
                    "--backlog", "1024",
                ]
                with ServerSubprocess(model="V3_asyncio", db_path=db, extra_args=extra) as srv:
                    return run_load_simulation(
                        LoadGenConfig(
                            host="127.0.0.1",
                            port=srv.port,
                            num_clients=150,
                            seed=seed,
                            arrival_window_sec=0.3,
                            download_paper=True,
                            num_saves_per_client=0,
                            do_submit=False,
                            so_rcvbuf=buf_bytes,
                            slow_reader_delay_sec=0.015,
                            disconnect_prob_override=0.0,
                        )
                    )

            bundle = run_repeated_seeds(
                seeds=seeds,
                single_seed_fn=_buf_seed,
                metric_extractors={
                    "paper_mean_ms": lambda r: r["latency_by_type_ms"].get("GET_PAPER", {}).get("mean_ms", 0.0),
                    "paper_p95_ms": lambda r: r["latency_by_type_ms"].get("GET_PAPER", {}).get("p95_ms", 0.0),
                    "paper_p99_ms": lambda r: r["latency_by_type_ms"].get("GET_PAPER", {}).get("p99_ms", 0.0),
                    "fairness_jain": lambda r: r["jains_fairness_response_rate"],
                },
            )
            buffer_results[label] = bundle
            a = bundle["aggregated"]
            csv_rows.append(
                {
                    "experiment_part": "SocketBuffer_110KB_Paper",
                    "setting": label,
                    "mean_ms": a["paper_mean_ms"]["mean"],
                    "mean_ci95": a["paper_mean_ms"]["ci95"],
                    "p95_ms": a["paper_p95_ms"]["mean"],
                    "p95_ci95": a["paper_p95_ms"]["ci95"],
                    "fairness_jain": a["fairness_jain"]["mean"],
                }
            )

    payload = {
        "experiment": "E8_TCP_Tuning_NoDelay_and_Socket_Buffers",
        "environment": env,
        "nagle_split_write": nagle_results,
        "socket_buffers_large_paper": buffer_results,
    }
    out_path = save_experiment_output("e8_tcp_tuning", payload, csv_rows)
    print(f"[E8] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E8: TCP Tuning")
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e8(args.seeds)


if __name__ == "__main__":
    main()
