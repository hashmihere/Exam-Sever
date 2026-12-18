"""
Experiment E4: TIME_WAIT Accumulation & Ephemeral Port Exhaustion (`experiments/e4_time_wait.py`).

Compares three transport connection-lifecycle strategies across 5 random seeds:
1. `persistent_client_close`: 1 persistent TCP connection per student for all requests (Recommended).
2. `per_request_client_close`: Client opens & closes a fresh TCP socket per request (client enters TIME_WAIT).
3. `per_request_server_close`: Server closes socket after every request (`--server-closes`, server enters TIME_WAIT).
Captures real OS kernel `TIME_WAIT` socket counts on the server port, handshake overhead,
connect failures, and request latency.
"""

from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from database.seed_db import initialize_and_seed_db
from experiments.common import (
    DEFAULT_SEEDS,
    ServerSubprocess,
    capture_os_tcp_statistics,
    collect_environment_metadata,
    diff_tcp_statistics,
    run_repeated_seeds,
    save_experiment_output,
)
from loadgen.simulator import LoadGenConfig, count_os_tcp_states, run_load_simulation


def run_e4(num_clients: int, saves_per_client: int, seeds: list[int]) -> dict[str, Any]:
    env = collect_environment_metadata()
    configs_out: list[dict[str, Any]] = []
    csv_rows: list[dict[str, Any]] = []

    modes = [
        ("persistent_reuse", True, False),
        ("per_request_client_closes", False, False),
        ("per_request_server_closes", False, True),
    ]

    with tempfile.TemporaryDirectory() as td:
        for mode_name, persistent, server_closes in modes:
            print(f"[E4] Mode={mode_name} | clients={num_clients}, saves={saves_per_client}...", flush=True)

            def _one_seed(seed: int) -> dict[str, Any]:
                db_path = Path(td) / f"e4_{mode_name}_{seed}.db"
                initialize_and_seed_db(
                    db_path,
                    num_students=max(1500, num_clients + 50),
                    num_questions=10,
                    question_padding_bytes=200,
                    reset_exam_state=True,
                )
                extra = [
                    "--backlog", "2048",
                    "--flush-policy", "group_commit",
                    "--max-connections", "3000",
                    "--pre-auth-ip-max", "2000",
                ]
                if server_closes:
                    extra.append("--server-closes")

                tcp_before = capture_os_tcp_statistics()
                with ServerSubprocess(model="V3_asyncio", db_path=db_path, extra_args=extra) as srv:
                    sim = run_load_simulation(
                        LoadGenConfig(
                            host="127.0.0.1",
                            port=srv.port,
                            num_clients=num_clients,
                            seed=seed,
                            arrival_window_sec=0.4,
                            download_paper=True,
                            num_saves_per_client=saves_per_client,
                            save_interval_sec=0.03,
                            num_heartbeats_per_save=1,
                            submit_window_sec=0.3,
                            persistent_connections=persistent,
                            use_loopback_nat_aliases=False,  # Single client IP 127.0.0.1 stresses 4-tuple TIME_WAIT!
                            disconnect_prob_override=0.0,
                        )
                    )
                    tw_snap = count_os_tcp_states(srv.port)
                tcp_after = capture_os_tcp_statistics()
                sim["post_run_tcp_states"] = tw_snap
                sim["os_tcp_counter_deltas"] = diff_tcp_statistics(tcp_before, tcp_after)
                return sim

            agg_bundle = run_repeated_seeds(
                seeds=seeds,
                single_seed_fn=_one_seed,
                metric_extractors={
                    "time_wait_sockets": lambda r: float(
                        max(
                            r["os_tcp_states_end_run"].get("TIME_WAIT", 0),
                            r["post_run_tcp_states"].get("TIME_WAIT", 0),
                        )
                    ),
                    "total_handshakes": lambda r: float(r["connect_setup_ms"]["count"]),
                    "mean_latency_ms": lambda r: r["overall_latency_ms"]["mean_ms"],
                    "p95_latency_ms": lambda r: r["overall_latency_ms"]["p95_ms"],
                    "initial_connect_failures": lambda r: float(r["initial_connect_failures"]),
                    "throughput_rps": lambda r: r["throughput_rps"],
                },
            )
            configs_out.append({"mode": mode_name, "num_clients": num_clients, **agg_bundle})
            a = agg_bundle["aggregated"]
            csv_rows.append(
                {
                    "mode": mode_name,
                    "num_clients": num_clients,
                    "time_wait_sockets": a["time_wait_sockets"]["mean"],
                    "time_wait_ci95": a["time_wait_sockets"]["ci95"],
                    "total_handshakes": a["total_handshakes"]["mean"],
                    "mean_lat_ms": a["mean_latency_ms"]["mean"],
                    "p95_lat_ms": a["p95_latency_ms"]["mean"],
                    "initial_conn_fails": a["initial_connect_failures"]["mean"],
                    "throughput_rps": a["throughput_rps"]["mean"],
                }
            )

    payload = {
        "experiment": "E4_TIME_WAIT_and_Port_Exhaustion",
        "environment": env,
        "configurations": configs_out,
    }
    out_path = save_experiment_output("e4_time_wait", payload, csv_rows)
    print(f"[E4] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E4: TIME_WAIT and Port Exhaustion")
    parser.add_argument("--clients", type=int, default=300)
    parser.add_argument("--saves", type=int, default=4)
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e4(args.clients, args.saves, args.seeds)


if __name__ == "__main__":
    main()
