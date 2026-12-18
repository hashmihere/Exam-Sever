"""
Experiment E2: Start-of-Exam Login Burst (`experiments/e2_login_burst.py`).

Evaluates 2,000 student logins arriving in an aggressive burst (10 s vs 60 s, or scaled
arrival windows) across small (`16`), medium (`128`), and tuned (`2048`) TCP `listen()`
backlogs (5 seeds per configuration). Captures connection setup-time distributions,
login p95/p99 latency, connection retries/failures, and OS kernel `netstat -s` deltas.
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
from loadgen.simulator import LoadGenConfig, run_load_simulation


def run_e2(
    num_clients: int,
    arrival_windows: list[float],
    backlogs: list[int],
    seeds: list[int],
) -> dict[str, Any]:
    env = collect_environment_metadata()
    configs_out: list[dict[str, Any]] = []
    csv_rows: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as td:
        for arrival_sec in arrival_windows:
            for backlog in backlogs:
                print(
                    f"[E2] Burst {num_clients} logins over {arrival_sec}s | listen(backlog={backlog}) ({len(seeds)} seeds)...",
                    flush=True,
                )

                def _one_seed(seed: int) -> dict[str, Any]:
                    db_path = Path(td) / f"e2_{arrival_sec}_{backlog}_{seed}.db"
                    initialize_and_seed_db(
                        db_path,
                        num_students=max(2200, num_clients + 50),
                        num_questions=10,
                        question_padding_bytes=300,
                        reset_exam_state=True,
                    )
                    tcp_before = capture_os_tcp_statistics()
                    with ServerSubprocess(
                        model="V3_asyncio",
                        db_path=db_path,
                        extra_args=[
                            "--backlog", str(backlog),
                            "--flush-policy", "group_commit",
                            "--max-connections", "3000",
                            "--pre-auth-ip-max", "1500",
                        ],
                    ) as srv:
                        sim = run_load_simulation(
                            LoadGenConfig(
                                host="127.0.0.1",
                                port=srv.port,
                                num_clients=num_clients,
                                seed=seed,
                                arrival_window_sec=arrival_sec,
                                download_paper=True,
                                num_saves_per_client=0,
                                do_submit=False,
                                disconnect_prob_override=0.0,
                            )
                        )
                    tcp_after = capture_os_tcp_statistics()
                    sim["os_tcp_counter_deltas"] = diff_tcp_statistics(tcp_before, tcp_after)
                    return sim

                agg_bundle = run_repeated_seeds(
                    seeds=seeds,
                    single_seed_fn=_one_seed,
                    metric_extractors={
                        "connect_mean_ms": lambda r: r["connect_setup_ms"]["mean_ms"],
                        "connect_p95_ms": lambda r: r["connect_setup_ms"]["p95_ms"],
                        "connect_p99_ms": lambda r: r["connect_setup_ms"]["p99_ms"],
                        "login_mean_ms": lambda r: r["latency_by_type_ms"].get("LOGIN", {}).get("mean_ms", 0.0),
                        "login_p95_ms": lambda r: r["latency_by_type_ms"].get("LOGIN", {}).get("p95_ms", 0.0),
                        "login_p99_ms": lambda r: r["latency_by_type_ms"].get("LOGIN", {}).get("p99_ms", 0.0),
                        "initial_connect_failures": lambda r: float(r["initial_connect_failures"]),
                        "failure_rate_pct": lambda r: r["failure_rate_pct"],
                        "throughput_rps": lambda r: r["throughput_rps"],
                    },
                )
                configs_out.append(
                    {
                        "num_clients": num_clients,
                        "arrival_window_sec": arrival_sec,
                        "backlog": backlog,
                        **agg_bundle,
                    }
                )
                a = agg_bundle["aggregated"]
                csv_rows.append(
                    {
                        "num_clients": num_clients,
                        "arrival_window_sec": arrival_sec,
                        "backlog": backlog,
                        "connect_p95_ms": a["connect_p95_ms"]["mean"],
                        "connect_p95_ci95": a["connect_p95_ms"]["ci95"],
                        "login_p95_ms": a["login_p95_ms"]["mean"],
                        "login_p95_ci95": a["login_p95_ms"]["ci95"],
                        "login_p99_ms": a["login_p99_ms"]["mean"],
                        "initial_conn_fails": a["initial_connect_failures"]["mean"],
                        "final_failure_pct": a["failure_rate_pct"]["mean"],
                        "throughput_rps": a["throughput_rps"]["mean"],
                    }
                )

    payload = {
        "experiment": "E2_Start_of_Exam_Login_Burst",
        "environment": env,
        "configurations": configs_out,
    }
    out_path = save_experiment_output("e2_login_burst", payload, csv_rows)
    print(f"[E2] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E2: Start-of-Exam Login Burst")
    parser.add_argument("--clients", type=int, default=2000)
    parser.add_argument("--windows", type=float, nargs="+", default=[10.0, 60.0])
    parser.add_argument("--backlogs", type=int, nargs="+", default=[16, 128, 2048])
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e2(args.clients, args.windows, args.backlogs, args.seeds)


if __name__ == "__main__":
    main()
