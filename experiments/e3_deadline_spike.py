"""
Experiment E3: Deadline Submission Spike (`experiments/e3_deadline_spike.py`).

Tests simultaneous deadline submissions within 5 seconds across a 2x2 factorial matrix:
- Durability flush policy: `per_save_full` (individual fsync per write) vs `group_commit`
- Nagle's algorithm toggle: `TCP_NODELAY=True` vs `TCP_NODELAY=False`
Runs 5 random seeds per configuration and records SUBMIT mean/p95/p99 latency,
Jain's Fairness Index, group-commit average batch size, and lost submissions (must be 0).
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
    collect_environment_metadata,
    run_repeated_seeds,
    save_experiment_output,
)
from loadgen.simulator import LoadGenConfig, run_load_simulation


def run_e3(
    num_clients: int,
    submit_window_sec: float,
    seeds: list[int],
) -> dict[str, Any]:
    env = collect_environment_metadata()
    configs_out: list[dict[str, Any]] = []
    csv_rows: list[dict[str, Any]] = []

    matrix = [
        (num_clients, submit_window_sec, "group_commit", True),
        (min(num_clients, 500), 2.0, "group_commit", True),
        (min(num_clients, 500), 2.0, "group_commit", False),
        (min(num_clients, 500), 2.0, "per_save_full", True),
        (min(num_clients, 500), 2.0, "per_save_full", False),
    ]
    # Deduplicate if num_clients <= 500
    seen = set()
    dedup_matrix = []
    for item in matrix:
        if item not in seen:
            seen.add(item)
            dedup_matrix.append(item)

    with tempfile.TemporaryDirectory() as td:
        for n_cli, sub_win, flush_policy, tcp_nodelay in dedup_matrix:
            print(
                f"[E3] {n_cli} deadline submits in {sub_win}s | flush={flush_policy} | nodelay={tcp_nodelay}...",
                flush=True,
            )

            def _one_seed(seed: int) -> dict[str, Any]:
                db_path = Path(td) / f"e3_{n_cli}_{flush_policy}_{tcp_nodelay}_{seed}.db"
                initialize_and_seed_db(
                    db_path,
                    num_students=max(2200, n_cli + 50),
                    num_questions=10,
                    question_padding_bytes=200,
                    reset_exam_state=True,
                )
                extra = [
                    "--backlog", "2048",
                    "--flush-policy", flush_policy,
                    "--max-connections", "3000",
                    "--max-inflight", "1024",
                    "--pre-auth-ip-max", "1500",
                ]
                if not tcp_nodelay:
                    extra.append("--no-nodelay")

                with ServerSubprocess(model="V3_asyncio", db_path=db_path, extra_args=extra) as srv:
                    sim = run_load_simulation(
                        LoadGenConfig(
                            host="127.0.0.1",
                            port=srv.port,
                            num_clients=n_cli,
                            seed=seed,
                            arrival_window_sec=max(0.5, n_cli / 900.0),
                            download_paper=False,
                            num_saves_per_client=1,
                            save_interval_sec=0.05,
                            num_heartbeats_per_save=0,
                            submit_window_sec=sub_win,
                            do_submit=True,
                            tcp_nodelay=tcp_nodelay,
                            disconnect_prob_override=0.0,
                        )
                    )
                    return sim

            agg_bundle = run_repeated_seeds(
                seeds=seeds,
                single_seed_fn=_one_seed,
                metric_extractors={
                    "submit_mean_ms": lambda r: r["latency_by_type_ms"].get("SUBMIT", {}).get("mean_ms", 0.0),
                    "submit_p95_ms": lambda r: r["latency_by_type_ms"].get("SUBMIT", {}).get("p95_ms", 0.0),
                    "submit_p99_ms": lambda r: r["latency_by_type_ms"].get("SUBMIT", {}).get("p99_ms", 0.0),
                    "submit_max_ms": lambda r: r["latency_by_type_ms"].get("SUBMIT", {}).get("max_ms", 0.0),
                    "save_p95_ms": lambda r: r["latency_by_type_ms"].get("SAVE", {}).get("p95_ms", 0.0),
                    "lost_submissions": lambda r: float(n_cli - r["submits_succeeded"]),
                    "fairness_jain": lambda r: r["jains_fairness_response_rate"],
                    "avg_commit_batch": lambda r: float(
                        r["server_telemetry"].get("group_commit_avg_batch", 1.0)
                    ),
                    "throughput_rps": lambda r: r["throughput_rps"],
                },
            )
            configs_out.append(
                {
                    "num_clients": n_cli,
                    "submit_window_sec": sub_win,
                    "flush_policy": flush_policy,
                    "tcp_nodelay": tcp_nodelay,
                    **agg_bundle,
                }
            )
            a = agg_bundle["aggregated"]
            csv_rows.append(
                {
                    "num_clients": n_cli,
                    "flush_policy": flush_policy,
                    "tcp_nodelay": tcp_nodelay,
                    "submit_mean_ms": a["submit_mean_ms"]["mean"],
                    "submit_mean_ci95": a["submit_mean_ms"]["ci95"],
                    "submit_p95_ms": a["submit_p95_ms"]["mean"],
                    "submit_p95_ci95": a["submit_p95_ms"]["ci95"],
                    "submit_p99_ms": a["submit_p99_ms"]["mean"],
                    "submit_max_ms": a["submit_max_ms"]["mean"],
                    "lost_submissions": a["lost_submissions"]["mean"],
                    "fairness_jain": a["fairness_jain"]["mean"],
                    "avg_commit_batch": a["avg_commit_batch"]["mean"],
                    "throughput_rps": a["throughput_rps"]["mean"],
                }
            )

    payload = {
        "experiment": "E3_Deadline_Submission_Spike",
        "environment": env,
        "configurations": configs_out,
    }
    out_path = save_experiment_output("e3_deadline_spike", payload, csv_rows)
    print(f"[E3] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E3: Deadline Submission Spike")
    parser.add_argument("--clients", type=int, default=2000)
    parser.add_argument("--submit-window", type=float, default=5.0)
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e3(args.clients, args.submit_window, args.seeds)


if __name__ == "__main__":
    main()
