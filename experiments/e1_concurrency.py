"""
Experiment E1: Concurrency Model Comparison (`experiments/e1_concurrency.py`).

Compares V1 (`server_threaded.py`), V2 (`server_pool.py`), and V3 (`server_async.py`)
as concurrent client counts ramp from 100 -> 500 -> 1,000 -> 2,000 across 5 random seeds.
Measures latency (mean, p95, p99), throughput, server CPU%, RSS memory (MB),
open OS handles/FDs, and connection failure rate.
"""

from __future__ import annotations

import argparse
import sys
import tempfile
import threading
import time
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


def run_e1(
    client_counts: list[int],
    models: list[str],
    seeds: list[int],
) -> dict[str, Any]:
    env = collect_environment_metadata()
    configs_out: list[dict[str, Any]] = []
    csv_rows: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as td:
        for model in models:
            for n_clients in client_counts:
                print(f"[E1] Running {model} with {n_clients} concurrent clients ({len(seeds)} seeds)...", flush=True)

                def _one_seed(seed: int) -> dict[str, Any]:
                    db_path = Path(td) / f"e1_{model}_{n_clients}_{seed}.db"
                    initialize_and_seed_db(
                        db_path,
                        num_students=max(2200, n_clients + 50),
                        num_questions=15,
                        question_padding_bytes=400,
                        reset_exam_state=True,
                    )
                    arrival_sec = max(0.4, n_clients / 600.0)
                    submit_sec = max(0.4, n_clients / 800.0)

                    with ServerSubprocess(
                        model=model,
                        db_path=db_path,
                        extra_args=[
                            "--backlog", "2048",
                            "--flush-policy", "group_commit",
                            "--max-connections", "3000",
                            "--pre-auth-ip-max", "1500",
                        ],
                    ) as srv:
                        stop_sampler = threading.Event()

                        def _bg_sample() -> None:
                            while not stop_sampler.is_set():
                                srv.sample_resources()
                                time.sleep(0.15)

                        st = threading.Thread(target=_bg_sample, daemon=True)
                        st.start()
                        try:
                            sim = run_load_simulation(
                                LoadGenConfig(
                                    host="127.0.0.1",
                                    port=srv.port,
                                    num_clients=n_clients,
                                    seed=seed,
                                    arrival_window_sec=arrival_sec,
                                    num_saves_per_client=2,
                                    save_interval_sec=0.15,
                                    num_heartbeats_per_save=1,
                                    submit_window_sec=submit_sec,
                                    disconnect_prob_override=0.0,
                                    duplicate_retry_prob=0.0,
                                )
                            )
                        finally:
                            stop_sampler.set()
                            st.join(timeout=1.0)
                        sim["server_proc_resources"] = srv.resource_summary()
                        return sim

                agg_bundle = run_repeated_seeds(
                    seeds=seeds,
                    single_seed_fn=_one_seed,
                    metric_extractors={
                        "mean_latency_ms": lambda r: r["overall_latency_ms"]["mean_ms"],
                        "p95_latency_ms": lambda r: r["overall_latency_ms"]["p95_ms"],
                        "p99_latency_ms": lambda r: r["overall_latency_ms"]["p99_ms"],
                        "save_p99_ms": lambda r: r["latency_by_type_ms"].get("SAVE", {}).get("p99_ms", 0.0),
                        "throughput_rps": lambda r: r["throughput_rps"],
                        "failure_rate_pct": lambda r: r["failure_rate_pct"],
                        "peak_rss_mb": lambda r: r["server_proc_resources"]["peak_rss_mb"],
                        "peak_cpu_percent": lambda r: r["server_proc_resources"]["peak_cpu_percent"],
                        "peak_handles_or_fds": lambda r: r["server_proc_resources"]["peak_handles_or_fds"],
                        "fairness_jain": lambda r: r["jains_fairness_response_rate"],
                    },
                )
                entry = {
                    "model": model,
                    "num_clients": n_clients,
                    **agg_bundle,
                }
                configs_out.append(entry)
                a = agg_bundle["aggregated"]
                csv_rows.append(
                    {
                        "model": model,
                        "num_clients": n_clients,
                        "mean_lat_ms": a["mean_latency_ms"]["mean"],
                        "mean_lat_ci95": a["mean_latency_ms"]["ci95"],
                        "p95_lat_ms": a["p95_latency_ms"]["mean"],
                        "p95_lat_ci95": a["p95_latency_ms"]["ci95"],
                        "p99_lat_ms": a["p99_latency_ms"]["mean"],
                        "throughput_rps": a["throughput_rps"]["mean"],
                        "throughput_ci95": a["throughput_rps"]["ci95"],
                        "peak_rss_mb": a["peak_rss_mb"]["mean"],
                        "peak_cpu_pct": a["peak_cpu_percent"]["mean"],
                        "peak_handles_fds": a["peak_handles_or_fds"]["mean"],
                        "failure_rate_pct": a["failure_rate_pct"]["mean"],
                        "fairness_jain": a["fairness_jain"]["mean"],
                    }
                )

    payload = {
        "experiment": "E1_Concurrency_Model_Comparison",
        "environment": env,
        "configurations": configs_out,
    }
    out_path = save_experiment_output("e1_concurrency", payload, csv_rows)
    print(f"[E1] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E1: Concurrency Model Comparison")
    parser.add_argument("--clients", type=int, nargs="+", default=[100, 500, 1000, 2000])
    parser.add_argument(
        "--models",
        nargs="+",
        default=["V1_threaded", "V2_thread_pool", "V3_asyncio"],
    )
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e1(args.clients, args.models, args.seeds)


if __name__ == "__main__":
    main()
