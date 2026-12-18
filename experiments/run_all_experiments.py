"""
Master Reproducible Experiment Orchestrator (`experiments/run_all_experiments.py`).

Executes E1 through E8 with 5 random seeds `[101, 202, 303, 404, 505]` per configuration,
computes the Section 4.4 analytical capacity model + theory-vs-measurement comparisons,
and generates all publication-grade PNG figures into `graphs/`.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from experiments.analytical_model import run_analytical_model
from experiments.common import DEFAULT_SEEDS
from experiments.e1_concurrency import run_e1
from experiments.e2_login_burst import run_e2
from experiments.e3_deadline_spike import run_e3
from experiments.e4_time_wait import run_e4
from experiments.e5_failure_recovery import run_e5
from experiments.e6_heterogeneous import run_e6
from experiments.e7_security_lab import run_e7
from experiments.e8_tcp_tuning import run_e8
from experiments.plot_results import generate_all_graphs


def main() -> None:
    parser = argparse.ArgumentParser(description="Run complete E1-E8 multi-seed experiment suite")
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    parser.add_argument(
        "--max-scale",
        type=int,
        default=2000,
        help="Peak client count for E1/E2/E3 (default 2000 as required by Assignment 3)",
    )
    args = parser.parse_args()

    t0 = time.perf_counter()
    seeds = args.seeds
    peak = args.max_scale
    e1_ramp = sorted({100, 500, 1000, peak}) if peak >= 1000 else sorted({50, 200, peak})

    print(f"=== Starting Assignment 3 Complete Experiment Suite (seeds={seeds}, peak={peak}) ===", flush=True)

    run_e1(client_counts=e1_ramp, models=["V1_threaded", "V2_thread_pool", "V3_asyncio"], seeds=seeds)
    run_e2(num_clients=peak, arrival_windows=[2.5, 10.0], backlogs=[16, 128, 2048], seeds=seeds)
    run_e3(num_clients=peak, submit_window_sec=5.0, seeds=seeds)
    run_e4(num_clients=250, saves_per_client=3, seeds=seeds)
    run_e5(num_clients=250, seeds=seeds)
    run_e6(num_clients=300, emulate_profiles=True, seeds=seeds)
    run_e7(seeds=seeds)
    run_e8(seeds=seeds)

    run_analytical_model()
    graphs = generate_all_graphs()

    elapsed = time.perf_counter() - t0
    print(f"=== Completed E1-E8 + Analytical Model + {len(graphs)} Graphs in {elapsed:.1f}s ===", flush=True)


if __name__ == "__main__":
    main()
