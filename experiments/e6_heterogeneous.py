"""
Experiment E6: Heterogeneous Network Clients & Dead-Peer Detection (`experiments/e6_heterogeneous.py`).

Runs Campus Lab (50%: 100 Mbps, 2 ms, 0% loss, shared NAT IP), Hostel Broadband
(30%: 10 Mbps, 15 ms, 0.1% loss), and Mobile Data (20%: 2 Mbps, 60 ms +/- 20 ms, 2% loss)
concurrently across 5 random seeds.
Measures:
1. Per-group latency distributions (mean, p95, p99).
2. Jain's Fairness Index across all heterogeneous groups vs within each comparable group
   (verifying >= 0.90 target among clients on comparable paths per Section 2.3).
3. Measured server-side dead-peer eviction time when a half-open / silent peer stops
   sending heartbeats.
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
from server.protocol import MSG_LOGIN, read_frame_sync, write_frame_sync


def _measure_dead_peer_eviction_sec(idle_timeout_sec: float = 1.5) -> float:
    """Measures actual server dead-peer detection & eviction time for a stalled authenticated socket."""
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "dp.db"
        initialize_and_seed_db(db, num_students=5, num_questions=3, reset_exam_state=True)
        with ServerSubprocess(
            model="V3_asyncio",
            db_path=db,
            extra_args=["--idle-timeout", str(idle_timeout_sec)],
        ) as srv:
            s = socket.create_connection(("127.0.0.1", srv.port), timeout=3.0)
            try:
                write_frame_sync(
                    s,
                    {
                        "type": MSG_LOGIN,
                        "seq": 1,
                        "student_id": "STU0001",
                        "password": default_password_for("STU0001"),
                    },
                )
                _ = read_frame_sync(s)
                # Now stop sending heartbeats and measure time until server detects & closes
                t0 = time.perf_counter()
                s.settimeout(idle_timeout_sec + 3.0)
                try:
                    _ = read_frame_sync(s, idle_timeout_sec=idle_timeout_sec + 3.0)
                except Exception:
                    pass
                return round(time.perf_counter() - t0, 3)
            finally:
                s.close()


def run_e6(num_clients: int, emulate_profiles: bool, seeds: list[int]) -> dict[str, Any]:
    env = collect_environment_metadata()
    print(
        f"[E6] Running heterogeneous mix ({num_clients} clients: 50% Campus, 30% Hostel, 20% Mobile)...",
        flush=True,
    )

    with tempfile.TemporaryDirectory() as td:
        def _one_seed(seed: int) -> dict[str, Any]:
            db_path = Path(td) / f"e6_{seed}.db"
            initialize_and_seed_db(
                db_path,
                num_students=max(1500, num_clients + 50),
                num_questions=15,
                question_padding_bytes=500,
                reset_exam_state=True,
            )
            with ServerSubprocess(
                model="V3_asyncio",
                db_path=db_path,
                extra_args=["--backlog", "2048", "--flush-policy", "group_commit", "--pre-auth-ip-max", "1500"],
            ) as srv:
                return run_load_simulation(
                    LoadGenConfig(
                        host="127.0.0.1",
                        port=srv.port,
                        num_clients=num_clients,
                        seed=seed,
                        arrival_window_sec=0.6,
                        download_paper=True,
                        num_saves_per_client=2,
                        save_interval_sec=0.15,
                        num_heartbeats_per_save=1,
                        submit_window_sec=0.5,
                        emulate_network_profiles=emulate_profiles,
                    )
                )

        bundle = run_repeated_seeds(
            seeds=seeds,
            single_seed_fn=_one_seed,
            metric_extractors={
                "campus_mean_ms": lambda r: r["latency_by_group_ms"].get("campus_lab", {}).get("mean_ms", 0.0),
                "campus_p95_ms": lambda r: r["latency_by_group_ms"].get("campus_lab", {}).get("p95_ms", 0.0),
                "hostel_mean_ms": lambda r: r["latency_by_group_ms"].get("hostel_broadband", {}).get("mean_ms", 0.0),
                "hostel_p95_ms": lambda r: r["latency_by_group_ms"].get("hostel_broadband", {}).get("p95_ms", 0.0),
                "mobile_mean_ms": lambda r: r["latency_by_group_ms"].get("mobile_data", {}).get("mean_ms", 0.0),
                "mobile_p95_ms": lambda r: r["latency_by_group_ms"].get("mobile_data", {}).get("p95_ms", 0.0),
                "campus_fairness": lambda r: r["jains_fairness_by_comparable_group"].get("campus_lab", 0.0),
                "hostel_fairness": lambda r: r["jains_fairness_by_comparable_group"].get("hostel_broadband", 0.0),
                "mobile_fairness": lambda r: r["jains_fairness_by_comparable_group"].get("mobile_data", 0.0),
                "global_goodput_fairness": lambda r: r["jains_fairness_goodput"],
                "lost_acked_answers": lambda r: float(r["lost_acked_answers"]),
            },
        )

    measured_eviction_sec = _measure_dead_peer_eviction_sec(idle_timeout_sec=1.5)
    a = bundle["aggregated"]
    csv_rows = [
        {
            "group": "campus_lab (50%)",
            "mean_lat_ms": a["campus_mean_ms"]["mean"],
            "mean_lat_ci95": a["campus_mean_ms"]["ci95"],
            "p95_lat_ms": a["campus_p95_ms"]["mean"],
            "p95_lat_ci95": a["campus_p95_ms"]["ci95"],
            "intra_group_jains_fairness": a["campus_fairness"]["mean"],
        },
        {
            "group": "hostel_broadband (30%)",
            "mean_lat_ms": a["hostel_mean_ms"]["mean"],
            "mean_lat_ci95": a["hostel_mean_ms"]["ci95"],
            "p95_lat_ms": a["hostel_p95_ms"]["mean"],
            "p95_lat_ci95": a["hostel_p95_ms"]["ci95"],
            "intra_group_jains_fairness": a["hostel_fairness"]["mean"],
        },
        {
            "group": "mobile_data (20%)",
            "mean_lat_ms": a["mobile_mean_ms"]["mean"],
            "mean_lat_ci95": a["mobile_mean_ms"]["ci95"],
            "p95_lat_ms": a["mobile_p95_ms"]["mean"],
            "p95_lat_ci95": a["mobile_p95_ms"]["ci95"],
            "intra_group_jains_fairness": a["mobile_fairness"]["mean"],
        },
    ]

    payload = {
        "experiment": "E6_Heterogeneous_Network_Clients",
        "environment": env,
        "emulate_network_profiles": emulate_profiles,
        "dead_peer_detection_check": {
            "configured_idle_timeout_sec": 1.5,
            "measured_eviction_sec": measured_eviction_sec,
            "production_idle_timeout_sec": 45.0,
            "production_heartbeat_interval_sec": 15.0,
            "os_keepalive_worst_case_sec": 30 + 3 * 10,
        },
        "results": bundle,
    }
    out_path = save_experiment_output("e6_heterogeneous", payload, csv_rows)
    print(f"[E6] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E6: Heterogeneous Clients")
    parser.add_argument("--clients", type=int, default=400)
    parser.add_argument("--no-emulate", action="store_true", help="Disable user-space profile delay (use when inside Linux tc netem)")
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e6(args.clients, not args.no_emulate, args.seeds)


if __name__ == "__main__":
    main()
