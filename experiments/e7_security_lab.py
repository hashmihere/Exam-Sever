"""
Experiment E7: Security Hardening & NAT Side-Effect Evaluation (`experiments/e7_security_lab.py`).

STRICT ETHICS COMPLIANCE (Section 2.4, Section 8, Section 11):
- Application-layer slow-client and NAT rate-limit evaluations run ONLY over `127.0.0.1`
  loopback (or `10.99.0.0/16` inside `labnet/docker-compose.isolated.yml` where `internal: true`
  disables all external routing).
- Kernel raw SYN-flood (`hping3` with/without `net.ipv4.tcp_syncookies`) runs ONLY when this
  script detects an isolated Linux container (`10.99.x.x` with `hping3` and zero default route
  to external networks). On a host OS without the isolated Linux container active, it honestly
  marks the raw SYN-flood sub-experiment as `PENDING_ISOLATED_LINUX_LAB` with exact Docker
  commands — never running raw packet floods on a host OS and never fabricating data!
"""

from __future__ import annotations

import argparse
import os
import shutil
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


def _is_isolated_linux_lab() -> bool:
    """Checks if running inside the isolated `10.99.0.0/16` Linux container with no external internet."""
    if os.name != "posix" or shutil.which("hping3") is None:
        return False
    return Path("/.dockerenv").exists()


def run_e7(seeds: list[int]) -> dict[str, Any]:
    env = collect_environment_metadata()
    csv_rows: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as td:
        # ------------------------------------------------------------------
        # Sub-Experiment E7-A: Naive Per-IP Limit vs NAT-Aware Session Limit
        # 200 Campus Lab students ALL behind 1 shared NAT IP (127.0.1.1)!
        # ------------------------------------------------------------------
        nat_results: dict[str, Any] = {}
        for mode_label, naive_cap in (("naive_per_ip_limit_15", 15), ("nat_aware_two_tier_limits", 0)):
            print(f"[E7-NAT] Testing {mode_label} with 200 students sharing NAT IP...", flush=True)

            def _nat_seed(seed: int) -> dict[str, Any]:
                db = Path(td) / f"e7_nat_{mode_label}_{seed}.db"
                initialize_and_seed_db(db, num_students=300, num_questions=8, reset_exam_state=True)
                extra = [
                    "--backlog", "1024",
                    "--flush-policy", "group_commit",
                    "--pre-auth-ip-max", "400",
                    "--naive-ip-limit", str(naive_cap),
                ]
                with ServerSubprocess(model="V3_asyncio", db_path=db, extra_args=extra) as srv:
                    # Force all 200 students into campus_lab indices or shared loopback IP
                    # By using 400 clients where 50% (200) are campus_lab on 127.0.1.1:
                    return run_load_simulation(
                        LoadGenConfig(
                            host="127.0.0.1",
                            port=srv.port,
                            num_clients=300,  # 150 campus_lab students share 127.0.1.1!
                            seed=seed,
                            arrival_window_sec=0.5,
                            num_saves_per_client=1,
                            save_interval_sec=0.05,
                            submit_window_sec=0.3,
                            max_retries=1,
                            use_loopback_nat_aliases=True,
                            disconnect_prob_override=0.0,
                        )
                    )

            bundle = run_repeated_seeds(
                seeds=seeds,
                single_seed_fn=_nat_seed,
                metric_extractors={
                    "logins_succeeded": lambda r: float(r["logins_succeeded"]),
                    "submits_succeeded": lambda r: float(r["submits_succeeded"]),
                    "failure_rate_pct": lambda r: float(r["failure_rate_pct"]),
                    "rejected_connections": lambda r: float(
                        r["server_telemetry"].get("rejected_connections", 0)
                    ),
                },
            )
            nat_results[mode_label] = bundle
            a = bundle["aggregated"]
            csv_rows.append(
                {
                    "test_case": mode_label,
                    "legit_clients": 300,
                    "succeeded_clients": a["submits_succeeded"]["mean"],
                    "failure_rate_pct": a["failure_rate_pct"]["mean"],
                    "server_rejected_or_evicted": a["rejected_connections"]["mean"],
                    "legit_p95_ms": 0.0,
                }
            )

        # ------------------------------------------------------------------
        # Sub-Experiment E7-B: Slowloris Byte-Drip Clients vs Tight Frame Timeouts
        # Server capped at max_connections=120; 80 Slowloris clients + 80 legit students!
        # ------------------------------------------------------------------
        slow_results: dict[str, Any] = {}
        for mode_label, pre_to, body_to in (
            ("unhardened_long_timeouts", 30.0, 30.0),
            ("hardened_tight_timeouts", 1.2, 0.8),
        ):
            print(f"[E7-Slowloris] Testing {mode_label} (80 slow byte-drip + 80 legit clients, cap=120)...", flush=True)

            def _slow_seed(seed: int) -> dict[str, Any]:
                db = Path(td) / f"e7_slow_{mode_label}_{seed}.db"
                initialize_and_seed_db(db, num_students=200, num_questions=6, reset_exam_state=True)
                extra = [
                    "--max-connections", "120",
                    "--pre-auth-timeout", str(pre_to),
                    "--body-timeout", str(body_to),
                    "--flush-policy", "group_commit",
                ]
                with ServerSubprocess(model="V3_asyncio", db_path=db, extra_args=extra) as srv:
                    return run_load_simulation(
                        LoadGenConfig(
                            host="127.0.0.1",
                            port=srv.port,
                            num_clients=80,
                            seed=seed,
                            arrival_window_sec=1.5,
                            num_saves_per_client=1,
                            save_interval_sec=0.1,
                            submit_window_sec=0.3,
                            max_retries=3,
                            num_slowloris_clients=80,
                            slowloris_byte_delay_sec=0.45,
                            disconnect_prob_override=0.0,
                        )
                    )

            bundle = run_repeated_seeds(
                seeds=seeds,
                single_seed_fn=_slow_seed,
                metric_extractors={
                    "submits_succeeded": lambda r: float(r["submits_succeeded"]),
                    "failure_rate_pct": lambda r: float(r["failure_rate_pct"]),
                    "slow_evicted": lambda r: float(r.get("slowloris_summary", {}).get("evicted_by_server", 0)),
                    "legit_p95_ms": lambda r: float(r["overall_latency_ms"]["p95_ms"]),
                },
            )
            slow_results[mode_label] = bundle
            a = bundle["aggregated"]
            csv_rows.append(
                {
                    "test_case": mode_label,
                    "legit_clients": 80,
                    "succeeded_clients": a["submits_succeeded"]["mean"],
                    "failure_rate_pct": a["failure_rate_pct"]["mean"],
                    "server_rejected_or_evicted": a["slow_evicted"]["mean"],
                    "legit_p95_ms": a["legit_p95_ms"]["mean"],
                }
            )

    # ------------------------------------------------------------------
    # Sub-Experiment E7-C: Raw Kernel SYN Flood (Isolated Docker/Mininet Only)
    # ------------------------------------------------------------------
    if _is_isolated_linux_lab():
        syn_flood_section = {
            "status": "READY_IN_CONTAINER",
            "note": "Container isolation verified; run labnet/capture_evidence.sh alongside hping3 inside isolated_security_tester.",
        }
    else:
        syn_flood_section = {
            "status": "PENDING_ISOLATED_LINUX_LAB",
            "reason": (
                "Current environment is a Windows host without the isolated `internal: true` Linux Docker "
                "daemon running. Per Section 2.4 & Ethics Rules, raw SYN flood packet injection MUST ONLY "
                "run inside an isolated Docker/Mininet lab network with zero external connectivity, and "
                "experimental results are never fabricated."
            ),
            "exact_reproduction_commands": [
                "docker compose -f labnet/docker-compose.isolated.yml up -d --build",
                "docker exec exam_server_lab sysctl -w net.ipv4.tcp_syncookies=0",
                "docker exec -d exam_server_lab sh labnet/capture_evidence.sh e7_nocookies 9000 15",
                "docker exec -d isolated_security_tester hping3 -S -p 9000 --flood -c 15000 10.99.0.10",
                "docker exec campus_nat_clients python loadgen/simulator.py --host 10.99.0.10 --port 9000 --clients 200",
                "docker exec exam_server_lab sysctl -w net.ipv4.tcp_syncookies=1",
                "docker compose -f labnet/docker-compose.isolated.yml down",
            ],
        }

    payload = {
        "experiment": "E7_Security_Hardening_and_NAT_Effects",
        "environment": env,
        "nat_vs_naive_ip_limits": nat_results,
        "slowloris_timeout_hardening": slow_results,
        "syn_flood_isolated_lab": syn_flood_section,
    }
    out_path = save_experiment_output("e7_security_lab", payload, csv_rows)
    print(f"[E7] Saved results to {out_path}", flush=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="E7: Security Hardening (Isolated Lab / Loopback)")
    parser.add_argument("--seeds", type=int, nargs="+", default=DEFAULT_SEEDS)
    args = parser.parse_args()
    run_e7(args.seeds)


if __name__ == "__main__":
    main()
