# Assignment 3 Requirements Verification Checklist

This checklist maps every mandatory requirement, transport-layer investigation, experiment, and deliverable from the Assignment 3 PDF directly to the verified implementation in `online-exam-server/`.

---

## 1. Functional Requirements (PDF Section 2.2)

| ID | Requirement | Implementation File(s) & Verification | Status |
| :--- | :--- | :--- | :---: |
| **F1** | Application protocol (`LOGIN`, `GET_PAPER`, `SAVE`, `HEARTBEAT`, `SUBMIT`, `RESUME`; ACK with `seq` & authoritative `remaining_time`) | `server/protocol.py`, `server/handler.py`, `docs/PROTOCOL_SPEC.md`; verified by `tests/test_servers_e2e.py` | **DONE** |
| **F2** | Length-prefixed framing handling partial TCP reads and writes | `server/protocol.py` (`!I` 4-byte header + `recv_exact_sync` / `read_frame_async`); 1-byte drip & coalesced tests pass in `tests/test_protocol.py` | **DONE** |
| **F3** | Unique session tokens & `RESUME` restoring saved answers after disconnect/restart | `server/store.py` (`exam_sessions`, `resume_sync`/`resume_async`), `client/exam_client.py`; verified in `tests/test_servers_e2e.py` & E5 | **DONE** |
| **F4** | Idempotent `SAVE` and `SUBMIT` (no duplicates or stale overwrites on retry) | `database/schema.sql` (`processed_saves` PK, `submissions` `UNIQUE`), `server/store.py`; verified in `tests/test_store_idempotency.py` | **DONE** |
| **F5** | Durable SQLite WAL storage; never ACK before disk `COMMIT`; configurable flush policy | `server/store.py` (`PRAGMA journal_mode=WAL`, `per_save_full`, `wal_normal`, `group_commit`); verified in `tests/test_store_idempotency.py` & E3 | **DONE** |
| **F6** | At least two server concurrency models implemented & compared | **Three** models: `server/server_threaded.py` (V1), `server/server_pool.py` (V2), `server/server_async.py` (V3); verified in `test_servers_e2e.py` & E1 | **DONE** |
| **F7** | Idle/read timeouts + dead-peer detection (`SO_KEEPALIVE` + `HEARTBEAT`) | `server/protocol.py` (`idle_timeout_sec=45s`, `frame_body_timeout_sec=8s`, `pre_auth_timeout_sec=10s`, `SO_KEEPALIVE`); measured in E6 & E7 | **DONE** |
| **F8** | Overload protection & NAT-aware per-IP / per-session limits | `server/limits.py` (`OverloadAndLimitController`); verified in `tests/test_limits_nat.py` & E7 | **DONE** |
| **F9** | Server-side logging, counters, latency histograms & optional dashboard | `server/metrics.py`, `server/dashboard.py` | **DONE** |
| **F10** | Configurable load generator (10 to 2,000 clients, 50/30/20 groups, bursts, drops, spikes) | `loadgen/simulator.py`, `loadgen/profiles.py`; verified up to 2,000 clients in E1/E2/E3 | **DONE** |

---

## 2. Database Requirements (Prompt Section 5)

| Requirement | Implementation | Status |
| :--- | :--- | :---: |
| SQLite WAL mode with FK & PK/UNIQUE constraints | `database/schema.sql`, `database/seed_db.py` (`students`, `questions`, `exam_sessions`, `student_answers`, `processed_saves`, `submissions`, `exam_meta`) | **DONE** |

---

## 3. Transport-Layer Items (PDF Section 3.4) & Experiments (E1–E8)

| Item / Exp | Scope | Execution & Evidence Status | Status |
| :--- | :--- | :--- | :---: |
| **E1** | V1 vs V2 vs V3 (`100, 500, 1000, 2000` clients, 5 seeds) | Executed on test host; `results/e1_concurrency.json`, `results/e1_concurrency_summary.csv`, 3 PNG graphs | **DONE** |
| **E2** | Start-of-exam login burst (`2,000` logins, `backlog 16/128/2048`, 5 seeds) | Executed on Windows host (`results/e2_login_burst.json`, PNG); Linux `somaxconn`/`nstat`/`tcpdump` scripted in `labnet/` | **DONE** (Linux kernel trace `PENDING`) |
| **E3** | Deadline spike (`2,000` submits in 5 s; `group_commit` vs `per_save_full`; `TCP_NODELAY`) | Executed (5 seeds); `results/e3_deadline_spike.json`, `graphs/e3_deadline_spike_durability.png` | **DONE** |
| **E4** | `TIME_WAIT` & port exhaustion (persistent vs client-close vs server-close) | Executed (5 seeds); `results/e4_time_wait.json`, `graphs/e4_time_wait_sockets.png` | **DONE** |
| **E5** | 5% random disconnects + server `SIGKILL` crash & reconnection storm | Executed (5 seeds); `0` lost/duplicate answers verified in SQLite; `results/e5_failure_recovery.json` | **DONE** |
| **E6** | Heterogeneous clients (50/30/20) + Jain's index + dead-peer eviction | Executed (5 seeds); Jain `>= 0.99` within groups, `1.514 s` eviction; `results/e6_heterogeneous.json` | **DONE** |
| **E7** | Security hardening (NAT limits vs naive IP limits; 80 Slowloris; isolated SYN flood) | NAT & Slowloris executed (5 seeds) in `results/e7_security_lab.json`; raw `hping3` SYN flood isolated container script in `labnet/` (`PENDING_ISOLATED_LINUX_LAB`) | **DONE** (Linux `hping3` `PENDING`) |
| **E8** | TCP tuning (`TCP_NODELAY` split-write RTT & `4/32/256 KB` buffers on 110 KB paper) | Executed (5 seeds); `results/e8_tcp_tuning.json`, `graphs/e8_tcp_tuning_buffers_and_nodelay.png` | **DONE** |
| **Analytical** | Queue sizing, Little's Law, M/M/1, `TIME_WAIT`, SYN loss delay, dead-peer | Computed & cross-checked against E3/E4/E6 in `results/analytical_model.json` | **DONE** |

---

## 4. Deliverables (D1–D6) & Launcher Scripts

| Deliverable | File Paths (`.md` + `.docx`) | Status |
| :--- | :--- | :---: |
| **D1 – Proposal** | `reports/D1_Proposal.md`, `reports/D1_Proposal.docx` | **DONE** |
| **D2 – Complete Code Repository** | `server/`, `client/`, `loadgen/`, `database/`, `experiments/`, `labnet/`, `tests/`, `README.md`, `requirements.txt`, `run.bat`, `run_all.sh`, `run_all.ps1` | **DONE** |
| **D3 – Experiment Data & Graphs** | `results/*.json`, `results/*_summary.csv`, `graphs/*.png` (10 PNG charts) | **DONE** |
| **D4 – Technical Report** | `reports/D4_Final_Report.md`, `reports/D4_Final_Report.docx` (with embedded charts) | **DONE** |
| **D5 – Demo & Viva Guide** | `reports/D5_Demo_and_Viva_Guide.md`, `reports/D5_Demo_and_Viva_Guide.docx` | **DONE** |
| **D6 – Contribution & Ethics** | `reports/D6_Contribution_and_Ethics.md`, `reports/D6_Contribution_and_Ethics.docx` (empty signature boxes ready for manual signing) | **DONE** |
