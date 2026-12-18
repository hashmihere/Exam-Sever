# Scalable Online-Exam TCP Server — Transport-Layer Design, Load Testing & Hardening

Complete working implementation, multi-seed experimental benchmark suite (**E1–E8**), isolated lab topology, analytical capacity model, and technical deliverables (**D1–D6**) for **Computer Networks – Assignment 3** (Submitted to **Dr. Tahir Maqsood**).

---

## Team Members & Equal Work Division (50% / 50%)

Every module, test, experiment, and report section in this repository was developed and committed separately under each student's respective GitHub account and merged via dedicated Pull Requests:

| # | Team Member | Reg. No. | GitHub Account | Modules, Tests & Docs Owned | Experiments & Report Sections Owned | Share |
| :---: | :--- | :--- | :--- | :--- | :--- | :---: |
| 1 | **Noor Abdullah** | `SP25-BSE-110` | [@noorabdullah2006](https://github.com/noorabdullah2006) | `database/schema.sql`, `database/seed_db.py`, `server/protocol.py`, `server/store.py`, `server/session.py`, `server/handler.py`, `client/exam_client.py`, `tests/test_protocol.py`, `tests/test_store_idempotency.py`, `docs/PROTOCOL_SPEC.md`, `Proposal.docx`, `reports/D1_Proposal.*`, `reports/D6_Contribution_and_Ethics.*` | **E3** (Deadline spike & WAL group commit), **E4** (`TIME_WAIT` & connection reuse), **E5** (Failures & `SIGKILL` crash recovery), **E8** (Nagle & socket buffers); Report §1, §3, §4, §6.3–6.5, §6.8 | **50%** |
| 2 | **Abdur Rehman Hashmi** | `SP25-BSE-002` | [@hashmihere](https://github.com/hashmihere) | `server/config.py`, `server/cli_args.py`, `server/limits.py`, `server/metrics.py`, `server/server_threaded.py` (V1), `server/server_pool.py` (V2), `server/server_async.py` (V3), `server/dashboard.py`, `loadgen/*`, `labnet/*`, `tests/test_limits_nat.py`, `tests/test_servers_e2e.py`, `run.bat`, `run_all.*`, `Final_Report.docx`, `reports/D4_Final_Report.*`, `reports/D5_Demo_and_Viva_Guide.*` | **E1** (V1/V2/V3 scaling), **E2** (Login burst & `listen()` backlog), **E6** (Heterogeneous paths & dead-peer), **E7** (NAT limits & Slowloris defense), `analytical_model.py`, `plot_results.py`; Report §2, §5, §6.1–6.2, §6.6–6.7, §7–11 | **50%** |

> You can verify individual contributions in GitHub under **Pull Requests (Closed)**, **Insights → Contributors**, or locally via `git log --stat --author="Noor"` and `git log --stat --author="Hashmi"`.

---

## 1. Key Capabilities

- **Pure TCP Socket Programming (Zero HTTP/RPC Frameworks)**:
  - **4-Byte Big-Endian Length-Prefixed JSON Framing (`server/protocol.py`)**: Safely handles arbitrary partial TCP reads (tested down to 1-byte chunks) and partial writes, with a strict 256 KiB frame cap and two-stage idle/body read timeouts.
  - **All 6 Required Protocol Operations (`server/handler.py`)**: `LOGIN`, `GET_PAPER`, `SAVE`, `HEARTBEAT`, `RESUME`, and `SUBMIT` (plus telemetry `STATS`), echoing client sequence numbers and authoritative server `remaining_time`.
- **Three Server Concurrency Models (`F6`)**:
  - **V1 (`server/server_threaded.py`)**: Thread-per-connection TCP server (`256 KiB` tuned thread stack).
  - **V2 (`server/server_pool.py`)**: Sharded `selectors` multiplexer dispatching frames to a bounded worker thread pool (`ThreadPoolExecutor`).
  - **V3 (`server/server_async.py`)**: Single-threaded non-blocking `asyncio` event-driven TCP server (`IOCP` / `epoll`).
- **Zero-Loss SQLite WAL Durability & Idempotency (`F3, F4, F5`)**:
  - SQLite in `WAL` mode with `FOREIGN KEY` constraints (`database/schema.sql`).
  - Supports `group_commit` (coalesces up to 128 concurrent writes in an 8 ms window into a single `PRAGMA synchronous=FULL` disk `COMMIT`), `per_save_full`, and `wal_normal`.
  - **Never acknowledges `SAVE` or `SUBMIT` before `COMMIT` finishes on disk**.
  - Deduplicates repeated `(session_id, client_seq)` `SAVE` and repeated `SUBMIT` retries, protects against out-of-order stale retries, and preserves authoritative exam deadlines across mid-exam server `SIGKILL` crashes.
- **NAT-Aware Overload & Slowloris Hardening (`F7, F8`)**:
  - Loose pre-auth per-IP admission (`600`) paired with tight pre-auth (`10 s`) and frame-body (`8 s`) timeouts, upgrading immediately upon `LOGIN`/`RESUME` to per-`session_token` connection (`2`) and token-bucket rate (`12 req/s`) limits — protecting campus NAT labs from false lockouts.

---

## 2. Project Directory Structure

```text
online-exam-server/
├── server/
│   ├── config.py             # Transport, timeout, flush-policy, and NAT limit configuration
│   ├── cli_args.py           # Unified CLI flags across V1, V2, and V3 servers
│   ├── protocol.py           # 4-byte length-prefixed TCP framing & socket option helpers
│   ├── store.py              # SQLite WAL durable engine (per-save & group-commit)
│   ├── session.py            # Active heartbeat liveness registry
│   ├── limits.py             # Two-tier NAT-aware IP & session overload controller
│   ├── metrics.py            # Latency histograms, throughput, CPU/RAM/FD counters
│   ├── handler.py            # Shared protocol state machine for V1, V2, and V3
│   ├── server_threaded.py    # V1: Thread-per-connection server
│   ├── server_pool.py        # V2: Selector-multiplexed bounded thread-pool server
│   ├── server_async.py       # V3: Event-driven asyncio server (Recommended)
│   └── dashboard.py          # Optional read-only HTML/CSS/JS live metrics dashboard
├── client/
│   └── exam_client.py        # Resilient TCP client (backoff + jitter, auto-RESUME, CLI demo)
├── database/
│   ├── schema.sql            # Relational schema (students, questions, sessions, answers, submissions)
│   └── seed_db.py            # Seeds 2,500 students (50/30/20 groups) & 25 exam questions
├── loadgen/
│   ├── profiles.py           # Campus Lab (50%), Hostel (30%), Mobile Data (20%) profiles
│   └── simulator.py          # Scalable 2,000-student asyncio TCP load generator
├── experiments/
│   ├── common.py             # 5-seed runner, 95% CI calculator, isolated server subprocess manager
│   ├── e1_concurrency.py     # E1: V1 vs V2 vs V3 (100 -> 2,000 clients)
│   ├── e2_login_burst.py     # E2: 2,000-login burst vs listen() backlog
│   ├── e3_deadline_spike.py  # E3: 2,000-submit 5s spike, group-commit vs per-save, TCP_NODELAY
│   ├── e4_time_wait.py       # E4: Persistent vs per-request sockets & TIME_WAIT accumulation
│   ├── e5_failure_recovery.py# E5: 5% drops + server SIGKILL crash/restart & reconnection storm
│   ├── e6_heterogeneous.py   # E6: Campus/Hostel/Mobile latency, Jain's fairness, dead-peer time
│   ├── e7_security_lab.py    # E7: NAT lab limits vs naive IP limits & Slowloris defense
│   ├── e8_tcp_tuning.py      # E8: Nagle split-write RTT & SO_SNDBUF/SO_RCVBUF paper download
│   ├── analytical_model.py   # Section 4.4 analytical models vs measured experiment comparison
│   ├── plot_results.py       # High-DPI PNG figure generator from measured JSON data
│   └── run_all_experiments.py# Runs all E1-E8 (5 seeds), analytical model, and graphs
├── labnet/
│   ├── Dockerfile            # Container image for isolated Linux transport lab
│   ├── docker-compose.isolated.yml # Strictly internal:true isolated Docker topology
│   ├── setup_tc_netem.sh     # Linux tc qdisc HTB + netem path shaping
│   ├── mininet_topo.py       # Mininet reference topology (Section 3.2)
│   └── capture_evidence.sh   # Automated ss -ti, nstat, sockstat, pidstat & tcpdump collector
├── tests/                    # Automated unittest/pytest suite (framing, WAL, NAT, E2E crash recovery)
├── reports/                  # Deliverables D1 (Proposal), D4 (Final Report), D5 (Demo), D6 (Ethics)
├── docs/                     # Wire protocol spec & Linux isolated lab guide
├── results/                  # Raw 5-seed JSON logs, CSV summaries, and OS TCP counter deltas
├── graphs/                   # Generated PNG charts with 95% confidence intervals
├── REQUIREMENTS_CHECKLIST.md # Item-by-item verification against the 11-page assignment PDF
├── requirements.txt
├── run.bat                   # One-click / CLI Windows launcher (interactive menu + subcommands)
├── run_all.sh                # Linux/macOS/Git-Bash end-to-end reproduction script
└── run_all.ps1               # Windows PowerShell end-to-end reproduction script
```

---

## 3. Quick Start & Easy `run.bat` Launcher (Windows)

Requires **Python 3.10+** (tested on Python 3.14.6).

On Windows, simply double-click **`run.bat`** (or run `.\run.bat` in CMD / PowerShell) for an interactive numbered menu, or pass a direct subcommand:

```bat
run.bat                  :: Opens interactive menu (auto-seeds SQLite WAL DB if missing)
run.bat demo             :: Starts server + runs 10-step student disconnect/RESUME demo
run.bat dashboard        :: Starts V3 Asyncio server (:9000) + live web dashboard (:9080)
run.bat server           :: Starts V3 Asyncio server on 127.0.0.1:9000
run.bat server-v1        :: Starts V1 Thread-per-Connection server on 127.0.0.1:9000
run.bat server-v2        :: Starts V2 Bounded Thread-Pool server on 127.0.0.1:9000
run.bat test             :: Runs all automated unit & crash-recovery integration tests
run.bat loadgen 500      :: Simulates 500 concurrent students against a local server
run.bat experiments      :: Runs all 5-seed E1-E8 experiments + analytical model + graphs
run.bat all              :: Seeds DB + runs tests + runs E1-E8 + runs client demo
```

Or manually via Python on any OS:

```bash
cd online-exam-server
pip install -r requirements.txt
python database/seed_db.py
```

---

## 4. Running Automated Tests

```bash
python -m unittest discover -s tests -v
```

---

## 5. Running the Servers, Client Demo & Load Generator

### Start a Server (V1, V2, or V3)
```bash
# Recommended V3 Event-Driven Asyncio Server (with optional live dashboard on :9080)
python server/server_async.py --host 127.0.0.1 --port 9000 --backlog 2048 --flush-policy group_commit --dashboard-port 9080

# Or V1 Thread-per-Connection Server
python server/server_threaded.py --host 127.0.0.1 --port 9000

# Or V2 Selector-Multiplexed Bounded Thread-Pool Server
python server/server_pool.py --host 127.0.0.1 --port 9000 --pool-size 128
```

### Run the Client Disconnection & `RESUME` Walkthrough
```bash
python client/exam_client.py --host 127.0.0.1 --port 9000 --student STU0001
```

### Run the Configurable Load Generator (10 to 2,000 Clients)
```bash
python loadgen/simulator.py --host 127.0.0.1 --port 9000 --clients 100 --arrival-sec 5 --saves 2 --save-interval 2 --submit-window 2
python loadgen/simulator.py --host 127.0.0.1 --port 9000 --clients 2000 --arrival-sec 10 --saves 2 --save-interval 5 --submit-window 5
```

---

## 6. Reproducing All Experiments (E1–E8), Analytical Models & Graphs

To reproduce the entire test suite, all 8 experiments (5 random seeds per configuration), analytical capacity calculations, and PNG charts in one command:

- **Linux / macOS / Git Bash**:
  ```bash
  bash run_all.sh
  ```
- **Windows PowerShell**:
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\run_all.ps1
  ```

For isolated Linux kernel experiments (`tc qdisc netem`, `ss -ti`, `nstat`, `tcpdump`, and isolated E7 `hping3` SYN-cookie hardening), follow [`docs/LINUX_LAB_GUIDE.md`](docs/LINUX_LAB_GUIDE.md).
