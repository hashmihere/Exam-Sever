# Computer Networks – Assignment 3: Project Proposal

## Transport-Layer Design, Load Testing and Hardening of a Scalable Online-Exam Server

**Submitted by:**

| # | Name | Registration No. |
| :---: | :--- | :--- |
| 1 | Noor Abdullah | SP25-BSE-110 |
| 2 | Abdur Rehman Hashmi | SP25-BSE-002 |

**Submitted to:** Dr. Tahir Maqsood  
**Submitted on:** 17-12-2026

---

## 1. Problem Analysis

The university plans to run a synchronous, timed online mid-term examination for **2,000 students at once**. Students connect from campus computer labs (many behind a single shared NAT IP), hostels/home broadband, and mobile cellular data (high delay, jitter, and 2% packet loss). Five distinct workload and network scenarios stress TCP and the server:

| Situation | Transport-Layer Stress | Main Risk |
| :--- | :--- | :--- |
| **Start-of-exam burst** (2,000 logins in 10–60 s) | `SYN` queue (`tcp_max_syn_backlog`) & accept queue (`listen(backlog)`) overflow; `1 s, 3 s, 7 s` SYN retransmissions | Slow or failed student logins |
| **Steady state** (auto-save every 30 s + periodic heartbeat) | 2,000 concurrent long-lived TCP connections; small request/response frames (`Nagle` + `Delayed ACK`) | Excessive per-connection OS threads/RAM |
| **Disconnects & reconnects** (flaky mobile / Wi-Fi drops) | Half-open TCP sockets; unknown fate of in-flight `SAVE` requests | **Lost or duplicated answers** |
| **Deadline spike** (2,000 submits within final 5 s) | Burst of durable SQLite disk writes (`fsync`) arriving simultaneously | High tail latency, missed deadline |
| **Hostile or accidental overload** | `SYN` floods, slow-reading/byte-drip (Slowloris) clients holding sockets open, reconnection storms | Service outage or collateral lockout of NAT labs |

---

## 2. Stakeholder–Requirement Matrix

| Stakeholder | Requirement (Measurable) | Conflicts With | Our Engineering Resolution & Priority |
| :--- | :--- | :--- | :--- |
| **Students** | Login `p95 < 2 s`; zero lost acknowledged answers; tolerate flaky mobile links | IT security (tight timeouts and strict per-IP caps) | **P1.** Persistent sessions with `RESUME` + idempotent `SAVE`/`SUBMIT`; `45 s` idle timeout ($3\times 15\text{ s}$ heartbeat) tolerates mobile stalls |
| **Invigilators / Exam Cell** | Server-authoritative countdown timer; reliable final submit; zero lost answers | Durability latency (`fsync` on every write) | **P1.** `ACK` sent *only after* SQLite WAL `COMMIT`; **group commit** (`8 ms` window, up to `128` ops) keeps latency low; deadline stored in `exam_meta` |
| **IT Security** | Resist `SYN` floods, Slowloris slow clients, and request abuse | Campus labs behind shared NAT IP | **P2.** Kernel `tcp_syncookies`; two-stage read timeouts (`10 s` pre-auth, `8 s` body); loose pre-auth per-IP cap (`600`), strict per-session limits post-login (`2` conns, `12 req/s`) |
| **Network Administrators** | Do not saturate campus uplink; fair sharing (`Jain >= 0.9`) | Larger socket buffers & frequent handshakes | **P2.** Persistent TCP connection per student (zero steady-state handshake/`TIME_WAIT` churn); `TCP_NODELAY` on; default kernel buffer auto-tuning |
| **University Management** | Runs on modest single commodity hardware / VM | Over-provisioning hardware | **P3.** Single-machine Python 3 `asyncio` server + embedded SQLite WAL; document CPU, RSS memory, and open handles at 2,000 clients |
| **Helpdesk** | Predictable behavior, clear failure modes, live observability | Opaque kernel tuning and silent drops | **P3.** Structured `ERROR` frames (`OVERLOADED`, `RATE_LIMITED`, `ALREADY_SUBMITTED`) with `retry_after_ms`; JSONL metrics & optional live dashboard |

**Conflict Priority Order:** **Correctness (zero lost/duplicated answers) > Availability for legitimate & NAT-ed students > Security hardening > Performance > Cost.**

---

## 3. Functional & Non-Functional Requirements

- **Functional (F1–F10):**
  - **F1:** Documented TCP application protocol (`LOGIN`, `GET_PAPER`, `SAVE` with `seq` + `question_id`, `HEARTBEAT`, `SUBMIT`, `RESUME`); server `ACK` returns echoed `seq`, `server_time`, and authoritative `remaining_time`.
  - **F2:** 4-byte big-endian (`!I`) length-prefixed UTF-8 JSON framing handling arbitrary partial TCP reads and writes (256 KiB frame cap).
  - **F3:** Cryptographic `session_token` issued at `LOGIN`; `RESUME` restores session and returns all durably stored `saved_answers`.
  - **F4:** Idempotent `SAVE` (via `processed_saves(session_id, client_seq)` + `student_answers` sequence guard) and `SUBMIT` (via `UNIQUE(session_id)`).
  - **F5:** Durable SQLite `WAL` storage (`PRAGMA synchronous=FULL`) acknowledging only *after* disk `COMMIT`, supporting `per_save_full`, `wal_normal`, and `group_commit`.
  - **F6:** Compare **three** concurrency models: **V1** thread-per-connection (`server_threaded.py`), **V2** selector-dispatched bounded thread pool (`server_pool.py`), and **V3** event-driven `asyncio` (`server_async.py`).
  - **F7:** Pre-auth (`10 s`), frame-body (`8 s`), and idle (`45 s`) timeouts plus `SO_KEEPALIVE` (`30 s + 3 x 10 s`) and application `HEARTBEAT`.
  - **F8:** Bounded global connections (`2,600`), in-flight request gate (`512`), and NAT-aware two-tier IP/session token buckets.
  - **F9:** Server-side counters, latency histograms (`mean`, `p50`, `p95`, `p99`), CPU/RSS/FD snapshots, and optional live dashboard (`dashboard.py`).
  - **F10:** Configurable `asyncio` load generator (`loadgen/simulator.py`) modeling burst, 30 s saves, heartbeats, random drops, slow clients, deadline spike, and 50/30/20 network profiles.
- **Non-Functional Targets (§2.3):** Login `p95 < 2 s` (2,000 in 60 s); connect failure rate `< 0.5%` after retries; `SAVE` steady-state `p99 < 1 s`; 2,000 deadline submits all `ACK`ed within `10 s` with zero lost submissions; **0** lost acknowledged answers across client drops and server crash; Jain's Fairness Index `>= 0.9` among comparable paths; CPU/memory/handles documented at 2,000 clients.

---

## 4. System Architecture

```text
clients (client/exam_client.py, loadgen/simulator.py)
   |
   |--- Persistent TCP (4-byte !I length + UTF-8 JSON, TCP_NODELAY, KeepAlive) --->
   v
server_threaded.py (V1)  |  server_pool.py (V2)  |  server_async.py (V3)
   |
   +---> protocol.py (length-prefixed framing, partial read/write, timeouts)
   +---> limits.py   (two-tier NAT-aware pre-auth IP & post-auth session limits)
   +---> handler.py  (shared LOGIN, GET_PAPER, SAVE, HEARTBEAT, RESUME, SUBMIT)
   +---> session.py  (active heartbeat liveness cache) & metrics.py (histograms/RSS/CPU)
   |
   v
store.py (Single background DurableCommitWorker: per_save_full / wal_normal / group_commit)
   |
   v
SQLite 3 WAL (database/schema.sql: students, questions, exam_sessions,
              student_answers, processed_saves, submissions, exam_meta)
```

---

## 5. Application Protocol Summary

- **Framing:** `[4-byte uint32 big-endian length N][N bytes UTF-8 JSON]` (`1 <= N <= 262,144`).
- **Session & Retry Semantics:** Client maintains monotonically increasing `seq`. On lost `ACK` or disconnect, client opens a new TCP socket, sends `RESUME{token}`, verifies restored answers, and retries the pending `SAVE`/`SUBMIT` with the **same `seq`**. Server deduplicates via `processed_saves` (`duplicate: true`) and returns `ERROR(code, retry_after_ms)` on transient overload so clients back off with exponential jitter. Full wire specification is in `docs/PROTOCOL_SPEC.md`.

---

## 6. Experimental Plan (E1–E8)

- **E1:** Concurrency model scaling (`100, 500, 1000, 2000` clients across V1, V2, V3).
- **E2:** Start-of-exam login burst (`2,000` logins over `2.5 s` and `10 s` × `listen(backlog)` `16, 128, 2048`).
- **E3:** Deadline submission spike (`2,000` submits in `5 s` × `group_commit` vs `per_save_full` × `TCP_NODELAY` on/off).
- **E4:** `TIME_WAIT` accumulation & port exhaustion (`persistent_reuse` vs `per_request_client_closes` vs `per_request_server_closes`).
- **E5:** Connection failures & recovery (`5%` random drops + mid-exam server `SIGKILL` crash/restart storm with vs without jitter backoff).
- **E6:** Heterogeneous clients (`50%` Campus Lab, `30%` Hostel, `20%` Mobile Data) + dead-peer eviction timing.
- **E7:** Security hardening (naive per-IP limit `15` vs NAT-aware two-tier limits; `80` Slowloris clients vs tight frame timeouts; isolated Docker `hping3` SYN-flood + `tcp_syncookies` procedure).
- **E8:** TCP tuning (`TCP_NODELAY` vs Nagle on split-write frames; `4 KB, 32 KB, 256 KB` `SO_SNDBUF`/`SO_RCVBUF` on `110 KB` paper download).
- **Methodology:** 5 repetitions per configuration (`seeds = 101, 202, 303, 404, 505`), reporting mean $\pm$ 95% confidence interval (Student's *t*, `df = 4`).

---

## 7. Risks and Mitigations

| Risk | Mitigation |
| :--- | :--- |
| Single laptop running both 2,000 clients and server introduces CPU contention | Run server in an isolated OS subprocess (`ServerSubprocess`), sample its PID resources separately, and document single-host limitation |
| Windows lacks Linux `somaxconn`, `nstat`, `tc netem`, and `tcp_syncookies` | Implement user-space profile delay/loss in `loadgen/profiles.py` and provide complete `labnet/` Docker (`internal: true`) + Mininet + `tc` scripts for Linux execution |
| Security flood tests leaking onto campus or public networks | Hardcode loopback / `10.99.0.0/16` IP guards in `simulator.py` and `e7_security_lab.py`; enforce `internal: true` in `docker-compose.isolated.yml` |
| Synchronous per-write `fsync` stalling deadline spikes on laptop SSD | Implement `group_commit` (`8 ms` batch window) and measure exact `per_save_full` vs `group_commit` trade-off in E3 |
| Emulation differs from real exam day | Explicitly document single-host loopback, synthetic group link sharing, and absence of physical Wi-Fi/NAT boxes in Report §5 & §10 |

---

## 8. Equal Work Distribution (2-Member Team)

| Member | Reg. No. | Modules Owned (Code & Tests) | Experiments & Report Sections Owned | Share |
| :--- | :--- | :--- | :--- | :---: |
| **Noor Abdullah** | `SP25-BSE-110` | `database/schema.sql`, `database/seed_db.py`, `server/protocol.py`, `server/store.py`, `server/session.py`, `server/handler.py`, `client/exam_client.py`, `tests/test_protocol.py`, `tests/test_store_idempotency.py` | **E3** (Deadline spike & durability), **E4** (`TIME_WAIT` & port reuse), **E5** (Failures & crash recovery), **E8** (TCP tuning); Report §1, §3, §4, §6.3–6.5, §6.8 | **50%** |
| **Abdur Rehman Hashmi** | `SP25-BSE-002` | `server/config.py`, `server/cli_args.py`, `server/limits.py`, `server/metrics.py`, `server/server_threaded.py` (V1), `server/server_pool.py` (V2), `server/server_async.py` (V3), `server/dashboard.py`, `loadgen/*`, `labnet/*`, `tests/test_limits_nat.py`, `tests/test_servers_e2e.py` | **E1** (Concurrency models), **E2** (Login burst & backlog), **E6** (Heterogeneous & dead-peer), **E7** (NAT limits & Slowloris/security), `analytical_model.py`, `plot_results.py`; Report §2, §5, §6.1–6.2, §6.6–6.7, §7–11 | **50%** |

Both members jointly review the trade-off analysis, stakeholder recommendations, live demo walkthrough, and all viva questions across the entire repository.
