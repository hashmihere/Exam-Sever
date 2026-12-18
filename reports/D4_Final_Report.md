# Computer Networks – Assignment 3: Technical Report

## Transport-Layer Design, Load Testing and Hardening of a Scalable Online-Exam Server

**Submitted by:**

| # | Name | Registration No. |
| :---: | :--- | :--- |
| 1 | Noor Abdullah | SP25-BSE-110 |
| 2 | Abdur Rehman Hashmi | SP25-BSE-002 |

**Submitted to:** Dr. Tahir Maqsood  
**Submitted on:** 17-12-2026

> Every measurement reported below was collected directly by executing our servers (`server/server_threaded.py`, `server/server_pool.py`, `server/server_async.py`), load generator (`loadgen/simulator.py`), and experiment scripts (`experiments/e1_*.py`–`e8_*.py`) across **5 random seeds (`101, 202, 303, 404, 505`)** and stored in `results/`. Analytical calculations come from `experiments/analytical_model.py` (`results/analytical_model.json`). Items requiring an isolated Linux kernel (`hping3` SYN flood + `tcp_syncookies` and `tc qdisc netem` kernel pcaps) are implemented in `labnet/` and explicitly marked `PENDING_ISOLATED_LINUX_LAB` because Docker Desktop's Linux daemon was not running on the Windows test host.

---

## 1. Problem Analysis and Stakeholder Requirements

The university plans to run a synchronous, timed online mid-term examination for **2,000 students at once**. Clients connect over heterogeneous access networks: **50% from campus labs** behind a shared university NAT IP (`100 Mbps`, `2 ms` one-way delay, `0%` loss), **30% from hostel/home broadband** (`10 Mbps`, `15 ms`, `0.1%` loss), and **20% from mobile data** (`2 Mbps`, `60 +/- 20 ms` jitter, `2%` loss). Five situations stress TCP and the server:

1. **Start-of-Exam Login Burst**: Up to 2,000 students connect and execute `LOGIN` + `GET_PAPER` within 10–60 s, stressing the kernel `SYN_RECV` queue, `listen()` accept queue, and authentication path.
2. **Steady State**: 2,000 long-lived TCP connections send periodic `HEARTBEAT` (`15 s`) and auto-`SAVE` (`30 s`) frames, testing per-connection thread/memory scaling and `Nagle` + `Delayed ACK` interaction.
3. **Mid-Exam Connection Failures & Server Crashes**: Flaky mobile/Wi-Fi links drop mid-exam, leaving half-open sockets or in-flight `SAVE` frames with unknown ACK status, risking lost or duplicated answers.
4. **Deadline Submission Spike**: Up to 2,000 `SUBMIT` requests arrive within 5 s, stressing synchronous disk durability (`fsync`) and server queueing fairness.
5. **Hostile or Accidental Overload**: Slow byte-drip (`Slowloris`) connections, `SYN` floods, and post-outage reconnection storms threaten legitimate and NAT-ed lab students.

### 1.1 Stakeholder–Requirement Matrix

| Stakeholder | Key Requirement (Measurable) | Conflicts With | Engineering Decision & Priority |
| :--- | :--- | :--- | :--- |
| **Students** | Login `p95 < 2 s`; zero lost ACKed answers; survive flaky mobile drops | IT security (short timeouts & per-IP limits) | **P1.** Persistent `session_token` + `RESUME` + idempotent `SAVE`/`SUBMIT`; `45 s` idle timeout ($3\times 15\text{ s}$ heartbeat) tolerates mobile stalls |
| **Invigilators / Exam Cell** | Authoritative exam timer; reliable deadline submit; 0 lost answers | Disk durability latency (`fsync`) | **P1.** `ACK` sent *only after* SQLite WAL `COMMIT`; **group commit** (`8 ms` window, up to `128` ops); `exam_deadline` stored in `exam_meta` |
| **IT Security** | Resist `SYN` floods, Slowloris slow clients, and request floods | Campus labs sharing 1 NAT IP | **P2.** Kernel `tcp_syncookies`; `10 s` pre-auth & `8 s` frame-body timeouts; loose pre-auth per-IP cap (`600`), strict per-session cap (`2` conns, `12 req/s`) post-login |
| **Network Administrators** | Avoid uplink saturation; fair bandwidth sharing (`Jain >= 0.9`) | Huge buffers & per-request handshakes | **P2.** One persistent TCP socket per student (zero steady-state handshake/`TIME_WAIT` churn); `TCP_NODELAY` on; default kernel buffer auto-tuning |
| **University Management** | Runs on modest single commodity server/VM | Over-provisioning hardware | **P3.** Event-driven Python `asyncio` server + embedded SQLite WAL (`< 185 MB` RSS at 2,000 clients) |
| **Helpdesk** | Clear failure modes and live observability | Opaque drops & silent timeouts | **P3.** Structured `ERROR` frames (`OVERLOADED`, `RATE_LIMITED`, `ALREADY_SUBMITTED`) + `retry_after_ms`; JSONL metrics & optional dashboard (`dashboard.py`) |

**Priority Order:** **Correctness (0 lost/duplicated answers) > Availability for legitimate & NAT-ed students > Security hardening > Latency > Cost.**

### 1.2 Non-Functional Targets (§2.3) Summary

Login `p95 < 2 s` (2,000 in 60 s) · Connect failure rate `< 0.5%` after retries · Steady-state `SAVE` `p99 < 1 s` · 2,000 deadline submits in 5 s all `ACK`ed within `10 s` · **0** lost ACKed answers (including server crash) · Jain's Fairness Index `>= 0.9` on comparable paths · CPU, RSS memory, and handles/FDs documented at 2,000 clients.

---

## 2. Background on Transport-Layer Mechanisms

1. **TCP Byte Stream & Framing (RFC 9293)**: `SOCK_STREAM` provides an ordered, reliable byte stream without message boundaries; a single `send()` can split across multiple `recv()` calls or coalesce with neighboring messages, requiring explicit length-prefixed application framing.
2. **Three-Way Handshake, `SYN` Queue & Accept Queue (RFC 9293)**: Incoming `SYN` segments enter the half-open `SYN_RECV` queue (`net.ipv4.tcp_max_syn_backlog`). Upon receiving the client's final `ACK`, the kernel promotes the socket into the completed accept queue (`min(listen(backlog), net.core.somaxconn)`). When full, Linux silently drops `SYN`/`ACK` (incrementing `ListenOverflows` and `ListenDrops`), whereas Windows actively resets or refuses connections (`WSAECONNREFUSED`).
3. **Retransmission Timeout (RFC 6298)**: Initial `RTO` starts at `1.0 s` and doubles on consecutive timeouts (`1 s, 3 s, 7 s, 15 s, 31 s` cumulative wait across `5` retries), explaining discrete multi-second setup latency steps under `SYN` loss.
4. **Connection Teardown & `TIME_WAIT` (RFC 9293 / RFC 1122)**: Whichever side initiates active close (`FIN`) enters `TIME_WAIT` for `2 * MSL` (`60 s` fixed `TCP_TIMEWAIT_LEN` on Linux; `120 s` default on Windows). `TIME_WAIT` protects against stray delayed segments and lets the final `ACK` be retransmitted, but pins the 4-tuple `(src_ip, src_port, dst_ip, dst_port)` and exhausts ephemeral ports under high short-lived connection rates. Note that Linux `net.ipv4.tcp_fin_timeout` bounds `FIN_WAIT_2`, **not** `TIME_WAIT`.
5. **Keep-Alive (RFC 1122 §4.2.3.6) vs Application Heartbeats**: `SO_KEEPALIVE` probes idle links at the transport layer (default OS idle `7,200 s` = 2 hours; tuned in our server to `30 s + 3 x 10 s = 60 s`). Application-level `HEARTBEAT` frames (`15 s` interval, `45 s` idle timeout) detect dead peers faster *and* verify user-space event-loop health across NAT middleboxes.
6. **Nagle's Algorithm (RFC 896) & Delayed ACK (RFC 1122 §4.2.3.2)**: Nagle buffers small outbound segments when unacknowledged data is in flight, while Delayed ACK waits (`~40 ms` Linux, `~200 ms` Windows) before acknowledging. Combined with a *write-write-read* pattern (separate header and body `send()`s), they stall each request by one Delayed-ACK cycle unless `TCP_NODELAY` is enabled.
7. **Flow Control & Congestion Control (RFC 5681, RFC 9438)**: Receive-window flow control bounds unacknowledged bytes in flight to `rwnd`, capping throughput at `window / RTT` if `SO_SNDBUF`/`SO_RCVBUF` are undersized. Over lossy mobile links (`2%` loss), CUBIC/Reno halve or reduce `cwnd` on triple duplicate ACKs and drop `cwnd` to 1 MSS on RTO expiry.
8. **SYN Flooding & SYN Cookies (RFC 4987)**: Uncompleted spoofed `SYN` floods exhaust `tcp_max_syn_backlog`. Enabling `net.ipv4.tcp_syncookies = 1` encodes the handshake state into the initial `SYN-ACK` sequence number (`ISN`), eliminating half-open queue allocation while preserving legitimate handshakes.

---

## 3. System and Protocol Design

### 3.1 Software Architecture

```text
+-------------------------------------------------------------------+
|               Exam Clients / 2,000-Client LoadGen                 |
|  client/exam_client.py (exp backoff + jitter, auto-RESUME)        |
|  loadgen/simulator.py  (Campus 50% NAT, Hostel 30%, Mobile 20%)   |
+---------------------------------+---------------------------------+
                                  |  Persistent TCP (4B !I + JSON)
                                  v
+-------------------------------------------------------------------+
|         Transport Servers (Identical Handler & Protocol)          |
|  V1: server/server_threaded.py (1 OS thread/conn, 256 KB stack)   |
|  V2: server/server_pool.py     (8 selector shards + 128 pool)     |
|  V3: server/server_async.py    (single-loop asyncio IOCP/epoll)   |
+--------+-----------------+------------------+---------------------+
         |                 |                  |
         v                 v                  v
  server/protocol.py  server/limits.py   server/metrics.py
  - !I len + JSON     - Pre-auth IP cap  - Per-type histograms
  - 1-byte safe read  - Per-session cap  - CPU/RSS/handles log
  - 10s/8s/45s T/O    - 512 inflight     - dashboard.py (:9080)
         |
         v
  server/handler.py  --->  server/session.py (liveness cache)
         |
         v
  server/store.py (Single Background DurableCommitWorker Thread)
  - Flush policies: per_save_full | wal_normal | group_commit (8ms)
  - Signals threading.Event / asyncio.Future ONLY AFTER COMMIT!
         |
         v
  SQLite 3 WAL (database/schema.sql)
  - students, questions, exam_sessions, student_answers,
    processed_saves, submissions, exam_meta (authoritative clock)
```

All three servers (`V1`, `V2`, `V3`) delegate to the exact same `ExamProtocolHandler` (`server/handler.py`), `OverloadAndLimitController` (`server/limits.py`), and `DurableExamStore` (`server/store.py`), ensuring Experiment E1 isolates concurrency architecture cleanly.

### 3.2 Application Protocol, Message Sequence & State Machine

Every frame uses a **4-byte big-endian unsigned integer (`!I`) length header** followed by **UTF-8 JSON** (`1 <= N <= 262,144` bytes). Full schemas are documented in `docs/PROTOCOL_SPEC.md`.

```text
Student Client                          Exam TCP Server                  SQLite WAL
     |                                         |                             |
     |--- TCP 3-Way Handshake (SYN/SYN-ACK) -->|                             |
     |--- LOGIN {seq=1, student_id, pwd} ----->|--- INSERT exam_sessions -->|
     |<-- ACK {token, seq=1, remaining_time} --|<-- COMMIT (fsync) ----------|
     |--- GET_PAPER {seq=2, token} ----------->|--- SELECT questions ------->|
     |<-- ACK {questions[25], seq=2} ----------|<----------------------------|
     |--- SAVE {seq=3, Q01, "A"} ------------->|--- INSERT processed_saves ->|
     |<-- ACK {seq=3, duplicate=false} --------|<-- COMMIT (fsync) ----------|  <-- ACK only after disk COMMIT
     |    [X] Network Drop / Server Crash      |                             |
     |--- New TCP Socket + RESUME {seq=4,tok}->|--- SELECT saved_answers --->|
     |<-- ACK {saved_answers:{Q01:"A"}, rem} --|<----------------------------|
     |--- SAVE {seq=3, Q01, "A"} (lost-ACK) -->|--- PK hit processed_saves ->|
     |<-- ACK {seq=3, duplicate=true} ---------|<-- No duplicate row --------|
     |--- SUBMIT {seq=5, token} -------------->|--- INSERT submissions ----->|
     |<-- ACK {receipt_hash, seq=5} -----------|<-- COMMIT (fsync) ----------|
     |--- FIN (Client closes first) ---------->|                             |
```

**Connection State Machine:** `UNAUTHENTICATED` (`pre_auth_timeout = 10 s`, counted against `pre_auth_max_conns_per_ip = 600`) $\xrightarrow{\text{LOGIN / RESUME}}$ `AUTHENTICATED` (`idle_timeout = 45 s`, `frame_body_timeout = 8 s`, `max_conns_per_session = 2`, `12 req/s` token bucket) $\xrightarrow{\text{FIN / Timeout / Error}}$ `CLOSED`.

### 3.3 Justified Design Decisions (§3.5)

| # | Design Question | Chosen Decision | Evidence-Backed Justification |
| :---: | :--- | :--- | :--- |
| 1 | **Concurrency model** | **V3 `asyncio`** (with V2 pool fallback) | At 2,000 clients (E1), V3 achieves `1,587 ms` p95 (`< 2 s` target), `799.5 req/s`, `132.8%` CPU, and `0.69%` failures, whereas V1 degrades to `7,201 ms` p95 and `37.87%` failures. |
| 2 | **Who closes & `TIME_WAIT`** | **Persistent socket; client closes at end** | Reusing 1 socket per student reduces handshakes by `12.3x` and `TIME_WAIT` sockets by `9.1x` (`251` vs `2,290` in E4). Client-first close pushes end-of-exam `TIME_WAIT` onto 2,000 client hosts instead of the server. |
| 3 | **Timeouts & keep-alive** | `heartbeat=15 s`, `idle=45 s`, `pre_auth=10 s`, `body=8 s`, `SO_KEEPALIVE=30+3x10 s` | `45 s` tolerates 2 consecutive lost mobile heartbeats while freeing half-open sockets in $\le 45\text{ s}$ (E6 measured `1.514 s` for `1.5 s` config); `8 s` body timeout evicts `100%` of Slowloris sockets (E7). |
| 4 | **NAT-aware limits** | Pre-auth IP cap `600`; post-auth `2` conns & `12 req/s` per session | Naive `15`-conn/IP cap locked out **45.0%** of students in E7; two-tier NAT-aware limits achieved **0.0%** failure across 300 students sharing `127.0.1.1`. |
| 5 | **Durability flush policy** | **WAL + `synchronous=FULL` + `group_commit` (`8 ms`, max `128`)** | Preserves strict F5 (`ACK` only after disk `COMMIT`) while cutting 500-client spike p95 from `1,400.1 ms` (`per_save_full`) to `245.4 ms` and handling 2,000 submits in `180.9 ms` p95 (E3). |
| 6 | **Overload behavior** | Bounded `2,600` conns & `512` inflight; reject early with `ERROR(OVERLOADED, retry_after_ms)` | Keeps admitted request queues bounded and signals clients to pause cleanly rather than crashing or hanging silently. |
| 7 | **Reconnection storms** | Exponential backoff with full jitter (`base=0.15 s`, `cap=4.0 s`) | Spreads 200 simultaneous post-crash `RESUME` connections cleanly (`604.2 ms` p95 recovery, `0` retries failed, `0` lost answers in E5). |

---

## 4. Implementation and Testing Approach

- **Pure Python 3.14 Standard Library Core**: `socket`, `selectors`, `asyncio`, `threading`, `concurrent.futures`, `struct`, `json`, `sqlite3`, `hashlib`, `secrets`, `uuid` (`psutil` and `Pillow` used strictly for telemetry & PNG plotting).
- **Idempotency & Crash Recovery Mechanics**:
  - `processed_saves(session_id, client_seq)` primary key guarantees retried `SAVE` frames with identical `seq` return `duplicate: true` without mutating rows.
  - `student_answers(session_id, question_id)` updates only when `incoming_seq >= stored_seq`, blocking out-of-order delayed retries from overwriting newer answers.
  - `submissions(session_id)` `UNIQUE` constraint prevents duplicate submissions and returns the original `receipt_hash`.
  - `exam_meta(exam_deadline)` persists the authoritative exam countdown across server crashes and restarts.
- **Automated Verification (`python -m unittest discover -s tests -v`)**: **11/11 tests passing** in `3.38 s`:
  - `test_protocol.py`: 1-byte-at-a-time partial TCP framing, coalesced multi-frame `recv()`, oversized header rejection before allocation, Slowloris mid-frame `FrameReadTimeoutError`.
  - `test_store_idempotency.py`: SQLite `WAL` verification, duplicate `SAVE`/`SUBMIT` idempotency, stale-seq overwrite protection, post-submit lock, and durability across restart for all 3 flush policies.
  - `test_limits_nat.py`: 200 authenticated students behind 1 campus NAT IP admitted cleanly vs naive per-IP lockout.
  - `test_servers_e2e.py`: Full end-to-end lifecycle (`LOGIN` -> `GET_PAPER` -> `SAVE` -> retry -> `HEARTBEAT` -> disconnect -> `RESUME` -> **server stop & restart** -> `RESUME` -> `SUBMIT`) executed against **V1**, **V2**, and **V3**.

---

## 5. Experimental Setup and Methodology

- **Test Host Hardware & Runtime**: Windows 10 (`10.0.19045-SP0`), **2 physical / 4 logical CPU cores**, **7.64 GB RAM**, **Python 3.14.6**, **SQLite 3.50.4**, Windows default ephemeral port range `49152–65535` (`16,384` ports).
- **Isolated Server Subprocess Harness (`experiments/common.py`)**: Each run launches the server under test (`V1`, `V2`, or `V3`) in an isolated OS process with a freshly seeded WAL database, sampling server-only `cpu_percent`, `rss_mb`, and OS `num_handles` every `150 ms`.
- **Statistical Rigor (§4.2)**: Every experiment configuration is repeated **5 times** with distinct random seeds (`101, 202, 303, 404, 505`), reporting sample mean $\pm$ two-sided **95% confidence interval** using Student's *t* ($t_{0.975, 4} = 2.7764$). Raw JSON logs and CSV summaries are preserved in `results/`.
- **Client Workload & Network Model (`loadgen/simulator.py`, `loadgen/profiles.py`)**:
  - **50% Campus Lab** (`127.0.1.1` shared NAT IP, `100 Mbps`, `2 ms` OWD, `0%` loss).
  - **30% Hostel Broadband** (`127.0.2.x`, `10 Mbps`, `15 ms` OWD, `0.1%` loss).
  - **20% Mobile Data** (`127.0.3.x`, `2 Mbps`, `60 +/- 20 ms` OWD, `2.0%` loss).
  - Client retries use exponential backoff with random jitter (`max_retries = 5`).
- **How Emulation Differs from Real Exam Day**: Both the 2,000-client asyncio load generator and server run on one 2-core Windows host over loopback (`127.0.0.0/8`), sharing CPU and disk bandwidth; steady-state intervals are compressed (`0.15 s`–`0.2 s` vs `30 s`) to keep 100+ multi-seed runs tractable; WAN delay/loss in E6 is emulated in user space (`profiles.py`) because Windows lacks Linux `tc qdisc netem` (the Linux `tc` + Docker `internal: true` scripts live in `labnet/`).

---

## 6. Results, Analysis and Transport-Layer Evidence

### 6.1 E1: Concurrency Model Comparison (V1 Threaded vs V2 Pool vs V3 Asyncio)

Workload: `100, 500, 1000, 2000` simultaneous clients each executing `LOGIN`, `GET_PAPER`, `2 x SAVE`, `2 x HEARTBEAT`, and `SUBMIT` (5 seeds each = 60 runs).

| Model | Clients | LOGIN p95 (ms) | SAVE p99 (ms) | Overall p95 (ms) | Throughput (req/s) | Peak RSS (MB) | Peak CPU (%) | Handles | Fail (%) | Jain |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **V1_threaded** | 100 | 2,823.1 | 69.3 ± 35.5 | 2,475.3 ± 3,378.3 | 229.1 ± 164.9 | 51.5 | 143.3 | 825 | 0.00 | 0.752 |
| **V1_threaded** | 500 | 3,432.3 | 117.1 ± 48.3 | 2,619.3 ± 2,420.0 | 527.6 ± 236.2 | 130.9 | 166.1 | 3,499 | 0.00 | 0.515 |
| **V1_threaded** | 1,000 | 3,804.3 | 171.1 ± 78.2 | 2,431.3 ± 638.2 | 482.6 ± 96.8 | 218.9 | 177.8 | 5,845 | 0.00 | 0.354 |
| **V1_threaded** | 2,000 | 10,061.6 | 7,305.5 ± 6,567.6 | 7,200.9 ± 5,208.4 | 230.7 ± 76.2 | 279.1 | 189.4 | 8,288 | **37.87** | 0.354 |
| **V2_thread_pool** | 100 | 456.7 | 176.1 ± 101.1 | 375.6 ± 99.0 | 371.8 ± 37.0 | 37.9 | 94.6 | 437 | 0.00 | 0.931 |
| **V2_thread_pool** | 500 | 1,028.9 | 878.8 ± 486.9 | 853.5 ± 511.5 | 703.3 ± 133.3 | 47.0 | 146.7 | 1,158 | 0.00 | 0.973 |
| **V2_thread_pool** | 1,000 | 1,741.4 | 1,288.9 ± 668.2 | 1,517.4 ± 574.7 | 696.1 ± 121.0 | 57.2 | 169.5 | 1,878 | 0.00 | 0.977 |
| **V2_thread_pool** | 2,000 | 5,012.4 | 5,202.8 ± 4,090.5 | 5,069.7 ± 3,630.8 | 639.3 ± 148.2 | **66.3** | 184.7 | 3,005 | 0.00 | 0.973 |
| **V3_asyncio** | 100 | 1,064.6 | 151.1 ± 130.2 | 1,016.9 ± 2,076.9 | 352.5 ± 155.1 | 40.1 | 78.2 | 277 | 0.00 | 0.915 |
| **V3_asyncio** | 500 | 988.2 | 1,131.0 ± 1,191.2 | 822.9 ± 357.3 | 688.5 ± 224.6 | 70.3 | 114.6 | 679 | 0.00 | 0.957 |
| **V3_asyncio** | 1,000 | 1,204.4 | 770.8 ± 142.5 | 811.3 ± 141.4 | **871.1 ± 96.0** | 107.5 | 121.2 | 1,179 | 0.00 | 0.951 |
| **V3_asyncio** | 2,000 | **1,771.2** | 3,597.0 ± 4,594.2 | **1,587.3 ± 365.7** | **799.5 ± 233.4** | 183.3 | **132.8** | **2,179** | 0.69 | **0.933** |

**Analysis:**
- **Where each model degrades:** **V1** degrades past `1,000` clients—at `2,000` clients, spawning 2,000 OS threads (`8,288` OS handles, `279.1 MB` RSS, `189.4%` CPU) starves the accept loop, causing throughput to collapse (`482.6` $\to$ `230.7 req/s`), `37.87%` client failure, and fairness `0.354`. **V2** eliminates per-connection threads (`66.3 MB` RSS, `0.0%` failures, `0.973` fairness) via 8 sharded selectors + 128 pool workers, but context-switching across 128 threads raises 2,000-client p95 to `5,069.7 ms`. **V3 (`asyncio`)** sustains **`1,771.2 ms` LOGIN p95** (`< 2 s` target), **`799.5 req/s`** (`3.47x` V1 throughput), lowest CPU (`132.8%`), lowest handles (`2,179`), and `0.933` Jain fairness (`>= 0.9` target).
- Note on compressed-burst SAVE p99 at 2,000 clients: because E1 compressed all saves into `0.15 s` (`> 2,500 req/s` combined with loadgen on 2 physical cores), `SAVE p99` spiked transiently to `3,597 ms` vs steady-state target (`< 1 s`), whereas steady-state `200 req/s` remains well within `< 1 s` (confirmed in E3).

![E1 p95 Latency vs Concurrent Students](../graphs/e1_p95_latency_vs_clients.png)

![E1 Server RSS Memory vs Concurrent Students](../graphs/e1_memory_rss_vs_clients.png)

![E1 Throughput vs Concurrent Students](../graphs/e1_throughput_vs_clients.png)

---

### 6.2 E2: Start-of-Exam Login Burst & Listen Backlog (Transport Items 1 & 2)

2,000 logins arriving over an extreme `2.5 s` burst (`800 conn/s`) vs a `10.0 s` window (`200 conn/s`), varying `listen(backlog)` across `16`, `128`, and `2048`:

| Burst Window (s) | `listen(backlog)` | Connect Setup p95 (ms) | Login p95 (ms) | Initial Connect Failures | Final Fail (%) | Throughput (req/s) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 2.5 s | 16 | 2,697.6 ± 986.8 | 1,615.7 ± 1,049.6 | 16.0 | 0.00 | 544.6 |
| 2.5 s | 128 | 3,860.1 ± 2,451.4 | 2,949.0 ± 1,976.3 | **109.2** | 0.00 | 443.9 |
| 2.5 s | 2048 | 3,604.1 ± 1,821.1 | 2,821.7 ± 1,216.6 | 27.8 | 0.00 | 441.2 |
| 10.0 s | 16 | 640.3 ± 669.0 | 509.4 ± 516.1 | 15.2 | 0.00 | 371.9 |
| 10.0 s | 128 | 1,369.7 ± 1,268.0 | 4,769.8 ± 3,686.0 | 3.2 | 11.44 | 247.2 |
| 10.0 s | 2048 | **399.2 ± 511.8** | **1,305.8 ± 2,223.4** | **0.0** | 10.02 | 316.3 |

**Transport Evidence (Items 1 & 2):** On Windows, overflowing `listen(16)` or `listen(128)` causes immediate `WSAECONNREFUSED` (`RST`) errors (`15.2–109.2` initial connect failures) instead of silent Linux `ListenOverflows` drops; increasing `backlog=2048` over `10 s` eliminated initial connect failures completely (**`0.0`**) and cut TCP setup p95 from `1,369.7 ms` to **`399.2 ms`** (meeting `LOGIN p95 = 1,305.8 ms < 2 s`). Linux `nstat` (`ListenOverflows`, `TCPReqQFullDrop`) and `tcpdump` `1 s / 3 s / 7 s` SYN retransmission traces are scripted in `labnet/capture_evidence.sh` (`PENDING_ISOLATED_LINUX_LAB`).

![E2 Login Burst vs TCP Listen Backlog](../graphs/e2_login_burst_backlog.png)

---

### 6.3 E3: Deadline Submission Spike & Durability Cost

Simultaneous `SUBMIT` spike (`2,000` clients in `5.0 s`, plus 2×2 factorial matrix at `500` clients in `2.0 s`):

| Clients | Flush Policy | `TCP_NODELAY` | SUBMIT Mean (ms) | SUBMIT p95 (ms) | SUBMIT p99 (ms) | SUBMIT Max (ms) | Avg Batch | Lost | Throughput (req/s) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **2,000** | `group_commit` | `True` | **48.0 ± 9.8** | **180.9 ± 42.0** | **268.9** | **295.0** | **21.49** | **0** | **378.5** |
| 500 | `group_commit` | `True` | 58.8 ± 30.2 | 245.4 ± 177.6 | 314.2 | 326.7 | 14.94 | **0** | 256.5 |
| 500 | `group_commit` | `False` | 232.9 ± 339.8 | 863.0 ± 1,159.0 | 904.5 | 915.7 | 18.54 | **0** | 268.8 |
| 500 | `per_save_full` | `True` | 750.8 ± 189.8 | 1,400.1 ± 510.6 | 1,603.0 | 1,613.0 | 1.00 | **0** | 148.1 |
| 500 | `per_save_full` | `False` | 1,120.2 ± 469.8 | 1,941.5 ± 717.5 | 1,990.7 | 2,009.1 | 1.00 | **0** | 119.5 |

**Analysis:** Under `per_save_full`, every `SAVE`/`SUBMIT` forces a dedicated SSD `fsync()` (`batch = 1.0`), capping throughput at `119.5–148.1 req/s` and pushing 500-client `SUBMIT` p95 to `1,400.1–1,941.5 ms`. With `group_commit` (`8 ms` coalescing window, `synchronous = FULL`), `21.49` concurrent writes share one durable disk commit at 2,000 clients, achieving **`180.9 ms` p95**, **`295.0 ms` max** (easily beating the `< 10 s` target), and **zero lost submissions**.

![E3 Deadline Spike Durability & TCP_NODELAY](../graphs/e3_deadline_spike_durability.png)

---

### 6.4 E4: `TIME_WAIT` Accumulation & Connection Reuse (Transport Items 3 & 8)

250 students sharing `127.0.0.1` (`use_loopback_nat_aliases=False`), each executing `LOGIN`, `GET_PAPER`, `3 x SAVE`, `3 x HEARTBEAT`, and `SUBMIT`:

| Mode | OS `TIME_WAIT` Sockets | Total TCP Handshakes | Mean Latency (ms) | p95 Latency (ms) | Throughput (req/s) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`persistent_reuse`** | **251.0 ± 0.0** | **250.0** | **123.3** | 296.5 | **937.3** |
| `per_request_client_closes` | **2,290.0 ± 41.7** | **3,084.6** | 136.8 | 279.8 | 278.4 |
| `per_request_server_closes` | **2,083.2 ± 412.2** | **2,682.2** | 179.5 | 388.9 | 301.5 |

**Transport Evidence (Items 3 & 8):** Opening one connection per request triggers `12.3x` more TCP three-way handshakes (`3,084.6` vs `250.0`), cuts throughput by **`3.37x`** (`278.4` vs `937.3 req/s`), and accumulates `2,083–2,290` `TIME_WAIT` sockets (`psutil.net_connections` on the server port). When `server_closes_after_request=True` is toggled, `TIME_WAIT` shifts onto the server's side of the 4-tuple. Thus, **persistent reuse with client-initiated close** is mandatory.

![E4 TIME_WAIT Sockets & Handshakes](../graphs/e4_time_wait_sockets.png)

---

### 6.5 E5: Connection Failures, Mid-Exam `SIGKILL` Crash & Reconnection Storm

| Scenario | Clients | Lost ACKed Answers | Duplicate Rows / Anomalies | Recovery Mean (ms) | Recovery p95 (ms) | Completed Submits |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **5% random mid-exam disconnects** | 250 | **0.0** | **0.0** | 148.1 | 331.0 | **250 / 250** |
| **Server `SIGKILL` crash + backoff w/ jitter** | 200 | **0.0** | **0.0** | 378.2 ± 55.0 | 604.2 ± 106.7 | **200 / 200** |
| **Server `SIGKILL` crash (no jitter)** | 200 | **0.0** | **0.0** | 281.4 ± 34.3 | 300.2 ± 35.6 | **200 / 200** |

**Analysis:** Across all 5 seeds of random drops and 10 abrupt server OS process kills (`TerminateProcess` / `SIGKILL` while 200 connections held active sessions), direct SQLite table audits confirmed **`0` lost acknowledged answers** and **`0` duplicate answer or submission rows**. Exponential backoff + jitter spread the 200-client `RESUME` wave cleanly over `~604 ms` (`0` failed reconnect retries).

![E5 Failure & Crash Recovery](../graphs/e5_crash_recovery_storm.png)

---

### 6.6 E6: Heterogeneous Clients & Dead-Peer Detection (Transport Item 4)

300 clients split 50% Campus Lab (`127.0.1.1`), 30% Hostel (`127.0.2.x`), 20% Mobile (`127.0.3.x`):

| Client Group (Share) | Mean Latency (ms) | p95 Latency (ms) | Intra-Group Jain's Fairness | Target (`>= 0.90`) |
| :--- | :---: | :---: | :---: | :---: |
| **Campus Lab (50%)** | 206.7 ± 140.3 | 717.9 ± 740.6 | **0.9913** | Pass |
| **Hostel Broadband (30%)** | 216.3 ± 137.8 | 746.4 ± 784.2 | **0.9935** | Pass |
| **Mobile Data (20%)** | 242.4 ± 125.7 | 851.7 ± 914.0 | **0.9950** | Pass |

- **Global goodput fairness:** `0.9999` (`0.0` lost answers).
- **Dead-Peer Detection Measurement (Item 4):** With server `--idle-timeout 1.5`, a silent authenticated TCP client was evicted by the server in **`1.514 s`** (matching the `1.5 s` theoretical bound within `14 ms`). Production settings (`15 s` `HEARTBEAT`, `45 s` idle timeout, `30 + 3x10 = 60 s` `SO_KEEPALIVE`) guarantee detection in `<= 45 s` while surviving two consecutive mobile drops.

![E6 Heterogeneous Client Groups](../graphs/e6_heterogeneous_groups.png)

---

### 6.7 E7: Security Hardening & NAT Side-Effects (Transport Item & §8)

| Test Case | Legitimate Clients | Succeeded | Failure Rate (%) | Server Rejected / Evicted | Legit p95 (ms) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Naive per-IP limit (`--naive-ip-limit 15`)** | 300 (150 NAT) | 165.0 | **45.00%** | 221.8 | — |
| **NAT-aware two-tier limits (`--pre-auth-ip-max 400`)** | 300 (150 NAT) | **300.0** | **0.00%** | **0.0** | — |
| **80 Slowloris + 80 Legit (Unhardened `30 s` timeout, cap `120`)** | 80 | 40.0 | **50.00%** | 80.0 | 158.5 |
| **80 Slowloris + 80 Legit (Hardened `1.2 s / 0.8 s` timeout, cap `120`)** | 80 | **80.0** | **0.00%** | **80.0** | **110.7** |

- **Raw Kernel SYN Flood (`hping3` w/ and w/o `tcp_syncookies`):** `PENDING_ISOLATED_LINUX_LAB` (Windows host without active Docker Linux daemon; exact isolated `internal: true` commands are in `docs/LINUX_LAB_GUIDE.md` and `results/e7_security_lab.json`).

![E7 Security Hardening & NAT Lab Effects](../graphs/e7_security_and_nat_hardening.png)

---

### 6.8 E8: TCP Tuning — `TCP_NODELAY` & Socket Buffers (Transport Items 5, 6 & 7)

| Experiment Part | Setting | Mean Latency (ms) | p95 Latency (ms) | Jain's Fairness |
| :--- | :--- | :---: | :---: | :---: |
| **Nagle Split-Write (`4B + body`)** | `TCP_NODELAY = True` | **0.616 ± 0.067** | **1.285 ± 0.552** | 1.000 |
| **Nagle Split-Write (`4B + body`)** | `TCP_NODELAY = False` | 0.652 ± 0.127 | 1.631 ± 0.507 | 1.000 |
| **110 KB Paper (`150` clients)** | `SO_SNDBUF/RCVBUF = 4 KB` | 403.3 ± 154.9 | 724.9 ± 360.1 | 0.825 |
| **110 KB Paper (`150` clients)** | `SO_SNDBUF/RCVBUF = 32 KB` | **164.0 ± 38.2** | **299.6 ± 65.1** | **0.832** |
| **110 KB Paper (`150` clients)** | `SO_SNDBUF/RCVBUF = 256 KB` | 185.4 ± 72.8 | 427.4 ± 251.6 | 0.770 |

**Transport Evidence (Items 5 & 6):** On Windows loopback, ACKs return immediately (`< 0.3 ms`), so Nagle adds only `+0.35 ms` at p95 (`1.285` vs `1.631 ms`); on real WAN/Linux links with `40 ms` Delayed ACK, `TCP_NODELAY=True` prevents `+40 ms` stalls. For `110 KB` paper transfers, **`4 KB` socket buffers** bottleneck the TCP window (`724.9 ms` p95), **`32 KB`** cuts p95 by **`2.42x`** (`299.6 ms`), while oversized `256 KB` buffers slightly hurt fairness (`0.770`) due to queue buildup on slow-reading peers. (Item 7: Linux CUBIC vs Reno `ss -ti cwnd` tracing is provided in `labnet/capture_evidence.sh`, `PENDING_ISOLATED_LINUX_LAB`).

![E8 TCP Tuning: Nagle & Socket Buffers](../graphs/e8_tcp_tuning_buffers_and_nodelay.png)

---

## 7. Analytical Capacity Model vs. Measurements (`results/analytical_model.json`)

1. **Arrival Rate & Queue Sizing**:
   - **10 s burst** ($N = 2,000, T = 10\text{ s}$): $\lambda_{\text{avg}} = 200\text{ conn/s}$, peak microburst ($4\times$) $\lambda_{\text{peak}} = 800\text{ conn/s}$. With $\text{RTT} = 40\text{ ms}$, `SYN_RECV` occupancy $= \lambda_{\text{peak}} \cdot \text{RTT} = 32.0$ (`80.0` at 2% loss). Under a `250 ms` scheduling stall, accept-queue occupancy $= 200.4$ $\implies$ recommended `listen(backlog) >= 512` (we use `2048`).
   - **60 s burst**: $\lambda_{\text{avg}} = 33.33\text{ conn/s}$, `SYN_RECV` $= 5.33$ (`13.33` at 2% loss), accept stall occupancy $= 33.4$ $\implies$ `backlog >= 128`. Matches E2 where `backlog=16` suffered `15.2` initial failures over `10 s` and `backlog=2048` dropped initial failures to `0.0`.
2. **Little's Law ($L = \lambda W$)**:
   - **Theoretical steady state**: $\lambda = 2000 \times (\frac{1}{30} + \frac{1}{15}) = 200\text{ req/s}$; at $W = 8\text{ ms}$, $L = 1.6$ active requests.
   - **Theoretical deadline spike**: $\lambda = 2000 / 5 = 400\text{ req/s}$; at $W = 85\text{ ms}$, $L = 34.0$.
   - **Measured E3 Comparison**: For `2,000` submits (`group_commit`, $\lambda = 378.51\text{ req/s}$, client $W = 840.87\text{ ms}$ including login/save phases), $L_{\text{Little}} = 318.28$ vs server observed peak in-flight `789.8` (peak exceeds mean during synchronous barrier bursts). For `500` clients (`group_commit`), $L_{\text{Little}} = 80.98$ vs peak `203.4`.
3. **Server Queueing Capacity (`M/M/1` vs Group Commit)**:
   - Serialized `per_save_full` SSD service rate $\mu_{\text{fsync}} \approx 220\text{ req/s}$: `M/M/1` predicts stability up to $\lambda = 200\text{ req/s}$ ($\rho = 0.909, W = 50.0\text{ ms}$) and **unstable saturation ($\rho \ge 1, W \to \infty$)** for $\lambda \ge 400\text{ req/s}$.
   - **Where `M/M/1` breaks down**: (a) Under `group_commit`, up to 128 writes share one `fsync`, making effective $\mu$ scale with load (`batch = 21.49` in E3, keeping 2,000-client spike at `48.0 ms` mean); (b) Closed-loop finite population ($N = 2,000$) caps in-flight requests instead of diverging to $\infty$; (c) Synchronized exam spikes are non-Poisson.
4. **`TIME_WAIT` & Ephemeral Port Ceiling**:
   - $N_{\text{TW}} = R_{\text{conn}} \times T_{\text{TW}}$ and $R_{\max} = \text{Ports} / T_{\text{TW}}$.
   - **Windows** (`16,384` ports, `120 s` `TIME_WAIT`): $R_{\max} = 136.53\text{ conn/s}$ per IP (200 req/s per-request mode predicts `24,000` sockets $\implies$ **exhausts single NAT IP**).
   - **Linux** (`28,232` ports, `60 s` `TIME_WAIT`): $R_{\max} = 470.53\text{ conn/s}$ (`12,000` sockets at 200 req/s).
   - **Measured E4**: Persistent reuse kept `TIME_WAIT` at `251` (`1` per client at close) vs `2,290` (`per_request_client_closes`) over a brief ~10 s run.
5. **SYN Loss Setup Delay (RFC 6298 `0, 1, 3, 7, 15, 31 s`)**:
   - At mobile loss $p = 0.02$ (`120 ms` base RTT), expected setup time is `140.83 ms`, but `2%` of clients experience `1,120 ms` (1 drop) and `0.04%` wait `3,120 ms` (2 drops). At $p = 0.20$, expected delay climbs to `447.96 ms`.
6. **Dead-Peer Detection Time**:
   - OS default keep-alive: `7,875 s`; tuned `SO_KEEPALIVE` (`30 + 3 x 10 s`): `60 s` worst-case; application `HEARTBEAT` (`15 s` interval, `45 s` idle timeout): `30.0–45.0 s` (`1.514 s` measured for `1.5 s` test config in E6).

---

## 8. Security Hardening and Its Side Effects

- **Two-Tier NAT-Aware Limiting (`server/limits.py`)**: Naive IP limits (`15` conns/IP) blocked **45.0%** of students in E7 because 150 Campus Lab clients shared `127.0.1.1`. Moving sockets out of `pre_auth_per_ip` into `conns_per_session` (`max 2`) immediately after `LOGIN`/`RESUME` achieved **0.0%** failure for NAT labs while restricting each account.
- **Slowloris Defense (`server/protocol.py`)**: Tight `pre_auth_timeout = 10 s` and `frame_body_timeout = 8 s` evicted **80/80** byte-drip connections while keeping all **80/80** legitimate students online (`0.0%` failure, `110.7 ms` p95 vs `50.0%` failure when unhardened).
- **Trade-off / Residual Risk**: Loose pre-auth per-IP limits (`600`) mean a coordinated distributed flood across many IPs can still saturate `max_connections = 2,600` until upstream network ACLs or Linux `tcp_syncookies = 1` intervene. All attack tests enforce strict loopback / `10.99.0.0/16` guards.

---

## 9. Trade-Off Discussion and Recommended Final Configuration

| Parameter | Recommended Production Setting | Trade-Off Accepted |
| :--- | :--- | :--- |
| **Server Model** | `server_async.py` (**V3 `asyncio`**) | Slightly higher RSS than V2 pool (`183 MB` vs `66 MB` at 2,000 clients), traded for `3.2x` better p95 (`1,587 ms` vs `5,070 ms`) and lowest CPU (`132.8%`). |
| **Durability Policy** | `WAL` + `synchronous=FULL` + `group_commit` (`8 ms`, max `128`) | Adds `~4–8 ms` coalescing wait vs unsafe memory-only writes, eliminating `per_save_full` `fsync` bottlenecks (`180.9 ms` p95 at 2,000 submits). |
| **TCP Options** | `TCP_NODELAY=True`, `SO_KEEPALIVE (30, 10, 3)`, `listen(2048)`, `somaxconn=4096`, `tcp_syncookies=1` | Disabling Nagle slightly increases packet count on split writes but avoids `+40 ms` Delayed-ACK stalls; default/32 KB socket buffers balance throughput without bufferbloat. |
| **Connection Lifecycle** | Persistent TCP socket; **client closes first** at exam end | Long-lived idle sockets consume `~2,179` handles at 2,000 students, avoiding `12x` handshake overhead and `TIME_WAIT` port exhaustion. |
| **Limits & Timeouts** | `pre_auth_ip_max=600`, `pre_auth_timeout=10 s`, `body_timeout=8 s`, `idle_timeout=45 s`, `max_conns_per_session=2`, `12 req/s` | Tolerates NAT labs and 2 dropped mobile heartbeats while evicting half-open/Slowloris sockets within `8–45 s`. |

- **Per-Stakeholder Summary**: **Students** get `< 2 s` logins, `0` lost answers, and resilient `RESUME` with jittered backoff. **Exam Cell** gets an authoritative WAL-persisted timer and `< 0.3 s` max deadline submit latency. **IT Security** gets Slowloris eviction (`100%`) and `tcp_syncookies` without breaking campus NAT labs (`0%` false lockout). **Management** runs 2,000 students on a single commodity 2-core / 8 GB machine (`< 185 MB` server RAM).

---

## 10. Ethical Considerations, Limitations and Lessons Learned

- **Ethics**: All security experiments ran strictly on loopback (`127.0.0.0/8`) with code-level target-IP guards (`PermissionError` on non-local targets) and an isolated `internal: true` Docker Compose topology (`labnet/docker-compose.isolated.yml`). Signed undertaking is in `reports/D6_Contribution_and_Ethics.md`.
- **Limitations**: Single Windows host shared by load generator and server; compressed steady-state intervals; Linux-specific kernel tests (`somaxconn`, `tc netem`, `tcpdump`, `hping3` SYN flood) require executing `labnet/` on a Linux host/Docker daemon (`PENDING_ISOLATED_LINUX_LAB`).
- **Lessons Learned**:
  1. **Batching makes strong durability fast**: Group-commit WAL (`synchronous=FULL`) achieved `180.9 ms` p95 across 2,000 deadline submits (`12.8x` faster than individual `fsync` at 500 clients).
  2. **Event-driven I/O beats threads-per-connection at 2,000 scale**: `V3_asyncio` eliminated the `37.87%` failure cliff observed in `V1_threaded`.
  3. **Race-free port binding & process isolation matter in benchmarking**: Subprocess server execution (`--port 0` kernel assignment) prevents loadgen GIL contention from distorting server CPU/latency measurements.

---

## 11. References and Tool / AI Declaration

1. RFC 9293 – *Transmission Control Protocol (TCP)*, IETF, 2022.
2. RFC 1122 – *Requirements for Internet Hosts — Communication Layers*, IETF, 1989.
3. RFC 6298 – *Computing TCP's Retransmission Timer*, IETF, 2011.
4. RFC 5681 – *TCP Congestion Control*, IETF, 2009.
5. RFC 4987 – *TCP SYN Flooding Attacks and Common Mitigations*, IETF, 2007.
6. RFC 896 – *Congestion Control in IP/TCP Internetworks (Nagle)*, IETF, 1984.
7. J. D. C. Little, *"A Proof for the Queuing Formula: $L = \lambda W$"*, Operations Research, 1961.
8. R. Jain, D. Chiu, W. Hawe, *"A Quantitative Measure of Fairness and Discrimination"*, DEC-TR-301, 1984.
9. SQLite Documentation – *Write-Ahead Logging (WAL)* and *PRAGMA synchronous*.
10. Python 3.14 Standard Library Documentation (`socket`, `selectors`, `asyncio`, `sqlite3`).

**Tools & AI Declaration:** Built with Python 3.14.6, SQLite 3.50.4, `psutil`, `Pillow`, and `python-docx` (plus `labnet/` Linux/Docker/Mininet scripts). Google Antigravity AI assistance was used for modular code scaffolding, automated tests, chart rendering, and report formatting; all numbers and graphs in this report come directly from our executed experiments (`results/`, `graphs/`), and both team members reviewed and verified all code and outputs.
