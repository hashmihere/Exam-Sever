# Deliverable D5: 10-Minute Live Demonstration & Viva Preparation Guide

---

## Part 1: Minute-by-Minute 10-Minute Live Demo Script

### Minute 0:00 – 1:30 | Architecture & Wire Protocol Overview
1. Show the modular directory layout (`server/`, `client/`, `loadgen/`, `database/`, `experiments/`, `labnet/`, `tests/`).
2. Briefly highlight two critical code snippets:
   - `server/protocol.py`: 4-byte `!I` big-endian length prefix + two-stage idle/body read timeouts (`read_frame_async`) that handle arbitrary partial TCP reads while defeating Slowloris byte-drip attacks.
   - `server/store.py`: Dedicated WAL Group-Commit Worker (`_execute_batch_commit`) showing that `req.sync_event.set()` / `future.set_result()` runs **strictly after** `conn.execute("COMMIT;")` (Requirement F5).

### Minute 1:30 – 3:30 | Live Server Startup + Optional Telemetry Dashboard
Open **Terminal 1** inside `online-exam-server/` and start the V3 `asyncio` server with the live dashboard:
```bash
python database/seed_db.py
python server/server_async.py --host 127.0.0.1 --port 9000 --backlog 2048 --flush-policy group_commit --dashboard-port 9080
```
- Optional: Open `http://127.0.0.1:9080` in a browser to display live active TCP connections, throughput, group-commit batch average, CPU/RSS memory, and per-message p50/p95/p99 latencies.

### Minute 3:30 – 6:00 | Live Client Walkthrough, Duplicate Retry & Disconnect Recovery
Open **Terminal 2** and run the automated 10-step student client walkthrough:
```bash
python client/exam_client.py --host 127.0.0.1 --port 9000 --student STU0001
```
Point out each line printed in real time:
1. TCP handshake completes; `LOGIN` issues a cryptographic `session_token` and authoritative `remaining_time`.
2. `GET_PAPER` downloads all 25 multi-KB exam questions over the persistent TCP stream.
3. `SAVE` persists `Q01` (`seq=3`) and `Q02` (`seq=4`) to SQLite WAL.
4. **Idempotency check**: Retrying `Q02` with `seq=4` returns `duplicate=True` without duplicating database rows.
5. **Abrupt TCP disconnect & `RESUME`**: The client closes its TCP socket, opens a new TCP socket, sends `RESUME`, and receives `{"Q01": ..., "Q02": ...}` intact from the server, saves `Q03`, and executes an idempotent `SUBMIT` returning a cryptographic `receipt_hash`.

### Minute 6:00 – 8:00 | Mid-Exam Server `SIGKILL` Crash & Restart Recovery Demo
Run Experiment E5's live server-crash recovery harness for 200 concurrent students:
```bash
python experiments/e5_failure_recovery.py --clients 200 --seeds 101
```
Explain what just occurred live:
- 200 students logged in and received ACKs for 400 saved answers (`Q01`, `Q02`).
- The harness executed an abrupt OS `kill()` (`TerminateProcess` / `SIGKILL`) on the server process mid-exam, restarted a fresh server process 200 ms later on the same SQLite WAL database, and all 200 clients reconnected with exponential backoff + jitter (`RESUME`), saved `Q03`, and submitted.
- Point to the output and `results/e5_failure_recovery_summary.csv`: **`lost_acked_answers = 0.0`**, **`duplicate_anomalies = 0.0`**, **`completed_submits = 200.0`**.

### Minute 8:00 – 10:00 | High-Concurrency Load Burst & Generated Evidence Review
Run a live 500-to-2,000 student burst against the running server in **Terminal 2** while watching the live telemetry dashboard:
```bash
python loadgen/simulator.py --host 127.0.0.1 --port 9000 --clients 500 --arrival-sec 2.0 --saves 2 --save-interval 0.2 --submit-window 1.5
```
Conclude by opening `graphs/e1_p95_latency_vs_clients.png`, `graphs/e3_deadline_spike_durability.png`, and `graphs/e7_security_and_nat_hardening.png` to summarize the final stakeholder configuration.

---

## Part 2: High-Probability Viva Questions & Concise Technical Answers

1. **Why can't you just call `sock.recv(4096)` and `json.loads()` on a TCP socket?**
   - TCP is a byte stream (`SOCK_STREAM`) with no message boundaries. Under small MTU, Nagle coalescing, or large 30–110 KB `GET_PAPER` responses, `recv(4096)` can return half a JSON message or two concatenated messages. Our 4-byte `!I` big-endian length prefix + `recv_exact` / `reader.readexactly` loop guarantees exact frame reassembly.
2. **Why did V1 (`server_threaded.py`) degrade sharply at 2,000 clients while V3 (`server_async.py`) stayed under 2 s p95?**
   - Spawning 2,000 OS threads simultaneously incurs massive kernel thread creation overhead, >5,600 OS handles, cache thrashing across 2,000 thread stacks, and Python GIL scheduling contention, starving the accept loop. V3 uses a single event-loop thread (`IOCP` / `epoll`) with lightweight coroutines, eliminating thread context-switching.
3. **Why wouldn't a naive `ThreadPoolExecutor(max_workers=128)` work for persistent TCP connections in V2?**
   - If each worker blocked inside a `while True: read_frame()` loop for the 60-minute exam, the first 128 students would monopolize all 128 pool threads and student #129 would never be served! Our V2 (`server_pool.py`) uses sharded `selectors` to monitor idle sockets and only submits *ready single-frame tasks* to the 128-thread pool.
4. **How does Group Commit preserve Requirement F5 ("Never acknowledge an answer before durable storage")?**
   - No client receives an `ACK` when its write enters the memory queue. The background writer collects concurrent writes arriving within an 8 ms window, executes `BEGIN IMMEDIATE ... COMMIT` (`PRAGMA synchronous=FULL`), and **only after `COMMIT` returns from disk** does it signal each waiting thread's `Event` or coroutine's `Future` to send the TCP `ACK`.
5. **Why doesn't `net.ipv4.tcp_fin_timeout` shorten `TIME_WAIT` on Linux?**
   - `tcp_fin_timeout` only controls how long an orphan socket stays in `FIN_WAIT_2` waiting for the peer's `FIN`. Once the final `ACK` is sent and the socket enters `TIME_WAIT`, Linux hardcodes `TCP_TIMEWAIT_LEN` to `60 seconds` in kernel source (`include/net/tcp.h`) to absorb stray duplicate segments (`2 * MSL`). That is why controlling *who closes first* (having clients close, or using persistent connections) is essential.
6. **How does your rate limiter avoid locking out a 500-seat university computer lab behind one NAT IP?**
   - Pre-login sockets use a loose per-IP admission pool (`600` concurrent pre-auth sockets, protected by a tight `10 s` pre-auth timeout). Immediately upon valid `LOGIN` or `RESUME`, `upgrade_to_authenticated()` decrements the pre-auth IP counter and moves the socket to a strict per-`session_token` quota (`max 2 sockets`, `12 req/s`), allowing thousands of authenticated lab students to share one public IP safely.
