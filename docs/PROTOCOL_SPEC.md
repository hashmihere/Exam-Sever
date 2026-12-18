# Online-Exam Application Wire Protocol Specification (F1–F5)

## 1. Transport & Framing Layer (F2)

TCP is a **byte-stream** protocol (`SOCK_STREAM`): a single `send()` may arrive split across multiple `recv()` calls (segmentation), or multiple `send()` calls may arrive coalesced in a single `recv()` buffer (Nagle/buffering). Therefore, every message in both directions uses **4-byte big-endian length-prefixed UTF-8 JSON framing**:

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                Payload Length N (uint32, !I)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
|               UTF-8 JSON Object Payload (N bytes)             |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

- **Bounds Guard**: `1 <= N <= 262,144` (256 KiB). Any header outside this bound immediately raises `ProtocolError` and closes the socket *before* allocating payload memory.
- **Two-Phase Read Timeout (Slowloris Protection, F7)**:
  1. Waiting for the **first byte** of a frame uses `pre_auth_timeout_sec` (default `10.0 s`) prior to `LOGIN`/`RESUME`, or `idle_timeout_sec` (default `45.0 s`, `3 × 15 s` heartbeat) once authenticated.
  2. Once byte 1 arrives, the remaining 3 header bytes + `N` body bytes must complete within `frame_body_timeout_sec` (default `8.0 s`), preventing byte-drip Slowloris attacks.

---

## 2. Authoritative Clock & Sequence Discipline (F1, F4)

- Every client request carries an integer `"seq"` (`>= 1`).
- Every server response echoes `"seq"`, `"server_time"` (Unix epoch seconds), and `"remaining_time"` (authoritative seconds left before `exam_deadline`).
- **Idempotent Retries**: When a client experiences a timeout or TCP disconnect before receiving an `ACK`, it reconnects (`RESUME`) and retries the pending `SAVE` or `SUBMIT` using the **exact same `seq`**.
  - `processed_saves(session_id, client_seq)` detects duplicate `SAVE` retries and returns `"duplicate": true` without inserting duplicate rows.
  - `student_answers(session_id, question_id)` updates only when `incoming_seq >= stored_seq`, preventing delayed out-of-order packets from overwriting newer answers.
  - `submissions(session_id)` (`UNIQUE`) returns the original `"submission_id"` and `"receipt_hash"` with `"duplicate": true` on repeated `SUBMIT` calls.

---

## 3. Message Schemas

### 3.1 `LOGIN`
- **Request**:
  ```json
  {"type": "LOGIN", "seq": 1, "student_id": "STU0001", "password": "pass_STU0001"}
  ```
- **Response (`ACK`)**:
  ```json
  {
    "status": "ACK",
    "ack_for": "LOGIN",
    "seq": 1,
    "server_time": 1797268901.112,
    "remaining_time": 3599.888,
    "session_id": "7d5f0a21-...",
    "session_token": "v2vmVeGEiUX8...",
    "student_name": "Student 0001",
    "client_group": "campus_lab",
    "exam_status": "ACTIVE",
    "saved_answer_count": 0,
    "resumed_existing": false
  }
  ```

### 3.2 `GET_PAPER`
- **Request**:
  ```json
  {"type": "GET_PAPER", "seq": 2, "token": "v2vmVeGEiUX8..."}
  ```
- **Response (`ACK`)**: Returns `"question_count"` and `"questions": [{question_id, question_num, title, prompt, options, marks}, ...]`.

### 3.3 `SAVE`
- **Request**:
  ```json
  {"type": "SAVE", "seq": 3, "token": "v2vmVeGEiUX8...", "question_id": "Q01", "answer": "A"}
  ```
- **Response (`ACK` — sent ONLY after SQLite WAL `COMMIT` completes on disk, F5)**:
  ```json
  {
    "status": "ACK",
    "ack_for": "SAVE",
    "seq": 3,
    "server_time": 1797268931.204,
    "remaining_time": 3569.796,
    "duplicate": false,
    "question_id": "Q01",
    "saved_at": 1797268931.201,
    "answer_hash": "b804e850f831330a"
  }
  ```

### 3.4 `HEARTBEAT`
- **Request**:
  ```json
  {"type": "HEARTBEAT", "seq": 4, "token": "v2vmVeGEiUX8..."}
  ```
- **Response (`ACK`)**:
  ```json
  {"status": "ACK", "ack_for": "HEARTBEAT", "seq": 4, "server_time": 1797268946.21, "remaining_time": 3554.79, "alive": true}
  ```

### 3.5 `RESUME`
- **Request** (sent on a newly established TCP connection after disconnect or server restart):
  ```json
  {"type": "RESUME", "seq": 5, "token": "v2vmVeGEiUX8..."}
  ```
- **Response (`ACK`)**:
  ```json
  {
    "status": "ACK",
    "ack_for": "RESUME",
    "seq": 5,
    "server_time": 1797268950.105,
    "remaining_time": 3550.895,
    "student_id": "STU0001",
    "session_id": "7d5f0a21-...",
    "exam_status": "ACTIVE",
    "last_server_seq": 5,
    "reconnect_count": 1,
    "saved_count": 1,
    "saved_answers": {
      "Q01": {"answer": "A", "seq": 3, "saved_at": 1797268931.201}
    },
    "submission": null
  }
  ```

### 3.6 `SUBMIT`
- **Request**:
  ```json
  {"type": "SUBMIT", "seq": 6, "token": "v2vmVeGEiUX8..."}
  ```
- **Response (`ACK` — sent ONLY after durable SQLite WAL `COMMIT`)**:
  ```json
  {
    "status": "ACK",
    "ack_for": "SUBMIT",
    "seq": 6,
    "server_time": 1797272495.5,
    "remaining_time": 4.5,
    "duplicate": false,
    "submission_id": "9a1c3f...",
    "answer_count": 25,
    "receipt_hash": "54232ab9c5d20ed6fdd65ff9",
    "submitted_at": 1797272495.498
  }
  ```

### 3.7 `ERROR` Frame
```json
{
  "status": "ERROR",
  "ack_for": "SAVE",
  "code": "OVERLOADED",
  "message": "Server busy or session rate limit reached",
  "seq": 7,
  "server_time": 1797272496.1,
  "remaining_time": 3.9,
  "retry_after_ms": 250
}
```
