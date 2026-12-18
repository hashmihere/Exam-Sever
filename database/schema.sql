-- Online Exam Server SQLite Schema (WAL Mode)
-- Enforces Primary Keys, Foreign Keys, and Idempotency Uniqueness Constraints

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS students (
    student_id      TEXT PRIMARY KEY,
    full_name       TEXT NOT NULL,
    password_hash   TEXT NOT NULL,
    client_group    TEXT NOT NULL DEFAULT 'campus_lab'
        CHECK (client_group IN ('campus_lab', 'hostel_broadband', 'mobile_data'))
);

CREATE TABLE IF NOT EXISTS questions (
    question_id     TEXT PRIMARY KEY,
    question_num    INTEGER NOT NULL UNIQUE,
    title           TEXT NOT NULL,
    prompt          TEXT NOT NULL,
    options_json    TEXT NOT NULL,
    marks           INTEGER NOT NULL DEFAULT 5
);

CREATE TABLE IF NOT EXISTS exam_sessions (
    session_id      TEXT PRIMARY KEY,
    student_id      TEXT NOT NULL UNIQUE,
    session_token   TEXT NOT NULL UNIQUE,
    client_ip       TEXT NOT NULL,
    created_at      REAL NOT NULL,
    last_seen_at    REAL NOT NULL,
    reconnect_count INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'SUBMITTED', 'EXPIRED')),
    last_client_seq INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (student_id) REFERENCES students(student_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_sessions_token ON exam_sessions(session_token);
CREATE INDEX IF NOT EXISTS idx_sessions_student ON exam_sessions(student_id);

-- Stores the latest durable answer for each (session_id, question_id).
-- Idempotency guarantee: repeated SAVE with same or older client_seq for a question
-- will not create duplicate answer rows or overwrite newer answers.
CREATE TABLE IF NOT EXISTS student_answers (
    session_id      TEXT NOT NULL,
    question_id     TEXT NOT NULL,
    answer_text     TEXT NOT NULL,
    client_seq      INTEGER NOT NULL,
    saved_at        REAL NOT NULL,
    update_count    INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (session_id, question_id),
    FOREIGN KEY (session_id) REFERENCES exam_sessions(session_id) ON DELETE CASCADE,
    FOREIGN KEY (question_id) REFERENCES questions(question_id) ON DELETE CASCADE
);

-- Tracks processed (session_id, client_seq) pairs for strict SAVE idempotency
-- even if a client retries an earlier sequence number after a lost ACK.
CREATE TABLE IF NOT EXISTS processed_saves (
    session_id      TEXT NOT NULL,
    client_seq      INTEGER NOT NULL,
    question_id     TEXT NOT NULL,
    answer_hash     TEXT NOT NULL,
    processed_at    REAL NOT NULL,
    PRIMARY KEY (session_id, client_seq),
    FOREIGN KEY (session_id) REFERENCES exam_sessions(session_id) ON DELETE CASCADE
);

-- Stores final exam submissions. UNIQUE(session_id) guarantees repeated SUBMIT
-- retries never create duplicate submission records.
CREATE TABLE IF NOT EXISTS submissions (
    submission_id   TEXT PRIMARY KEY,
    session_id      TEXT NOT NULL UNIQUE,
    student_id      TEXT NOT NULL UNIQUE,
    client_seq      INTEGER NOT NULL,
    answer_count    INTEGER NOT NULL,
    receipt_hash    TEXT NOT NULL,
    submitted_at    REAL NOT NULL,
    FOREIGN KEY (session_id) REFERENCES exam_sessions(session_id) ON DELETE CASCADE,
    FOREIGN KEY (student_id) REFERENCES students(student_id) ON DELETE CASCADE
);
