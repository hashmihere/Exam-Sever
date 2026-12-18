#!/usr/bin/env bash
# Reproducible Master Execution Script (Assignment 3 Section 3.1 & D2)
# Runs database setup, unit/integration test suite, all E1-E8 5-seed experiments,
# analytical capacity calculations, and PNG graph generation.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PYTHON_BIN="${PYTHON_BIN:-python3}"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  PYTHON_BIN="python"
fi

# Raise soft open-file-descriptor limit on Linux/macOS for 2,000 concurrent sockets
if command -v ulimit >/dev/null 2>&1; then
  ulimit -n 65535 2>/dev/null || true
fi

echo "=== [1/4] Seeding SQLite WAL Database ==="
"$PYTHON_BIN" database/seed_db.py

echo "=== [2/4] Running Automated Unit & End-to-End Integration Tests ==="
"$PYTHON_BIN" -m unittest discover -s tests -v

echo "=== [3/4] Running Complete Multi-Seed Experiment Suite (E1-E8) + Analytical Model + Graphs ==="
"$PYTHON_BIN" experiments/run_all_experiments.py "$@"

echo "=== [4/4] Running End-to-End CLI Client Disconnection & RESUME Demonstration ==="
"$PYTHON_BIN" -c "
from server.config import ServerConfig
from server.server_async import AsyncExamServer
from client.exam_client import run_demo_walkthrough
srv = AsyncExamServer(ServerConfig(host='127.0.0.1', port=0))
port = srv.start_background()
try:
    run_demo_walkthrough('127.0.0.1', port, 'STU0001')
finally:
    srv.stop()
"

echo "=== ALL TASKS COMPLETED SUCCESSFULLY! Results in results/ and graphs/ ==="
