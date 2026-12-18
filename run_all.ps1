# Windows PowerShell Reproducible Master Execution Script
$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

Write-Host "=== [1/4] Seeding SQLite WAL Database ==="
python database/seed_db.py

Write-Host "=== [2/4] Running Automated Unit & End-to-End Integration Tests ==="
python -m unittest discover -s tests -v

Write-Host "=== [3/4] Running Complete Multi-Seed Experiment Suite (E1-E8) + Analytical Model + Graphs ==="
python experiments/run_all_experiments.py @args

Write-Host "=== [4/4] Running End-to-End CLI Client Disconnection & RESUME Demonstration ==="
python -c "from server.config import ServerConfig; from server.server_async import AsyncExamServer; from client.exam_client import run_demo_walkthrough; srv = AsyncExamServer(ServerConfig(host='127.0.0.1', port=0)); port = srv.start_background(); run_demo_walkthrough('127.0.0.1', port, 'STU0001'); srv.stop()"

Write-Host "=== ALL TASKS COMPLETED SUCCESSFULLY! Results in results/ and graphs/ ==="
