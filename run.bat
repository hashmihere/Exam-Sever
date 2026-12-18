@echo off
setlocal EnableDelayedExpansion
cd /d "%~dp0"

REM Find Python executable
where python >nul 2>&1
if %ERRORLEVEL% EQU 0 (
    set "PY=python"
) else (
    where py >nul 2>&1
    if %ERRORLEVEL% EQU 0 (
        set "PY=py -3"
    ) else (
        echo [ERROR] Python 3.10+ was not found in PATH. Please install Python 3.10+.
        pause
        exit /b 1
    )
)

REM Ensure SQLite WAL database exists before starting
if not exist "data\exam.db" (
    echo [Setup] Initializing SQLite WAL database ^(2,500 students ^& 25 exam questions^)...
    %PY% database\seed_db.py
    if %ERRORLEVEL% NEQ 0 exit /b %ERRORLEVEL%
)

REM Support non-interactive CLI subcommands:
REM   run.bat demo | server | server-v1 | server-v2 | test | loadgen [N] | experiments | all
if not "%~1"=="" goto :CLI_MODE

:MENU
echo.
echo ============================================================================
echo   Scalable Online-Exam TCP Server ^(Assignment 3^) - Quick Launcher
echo ============================================================================
echo   [1] Live End-to-End Demo ^(Start Server + Disconnect/RESUME Walkthrough^)
echo   [2] Start Exam Server ^(V3 Asyncio on :9000 + Live Web Dashboard :9080^)
echo   [3] Start V1 Thread-per-Connection Server ^(:9000^)
echo   [4] Start V2 Bounded Thread-Pool Server ^(:9000^)
echo   [5] Run Automated Unit ^& Crash-Recovery Integration Tests
echo   [6] Run TCP Load Generator ^(500 Concurrent Students against local server^)
echo   [7] Run Full 5-Seed Experiment Suite ^(E1-E8^) + Analytical Model + Graphs
echo   [8] Reset / Re-seed SQLite WAL Database
echo   [0] Exit
echo ============================================================================
set /p "CHOICE=Select an option [1-8, 0 to exit] (Default=1): "
if "%CHOICE%"=="" set "CHOICE=1"

if "%CHOICE%"=="1" goto :DO_DEMO
if "%CHOICE%"=="2" goto :DO_SERVER_DASH
if "%CHOICE%"=="3" goto :DO_SERVER_V1
if "%CHOICE%"=="4" goto :DO_SERVER_V2
if "%CHOICE%"=="5" goto :DO_TESTS
if "%CHOICE%"=="6" goto :DO_LOADGEN_STANDALONE
if "%CHOICE%"=="7" goto :DO_EXPERIMENTS
if "%CHOICE%"=="8" goto :DO_SEED
if "%CHOICE%"=="0" exit /b 0
echo Invalid selection "%CHOICE%".
goto :MENU

:CLI_MODE
set "CMD=%~1"
if /I "%CMD%"=="demo" goto :DO_DEMO_CLI
if /I "%CMD%"=="server" goto :DO_SERVER_CLI
if /I "%CMD%"=="dashboard" goto :DO_SERVER_DASH_CLI
if /I "%CMD%"=="server-v1" goto :DO_SERVER_V1_CLI
if /I "%CMD%"=="server-v2" goto :DO_SERVER_V2_CLI
if /I "%CMD%"=="test" goto :DO_TESTS_CLI
if /I "%CMD%"=="tests" goto :DO_TESTS_CLI
if /I "%CMD%"=="loadgen" goto :DO_LOADGEN_CLI
if /I "%CMD%"=="experiments" goto :DO_EXPERIMENTS_CLI
if /I "%CMD%"=="all" goto :DO_ALL_CLI
if /I "%CMD%"=="seed" goto :DO_SEED_CLI

echo Usage: run.bat [demo ^| server ^| dashboard ^| server-v1 ^| server-v2 ^| test ^| loadgen [N] ^| experiments ^| all ^| seed]
exit /b 1

:DO_DEMO
echo.
echo [Demo] Starting temporary V3 Asyncio TCP Server and running 10-step Student Walkthrough...
%PY% -c "from server.config import ServerConfig; from server.server_async import AsyncExamServer; from client.exam_client import run_demo_walkthrough; srv = AsyncExamServer(ServerConfig(host='127.0.0.1', port=0)); port = srv.start_background(); run_demo_walkthrough('127.0.0.1', port, 'STU0001'); srv.stop()"
echo.
pause
goto :MENU

:DO_SERVER_DASH
echo.
echo [Server] Starting V3 Event-Driven Asyncio TCP Server on 127.0.0.1:9000
echo [Dashboard] Opening live telemetry dashboard at http://127.0.0.1:9080 ...
echo Press Ctrl+C to stop the server.
start "" "http://127.0.0.1:9080"
%PY% server\server_async.py --host 127.0.0.1 --port 9000 --backlog 2048 --flush-policy group_commit --dashboard-port 9080
pause
goto :MENU

:DO_SERVER_V1
echo.
echo [Server] Starting V1 Thread-per-Connection TCP Server on 127.0.0.1:9000 (Ctrl+C to stop)...
%PY% server\server_threaded.py --host 127.0.0.1 --port 9000 --backlog 2048 --flush-policy group_commit
pause
goto :MENU

:DO_SERVER_V2
echo.
echo [Server] Starting V2 Bounded Thread-Pool TCP Server on 127.0.0.1:9000 (Ctrl+C to stop)...
%PY% server\server_pool.py --host 127.0.0.1 --port 9000 --pool-size 128 --backlog 2048 --flush-policy group_commit
pause
goto :MENU

:DO_TESTS
echo.
echo [Tests] Running Automated Unit ^& End-to-End Integration Test Suite...
%PY% -m unittest discover -s tests -v
echo.
pause
goto :MENU

:DO_LOADGEN_STANDALONE
echo.
echo [LoadGen] Launching temporary V3 Asyncio Server and simulating 500 concurrent students...
%PY% -c "from server.config import ServerConfig; from server.server_async import AsyncExamServer; from loadgen.simulator import LoadGenConfig, run_load_simulation; import json; srv = AsyncExamServer(ServerConfig(host='127.0.0.1', port=0)); port = srv.start_background(); res = run_load_simulation(LoadGenConfig(host='127.0.0.1', port=port, num_clients=500, arrival_window_sec=2.0, num_saves_per_client=2, save_interval_sec=0.2, submit_window_sec=1.5)); srv.stop(); print(json.dumps({k: res[k] for k in ('num_clients','logins_succeeded','submits_succeeded','throughput_rps','overall_latency_ms','lost_acked_answers','jains_fairness_response_rate')}, indent=2))"
echo.
pause
goto :MENU

:DO_EXPERIMENTS
echo.
echo [Experiments] Running Complete 5-Seed Experiment Suite ^(E1-E8^) + Analytical Model + Graphs...
%PY% experiments\run_all_experiments.py
echo.
pause
goto :MENU

:DO_SEED
echo.
%PY% database\seed_db.py
echo.
pause
goto :MENU

REM --- Non-interactive CLI handlers ---
:DO_DEMO_CLI
%PY% -c "from server.config import ServerConfig; from server.server_async import AsyncExamServer; from client.exam_client import run_demo_walkthrough; srv = AsyncExamServer(ServerConfig(host='127.0.0.1', port=0)); port = srv.start_background(); run_demo_walkthrough('127.0.0.1', port, 'STU0001'); srv.stop()"
exit /b %ERRORLEVEL%

:DO_SERVER_CLI
%PY% server\server_async.py --host 127.0.0.1 --port 9000 --backlog 2048 --flush-policy group_commit
exit /b %ERRORLEVEL%

:DO_SERVER_DASH_CLI
%PY% server\server_async.py --host 127.0.0.1 --port 9000 --backlog 2048 --flush-policy group_commit --dashboard-port 9080
exit /b %ERRORLEVEL%

:DO_SERVER_V1_CLI
%PY% server\server_threaded.py --host 127.0.0.1 --port 9000 --backlog 2048 --flush-policy group_commit
exit /b %ERRORLEVEL%

:DO_SERVER_V2_CLI
%PY% server\server_pool.py --host 127.0.0.1 --port 9000 --pool-size 128 --backlog 2048 --flush-policy group_commit
exit /b %ERRORLEVEL%

:DO_TESTS_CLI
%PY% -m unittest discover -s tests -v
exit /b %ERRORLEVEL%

:DO_LOADGEN_CLI
set "NCLI=%~2"
if "%NCLI%"=="" set "NCLI=200"
%PY% -c "from server.config import ServerConfig; from server.server_async import AsyncExamServer; from loadgen.simulator import LoadGenConfig, run_load_simulation; import json; srv = AsyncExamServer(ServerConfig(host='127.0.0.1', port=0)); port = srv.start_background(); res = run_load_simulation(LoadGenConfig(host='127.0.0.1', port=port, num_clients=%NCLI%, arrival_window_sec=1.5, num_saves_per_client=2, save_interval_sec=0.2, submit_window_sec=1.0)); srv.stop(); print(json.dumps({k: res[k] for k in ('num_clients','logins_succeeded','submits_succeeded','throughput_rps','overall_latency_ms','lost_acked_answers','jains_fairness_response_rate')}, indent=2))"
exit /b %ERRORLEVEL%

:DO_EXPERIMENTS_CLI
%PY% experiments\run_all_experiments.py
exit /b %ERRORLEVEL%

:DO_SEED_CLI
%PY% database\seed_db.py
exit /b %ERRORLEVEL%

:DO_ALL_CLI
%PY% database\seed_db.py || exit /b 1
%PY% -m unittest discover -s tests -v || exit /b 1
%PY% experiments\run_all_experiments.py || exit /b 1
%PY% -c "from server.config import ServerConfig; from server.server_async import AsyncExamServer; from client.exam_client import run_demo_walkthrough; srv = AsyncExamServer(ServerConfig(host='127.0.0.1', port=0)); port = srv.start_background(); run_demo_walkthrough('127.0.0.1', port, 'STU0001'); srv.stop()" || exit /b 1
exit /b 0
