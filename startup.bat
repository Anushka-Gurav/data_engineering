@echo off
title RideGuard AI — Startup
color 0A

echo.
echo  ============================================
echo   🛡️  RideGuard AI — One Command Startup
echo  ============================================
echo.

:: ── Step 1: Start Docker containers ──────────────────────────────────────
echo [1/6] Starting Docker containers...
docker compose up -d
if %errorlevel% neq 0 (
    echo ERROR: Docker failed. Make sure Docker Desktop is running!
    pause
    exit /b 1
)
echo       Done!

:: ── Step 2: Wait for Postgres to be ready ────────────────────────────────
echo [2/6] Waiting for Postgres to be ready...
timeout /t 15 /nobreak >nul
echo       Done!

:: ── Step 3: Install Python dependencies ──────────────────────────────────
echo [3/6] Installing Python dependencies...
pip install psycopg2-binary pandas numpy faker scikit-learn kafka-python --quiet
echo       Done!

:: ── Step 4: Generate dataset if not exists ───────────────────────────────
echo [4/6] Checking dataset...
if not exist "data\ride_events_seed.csv" (
    echo       Generating 50,000 ride events...
    python scripts\generate_dataset.py
) else (
    echo       Dataset already exists, skipping.
)

:: ── Step 5: Load seed data into Postgres ─────────────────────────────────
echo [5/6] Loading seed data into database...
python scripts\load_csv_to_postgres.py
echo       Done!

:: ── Step 6: Create Kafka topic ────────────────────────────────────────────
echo [6/6] Creating Kafka topic...
timeout /t 10 /nobreak >nul
docker exec rideguard_kafka kafka-topics --create --if-not-exists --topic ride_requests --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 >nul 2>&1
echo       Done!

:: ── Launch live feeder in new window ─────────────────────────────────────
echo.
echo  Starting live feeder...
start "RideGuard Live Feeder" cmd /k "title RideGuard Live Feeder && color 0A && python live_feeder.py"

:: ── Launch Kafka producer in new window ──────────────────────────────────
echo  Starting Kafka producer...
timeout /t 5 /nobreak >nul
start "RideGuard Kafka Producer" cmd /k "title RideGuard Kafka Producer && color 0B && python spark\producer.py"

:: ── Open browser tabs ────────────────────────────────────────────────────
echo  Opening dashboard and Kafka UI...
timeout /t 3 /nobreak >nul
start "" "http://localhost:8501"
start "" "http://localhost:8080"

:: ── Open simulator ────────────────────────────────────────────────────────
echo  Opening simulator...
start "" "simulator.html"

:: ── Done ─────────────────────────────────────────────────────────────────
echo.
echo  ============================================
echo   ✅ RideGuard AI is FULLY RUNNING!
echo  ============================================
echo.
echo   Dashboard  →  http://localhost:8501
echo   Kafka UI   →  http://localhost:8080
echo   Simulator  →  simulator.html (opened)
echo.
echo   Live Feeder   → running in separate window
echo   Kafka Producer → running in separate window
echo.
echo   To STOP everything run: stop.bat
echo.
pause