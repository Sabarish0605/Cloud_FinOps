@echo off
setlocal EnableExtensions

cd /d "%~dp0"

echo ============================================================
echo   Cloud FinOps Pipeline - One-Click Startup
echo ============================================================
echo.

where docker >nul 2>&1
if errorlevel 1 (
    if exist "%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin\docker.exe" (
        set "PATH=%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin;%PATH%"
    ) else if exist "%ProgramFiles%\Docker\Docker\resources\bin\docker.exe" (
        set "PATH=%ProgramFiles%\Docker\Docker\resources\bin;%PATH%"
    ) else (
        echo [ERROR] Docker CLI was not found on PATH.
        echo Please install Docker Desktop and try again.
        pause
        exit /b 1
    )
)

echo [1/4] Checking Docker Engine...
docker info >nul 2>&1
if not errorlevel 1 goto docker_ready

set "DOCKER_DESKTOP_EXE="
if exist "%LOCALAPPDATA%\Programs\DockerDesktop\Docker Desktop.exe" (
    set "DOCKER_DESKTOP_EXE=%LOCALAPPDATA%\Programs\DockerDesktop\Docker Desktop.exe"
) else if exist "%ProgramFiles%\Docker\Docker\Docker Desktop.exe" (
    set "DOCKER_DESKTOP_EXE=%ProgramFiles%\Docker\Docker\Docker Desktop.exe"
) else if exist "%ProgramW6432%\Docker\Docker\Docker Desktop.exe" (
    set "DOCKER_DESKTOP_EXE=%ProgramW6432%\Docker\Docker\Docker Desktop.exe"
)

if not defined DOCKER_DESKTOP_EXE (
    echo [ERROR] Docker is not running and Docker Desktop.exe could not be found.
    pause
    exit /b 1
)

echo Starting Docker Desktop: "%DOCKER_DESKTOP_EXE%"
start "" "%DOCKER_DESKTOP_EXE%"
echo Waiting for Docker Engine to become ready...

set /a DOCKER_TRIES=0
:wait_docker
timeout /t 2 /nobreak >nul
docker info >nul 2>&1
if not errorlevel 1 goto docker_ready
set /a DOCKER_TRIES+=1
if %DOCKER_TRIES% GEQ 60 (
    echo [ERROR] Docker Engine did not start within 120 seconds.
    echo Check Docker Desktop and re-run start.bat.
    pause
    exit /b 1
)
goto wait_docker

:docker_ready
echo Docker Engine is ready.
echo.

echo [2/4] Starting Cloud FinOps containers (MySQL, Kafka, Producer, Consumer, Airflow, Dashboard)...
docker compose up -d
if errorlevel 1 (
    echo [ERROR] Failed to start Docker Compose services.
    pause
    exit /b 1
)
echo.

echo [3/4] Waiting for FinOps Dashboard (http://localhost:5000) to be ready...
set /a DASH_TRIES=0
:wait_dashboard
curl.exe -fsS "http://localhost:5000/api/overview" >nul 2>&1
if not errorlevel 1 goto dashboard_ready
set /a DASH_TRIES+=1
if %DASH_TRIES% GEQ 60 (
    echo [WARNING] Dashboard did not respond within 120 seconds.
    echo You can check logs with: docker compose logs dashboard
    goto finish
)
timeout /t 2 /nobreak >nul
goto wait_dashboard

:dashboard_ready
echo Dashboard is online!
echo.
echo [4/4] Opening FinOps Dashboard in your browser...
start "" "http://localhost:5000"

:finish
echo.
echo ============================================================
echo   All services started:
echo   - FinOps Dashboard : http://localhost:5000
echo   - Airflow UI       : http://localhost:8080
echo.
echo   To stop all services later, run: docker compose down
echo ============================================================
echo.
docker compose ps
echo.
pause
