@echo off
setlocal EnableExtensions
title Secure E-commerce CDC Lakehouse - STOP

REM Stops dbt docs and local dashboard, gracefully interrupts live Spark,
REM then stops Docker Compose services without deleting any data.

set "PROJECT_DIR=%~dp0"
set "COMPOSE_FILE=%PROJECT_DIR%docker-compose.yml"
set "ENV_FILE=%PROJECT_DIR%.env"
set "PROJECT_NAME=secure-ecommerce-cdc-lakehouse"
set "LOG_DIR=%PROJECT_DIR%storage\logs"
set "DBT_PID_FILE=%LOG_DIR%\dbt_docs.pid"
set "DASHBOARD_PID_FILE=%LOG_DIR%\project_dashboard.pid"

if not exist "%COMPOSE_FILE%" (
    echo [ERROR] docker-compose.yml not found. Put this BAT in the project root.
    goto :failed
)
if not exist "%ENV_FILE%" (
    echo [ERROR] .env not found.
    goto :failed
)
where docker >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Docker CLI not found.
    goto :failed
)
docker info >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Docker Desktop is not running.
    goto :failed
)

pushd "%PROJECT_DIR%"

echo.
echo [1/3] Stopping dbt docs server (if started by START_PROJECT.bat)...
if exist "%DBT_PID_FILE%" (
    set "DBT_PID_FILE=%DBT_PID_FILE%"
    powershell -NoProfile -ExecutionPolicy Bypass -Command "$f=$env:DBT_PID_FILE; $id=0; if(Test-Path $f){ try{$id=[int](Get-Content $f -ErrorAction Stop)}catch{} }; if($id -gt 0){$p=Get-CimInstance Win32_Process -Filter ('ProcessId = '+$id) -ErrorAction SilentlyContinue; if($p -and $p.CommandLine -match 'docs\s+serve'){Stop-Process -Id $id -Force -ErrorAction SilentlyContinue; Write-Host 'Stopped dbt docs server.'} else {Write-Host 'Saved dbt docs PID is no longer active.'}}; Remove-Item $f -Force -ErrorAction SilentlyContinue"
) else (
    echo [INFO] No dbt docs PID file found; no owned docs process to stop.
)

echo.
echo [2/4] Stopping the local project dashboard...
if exist "%DASHBOARD_PID_FILE%" (
    powershell -NoProfile -ExecutionPolicy Bypass -Command "$f=$env:DASHBOARD_PID_FILE; $expected=Join-Path $env:PROJECT_DIR 'dashboard.py'; $id=0; if(Test-Path $f){try{$id=[int](Get-Content $f -ErrorAction Stop)}catch{}}; if($id -gt 0){$p=Get-CimInstance Win32_Process -Filter ('ProcessId = '+$id) -ErrorAction SilentlyContinue; if($p -and $p.CommandLine -like ('*'+$expected+'*')){Stop-Process -Id $id -Force -ErrorAction SilentlyContinue; Write-Host 'Stopped project dashboard.'}else{Write-Host 'Saved dashboard PID is no longer active.'}}; Remove-Item $f -Force -ErrorAction SilentlyContinue"
) else (
    echo [INFO] No dashboard PID file found; dashboard may not have been started by START_PROJECT.bat.
)

echo.
echo [3/4] Sending graceful interrupt to live CDC Spark driver...
docker inspect ecommerce-spark >nul 2>&1
if not errorlevel 1 (
    docker exec ecommerce-spark python3 -c "import os,signal; target=b'/opt/project/src/streaming/live_kafka_to_s3.py'; me=os.getpid(); hits=[int(p) for p in os.listdir('/proc') if p.isdigit() and int(p)!=me and (lambda a: len(a)>2 and a[1]==b'-u' and a[2]==target)(open('/proc/'+p+'/cmdline','rb').read().split(bytes([0])))]; [os.kill(p,signal.SIGINT) for p in hits]; print('SIGINT sent to Spark driver PIDs:',hits)"
    if errorlevel 1 echo [INFO] Spark driver was not found or has already stopped.
    echo Waiting for Spark to flush streaming checkpoints...
    timeout /t 15 /nobreak >nul
) else (
    echo [INFO] Spark container is not running.
)

echo.
echo [4/4] Stopping Docker Compose services. Volumes will be preserved...
docker compose -p "%PROJECT_NAME%" --profile lakehouse --profile orchestration --env-file "%ENV_FILE%" -f "%COMPOSE_FILE%" stop
if errorlevel 1 goto :failed_pop

echo.
echo [SUCCESS] Project services stopped.
echo Airflow, MySQL, Kafka, Debezium and Spark containers are stopped.
echo dbt docs and local dashboard stopped if launched by START_PROJECT.bat.
echo.
echo Preserved: MySQL Docker volume, local data/storage, S3 data and S3 checkpoints.
echo To start again, run START_PROJECT.bat.
popd
echo.
pause
exit /b 0

:failed_pop
popd
:failed
echo.
echo [FAILED] Stop operation did not complete. Review the error above.
echo No Docker volumes or datasets were intentionally deleted.
echo.
pause
exit /b 1
