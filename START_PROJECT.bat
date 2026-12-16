@echo off
setlocal EnableExtensions
 title Secure E-commerce CDC Lakehouse - START

REM Starts Docker services, live Spark CDC, dbt docs, Airflow UI and local dashboard.
REM Keep this BAT file and dashboard.py in the project root beside docker-compose.yml.

set "PROJECT_DIR=%~dp0"
set "COMPOSE_FILE=%PROJECT_DIR%docker-compose.yml"
set "ENV_FILE=%PROJECT_DIR%.env"
set "PROJECT_NAME=secure-ecommerce-cdc-lakehouse"
set "LOG_DIR=%PROJECT_DIR%storage\logs"
set "DBT_DIR=%PROJECT_DIR%dbt"
set "DBT_EXE=%USERPROFILE%\.venvs\secure-ecommerce-dbt\Scripts\dbt.exe"
set "DBT_PROFILE_DIR=%USERPROFILE%\.dbt"
set "DBT_PID_FILE=%LOG_DIR%\dbt_docs.pid"
set "DBT_LOG=%LOG_DIR%\dbt_docs.log"
set "DBT_ERR=%LOG_DIR%\dbt_docs_error.log"
set "DASHBOARD_PID_FILE=%LOG_DIR%\project_dashboard.pid"
set "DASHBOARD_LOG=%LOG_DIR%\project_dashboard.log"
set "DASHBOARD_ERR=%LOG_DIR%\project_dashboard_error.log"

if not exist "%COMPOSE_FILE%" (
    echo [ERROR] docker-compose.yml not found. Put this BAT in the project root.
    goto :failed
)
if not exist "%ENV_FILE%" (
    echo [ERROR] .env not found. Configure .env before starting.
    goto :failed
)
if not exist "%PROJECT_DIR%dashboard.py" (
    echo [ERROR] dashboard.py not found. Put dashboard.py in the project root.
    goto :failed
)
where docker >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Docker CLI not found. Start Docker Desktop first.
    goto :failed
)
docker info >nul 2>&1
if errorlevel 1 goto :start_docker_desktop
goto :docker_ready

:start_docker_desktop
echo [INFO] Docker engine is not ready. Trying to open Docker Desktop...
if exist "%ProgramFiles%\Docker\Docker\Docker Desktop.exe" (
    start "" "%ProgramFiles%\Docker\Docker\Docker Desktop.exe"
) else if exist "%LOCALAPPDATA%\Programs\Docker\Docker\Docker Desktop.exe" (
    start "" "%LOCALAPPDATA%\Programs\Docker\Docker\Docker Desktop.exe"
) else (
    echo [ERROR] Docker Desktop executable was not found. Open Docker Desktop manually.
    goto :failed
)
for /L %%I in (1,1,60) do (
    docker info >nul 2>&1
    if not errorlevel 1 goto :docker_ready
    timeout /t 2 /nobreak >nul
)
echo [ERROR] Docker engine did not become ready within 2 minutes.
goto :failed

:docker_ready
if not exist "%LOG_DIR%" mkdir "%LOG_DIR%" >nul 2>&1
pushd "%PROJECT_DIR%"
set "AWS_PROFILE=real-ecommerce"
set "AWS_REGION=ap-southeast-2"

echo.
echo [1/8] Validating Docker Compose configuration...
docker compose -p "%PROJECT_NAME%" --profile lakehouse --profile orchestration --env-file "%ENV_FILE%" -f "%COMPOSE_FILE%" config --quiet
if errorlevel 1 goto :failed_pop

echo.
echo [2/8] Starting MySQL, Kafka, Debezium, Spark and Airflow...
docker compose -p "%PROJECT_NAME%" --profile lakehouse --profile orchestration --env-file "%ENV_FILE%" -f "%COMPOSE_FILE%" up -d
if errorlevel 1 goto :failed_pop

echo.
echo [3/8] Waiting for Airflow health at http://localhost:8082 ...
powershell -NoProfile -ExecutionPolicy Bypass -Command "$ok=$false; for($i=0; $i -lt 45; $i++){ try { $r=Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:8082/health' -TimeoutSec 3; if($r.StatusCode -eq 200){$ok=$true; break} } catch {}; Start-Sleep -Seconds 2 }; if($ok){exit 0}else{exit 1}"
if errorlevel 1 (
    echo [WARNING] Airflow health endpoint did not respond yet. Check docker logs ecommerce-airflow.
) else (
    echo [OK] Airflow is healthy.
)

echo.
echo [4/8] Starting live CDC Spark application if needed...
docker top ecommerce-spark 2>nul | findstr /C:"python3 -u /opt/project/src/streaming/live_kafka_to_s3.py" >nul
if errorlevel 1 (
    docker exec -d ecommerce-spark sh -lc "mkdir -p /opt/project/storage/logs; nohup python3 -u /opt/project/src/streaming/live_kafka_to_s3.py > /opt/project/storage/logs/live_kafka_to_s3_final.log 2>&1 < /dev/null &"
    if errorlevel 1 echo [WARNING] Could not launch the live Spark application.
) else (
    echo [OK] Live CDC Spark process is already running; no duplicate will be started.
)
set "STREAM_READY="
for /L %%I in (1,1,35) do (
    docker exec ecommerce-spark grep -Fq "Both live CDC queries are running." /opt/project/storage/logs/live_kafka_to_s3_final.log >nul 2>&1
    if not errorlevel 1 set "STREAM_READY=1"
    if defined STREAM_READY goto :stream_wait_done
    timeout /t 2 /nobreak >nul
)
:stream_wait_done
if defined STREAM_READY (
    echo [OK] Spark Bronze and Silver streaming queries reported started.
) else (
    echo [WARNING] Spark stream startup is not confirmed. Check storage\logs\live_kafka_to_s3_final.log
)

echo.
echo [5/8] Generating dbt documentation...
if not exist "%DBT_EXE%" (
    echo [WARNING] dbt executable not found: %DBT_EXE%
    goto :skip_dbt_docs
)
if not exist "%DBT_PROFILE_DIR%\profiles.yml" (
    echo [WARNING] dbt profiles.yml not found: %DBT_PROFILE_DIR%\profiles.yml
    goto :skip_dbt_docs
)
pushd "%DBT_DIR%"
"%DBT_EXE%" docs generate --project-dir "%DBT_DIR%" --profiles-dir "%DBT_PROFILE_DIR%"
set "DBT_GENERATE_RC=%ERRORLEVEL%"
popd
if not "%DBT_GENERATE_RC%"=="0" (
    echo [WARNING] dbt docs generate failed.
    if not exist "%DBT_DIR%\target\index.html" goto :skip_dbt_docs
) else (
    echo [OK] dbt documentation generated.
)

echo.
echo [6/8] Starting dbt docs server on http://localhost:8081 ...
powershell -NoProfile -ExecutionPolicy Bypass -Command "try { $r=Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:8081/' -TimeoutSec 2; if($r.StatusCode -eq 200){exit 0} } catch {}; exit 1"
if errorlevel 1 (
    powershell -NoProfile -ExecutionPolicy Bypass -Command "$p=Start-Process -FilePath $env:DBT_EXE -ArgumentList @('docs','serve','--project-dir',$env:DBT_DIR,'--profiles-dir',$env:DBT_PROFILE_DIR,'--host','127.0.0.1','--port','8081') -WorkingDirectory $env:DBT_DIR -WindowStyle Hidden -PassThru -RedirectStandardOutput $env:DBT_LOG -RedirectStandardError $env:DBT_ERR; Set-Content -Path $env:DBT_PID_FILE -Value $p.Id -Encoding ASCII"
    if errorlevel 1 (
        echo [WARNING] Could not launch dbt docs server.
        goto :skip_dbt_docs
    )
) else (
    echo [OK] dbt docs server is already running.
)
set "DBT_DOCS_READY="
for /L %%I in (1,1,20) do (
    powershell -NoProfile -ExecutionPolicy Bypass -Command "try { $r=Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:8081/' -TimeoutSec 2; if($r.StatusCode -eq 200){exit 0} } catch {}; exit 1" >nul 2>&1
    if not errorlevel 1 set "DBT_DOCS_READY=1"
    if defined DBT_DOCS_READY goto :dbt_docs_ready
    timeout /t 1 /nobreak >nul
)
goto :skip_dbt_docs

:dbt_docs_ready
echo [OK] dbt docs is ready.
goto :open_all

:skip_dbt_docs
echo [WARNING] dbt docs unavailable or skipped. Check storage\logs\dbt_docs_error.log.
goto :open_airflow_only

:open_all
echo.
echo [7/8] Opening Airflow and dbt documentation...
start "" "http://localhost:8082"
start "" "http://localhost:8081"
goto :launch_dashboard

:open_airflow_only
echo.
echo [7/8] Opening Airflow. dbt docs did not start.
start "" "http://localhost:8082"

goto :launch_dashboard

:launch_dashboard
echo.
echo [8/8] Starting local project dashboard on http://localhost:8501 ...
powershell -NoProfile -ExecutionPolicy Bypass -Command "$url='http://127.0.0.1:8501/health'; $ready=$false; try{$r=Invoke-WebRequest -UseBasicParsing $url -TimeoutSec 2; if($r.StatusCode -eq 200){$ready=$true}}catch{}; if(-not $ready){$python=(Get-Command python -ErrorAction Stop).Source; $p=Start-Process -FilePath $python -ArgumentList @('dashboard.py') -WorkingDirectory $env:PROJECT_DIR -WindowStyle Hidden -PassThru -RedirectStandardOutput $env:DASHBOARD_LOG -RedirectStandardError $env:DASHBOARD_ERR; Set-Content -LiteralPath $env:DASHBOARD_PID_FILE -Value $p.Id -Encoding ASCII; for($i=0;$i -lt 20;$i++){Start-Sleep -Seconds 1; try{$r=Invoke-WebRequest -UseBasicParsing $url -TimeoutSec 2; if($r.StatusCode -eq 200){$ready=$true;break}}catch{}}}; if($ready){exit 0}else{Write-Host 'Dashboard did not start. Check storage\logs\project_dashboard_error.log'; exit 1}"
if errorlevel 1 (
    echo [WARNING] Project dashboard could not be started. Check storage\logs\project_dashboard_error.log.
) else (
    echo [OK] Project dashboard is ready.
    start "" "http://localhost:8501"
)
goto :summary

:summary
echo.
echo ============================================================
echo PROJECT STARTUP FINISHED
echo Dashboard : http://localhost:8501
echo Airflow   : http://localhost:8082
echo dbt docs  : http://localhost:8081 (if available)
echo Debezium  : http://localhost:8083
echo Spark log : storage\logs\live_kafka_to_s3_final.log
echo Dashboard log : storage\logs\project_dashboard_error.log
echo.
echo Use STOP_PROJECT.bat to stop services without deleting data.
echo ============================================================
popd
echo.
pause
exit /b 0

:failed_pop
popd
:failed
echo.
echo [FAILED] Startup did not complete. Review the error above.
echo No Docker volumes, local datasets, or S3 checkpoints were deleted.
echo.
pause
exit /b 1
