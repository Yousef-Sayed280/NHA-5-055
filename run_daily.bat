@echo off
rem One manual run without Airflow: next batches, then staging + warehouse + checks.
rem Needs Docker Desktop running.
cd /d "%~dp0"
if not exist logs mkdir logs
echo ===== RUN %date% %time% ===== >> logs\daily.log
docker compose run --rm etl python main.py >> logs\daily.log 2>&1
if errorlevel 1 exit /b 1
docker compose run --rm etl python pipeline.py >> logs\daily.log 2>&1
exit /b %errorlevel%
