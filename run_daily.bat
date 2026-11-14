@echo off
rem Daily job: load ALL rows not yet loaded ("yesterday's data", any size), then update the warehouse.
cd /d "%~dp0"
if not exist logs mkdir logs
echo ===== DAILY RUN %date% %time% ===== >> logs\daily.log
".venv\Scripts\python.exe" main.py >> logs\daily.log 2>&1
if errorlevel 1 exit /b 1
".venv\Scripts\python.exe" pipeline.py >> logs\daily.log 2>&1