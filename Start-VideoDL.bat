@echo off
cd /d "%~dp0"
py -m venv .venv
if errorlevel 1 goto end
.venv\Scripts\python.exe -m pip install -r requirements.txt
if errorlevel 1 goto end
.venv\Scripts\python.exe -m uvicorn app:app --host 0.0.0.0 --port 8000
:end
pause
