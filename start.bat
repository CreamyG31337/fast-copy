@echo off
setlocal
cd /d "%~dp0"
where python >nul 2>nul
if errorlevel 1 (
    echo Python 3 was not found on PATH. Install it or run: winget install Python.Python.3.12
    pause
    exit /b 1
)
rem server.py opens http://127.0.0.1:8787 in the browser once it is listening.
python server.py
pause
