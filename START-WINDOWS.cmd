@echo off
setlocal
cd /d "%~dp0"
py -3 -c "import sys; assert sys.version_info >= (3, 9)" >nul 2>&1
if not errorlevel 1 (
    py -3 -B serve.py --open
    if errorlevel 1 pause
    exit /b
)
python -c "import sys; assert sys.version_info >= (3, 9)" >nul 2>&1
if not errorlevel 1 (
    python -B serve.py --open
    if errorlevel 1 pause
    exit /b
)
echo Python 3.9 or newer is required.
pause
