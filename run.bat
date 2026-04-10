@echo off
setlocal

cd /d "%~dp0"

echo Ensuring Windows Firewall rule for port 5001...
netsh advfirewall firewall show rule name="RaghuverScanner5001" >nul 2>&1
if errorlevel 1 (
    netsh advfirewall firewall add rule name="RaghuverScanner5001" dir=in action=allow protocol=TCP localport=5001 >nul 2>&1
)

if not exist ".env\" (
    echo [.env] not found. Creating virtual environment in .env ...
    python -m venv ".env"
    if errorlevel 1 (
        echo Failed to create virtual environment.
        exit /b 1
    )
) else (
    echo [.env] virtual environment found.
)

echo Upgrading pip...
".env\Scripts\python.exe" -m pip install --upgrade pip
if errorlevel 1 (
    echo Failed to upgrade pip.
    exit /b 1
)

echo Installing requirements...
".env\Scripts\python.exe" -m pip install -r "requirements.txt"
if errorlevel 1 (
    echo Failed to install requirements.
    exit /b 1
)

echo Opening browser at http://localhost:5001 ...
start "" cmd /c "timeout /t 3 >nul && start http://localhost:5001"

echo Starting project on http://0.0.0.0:5001
".env\Scripts\python.exe" "app.py"

endlocal
