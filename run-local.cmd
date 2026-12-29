@echo off
setlocal
cd /d "%~dp0"
if not exist ".env" (
    copy ".env.example" ".env" >nul
    echo Fill in the Azure URL, API key and deployment name in .env. Then run this script again.
    pause
    exit /b 1
)
docker compose up -d --build --wait
if errorlevel 1 (
    pause
    exit /b 1
)
for /f "tokens=*" %%i in ('docker compose port app 8000') do start "" "http://%%i"
