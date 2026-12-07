@echo off
cd /d "%~dp0"
title Nageru Cast
where node > nul 2>&1
if errorlevel 1 (
  echo [Nageru] Node.js not found. Install the LTS version from https://nodejs.org/ and run this again.
  pause
  exit /b 1
)
if not exist node_modules (
  echo [Nageru] First-time setup. Please wait about 1 minute...
  call npm install --omit=dev --no-audit --no-fund
)
node index.js
pause
