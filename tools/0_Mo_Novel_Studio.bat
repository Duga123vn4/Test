@echo off
title Novel Studio Desktop
chcp 65001 >nul
set "PYTHONIOENCODING=utf-8"
set "PYTHONUTF8=1"
set "ROOT=%~dp0.."
set "PYTHONPATH=%ROOT%;%PYTHONPATH%"

if exist "%ROOT%\.venv\Scripts\pythonw.exe" (
    start "" "%ROOT%\.venv\Scripts\pythonw.exe" -X utf8 "%~dp0src\apps\studio_server.py"
    exit /b 0
)

if exist "%ROOT%\.venv\Scripts\python.exe" (
    "%ROOT%\.venv\Scripts\python.exe" -X utf8 "%~dp0src\apps\studio_server.py"
    exit /b 0
)

set "SYS_PY="
for %%P in (
    "%LOCALAPPDATA%\Programs\Python\Python313\python.exe"
    "%LOCALAPPDATA%\Programs\Python\Python312\python.exe"
    "%LOCALAPPDATA%\Programs\Python\Python311\python.exe"
    "%LOCALAPPDATA%\Programs\Python\Python310\python.exe"
) do (
    if not defined SYS_PY if exist %%P set "SYS_PY=%%~P"
)
if not defined SYS_PY (
    where python >nul 2>nul && set "SYS_PY=python"
)

if defined SYS_PY (
    "%SYS_PY%" -c "import aiohttp, httpx, bs4, rich, webview" >nul 2>nul
    if not errorlevel 1 (
        for %%W in (
            "%LOCALAPPDATA%\Programs\Python\Python313\pythonw.exe"
            "%LOCALAPPDATA%\Programs\Python\Python312\pythonw.exe"
            "%LOCALAPPDATA%\Programs\Python\Python311\pythonw.exe"
            "%LOCALAPPDATA%\Programs\Python\Python310\pythonw.exe"
        ) do (
            if exist %%W (
                start "" %%W -X utf8 "%~dp0src\apps\studio_server.py"
                exit /b 0
            )
        )
        "%SYS_PY%" -X utf8 "%~dp0src\apps\studio_server.py"
        exit /b 0
    )
)

echo ========================================================
echo   Chua cai dat thu vien cho Novel Studio!
echo   Vui long chay file "1_Cai_Dat_Lan_Dau.bat" truoc.
echo ========================================================
pause
exit /b 1
