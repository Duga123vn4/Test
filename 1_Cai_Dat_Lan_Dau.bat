@echo off
title Cai Dat Lan Dau - Novel Studio
chcp 65001 >nul
set "ROOT=%~dp0"
cd /d "%ROOT%"

echo ========================================================
echo   NOVEL STUDIO - CAI DAT MOI TRUONG LAN DAU (.venv)
echo ========================================================
echo.

set "PY_CMD="
for %%P in (
    "%LOCALAPPDATA%\Programs\Python\Python313\python.exe"
    "%LOCALAPPDATA%\Programs\Python\Python312\python.exe"
    "%LOCALAPPDATA%\Programs\Python\Python311\python.exe"
    "%LOCALAPPDATA%\Programs\Python\Python310\python.exe"
) do (
    if not defined PY_CMD if exist %%P set "PY_CMD=%%~P"
)
if not defined PY_CMD (
    where python >nul 2>nul && set "PY_CMD=python"
)

if not defined PY_CMD (
    echo [LOI] Khong tim thay Python 3.10+ tren may!
    echo Hay tai Python tai: https://www.python.org/downloads/
    echo Luu y: Tich chon "Add python.exe to PATH" khi cai dat.
    echo.
    pause
    exit /b 1
)

echo [1/3] Su dung Python: %PY_CMD%
"%PY_CMD%" --version

if not exist "%ROOT%.venv\Scripts\python.exe" (
    echo [2/3] Dang tao moi truong ao cuc bo .venv ...
    "%PY_CMD%" -m venv "%ROOT%.venv"
    if errorlevel 1 (
        echo [LOI] Khong the tao moi truong ao .venv!
        pause
        exit /b 1
    )
) else (
    echo [2/3] Da co san moi truong ao .venv
)

echo [3/3] Dang cai dat cac thu vien trong tools\requirements.txt ...
"%ROOT%.venv\Scripts\python.exe" -m pip install --upgrade pip
"%ROOT%.venv\Scripts\python.exe" -m pip install -r "%ROOT%tools\requirements.txt"
if errorlevel 1 (
    echo.
    echo [LOI] Cai dat thu vien that bai. Kiem tra ket noi mang roi thu lai!
    pause
    exit /b 1
)

echo.
echo ========================================================
echo   HOAN TAT! Ban co the mo Novel_Studio.bat ngay bay gio.
echo ========================================================
pause
