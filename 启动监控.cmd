@echo off
chcp 65001 >nul
set PYTHONUTF8=1
cd /d "%~dp0"
python china_option_monitor.py %*
if errorlevel 1 pause
