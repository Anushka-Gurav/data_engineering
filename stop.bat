@echo off
title RideGuard AI — Stopping
color 0C

echo.
echo  ============================================
echo   🛑 RideGuard AI — Stopping Everything
echo  ============================================
echo.

echo  Stopping Docker containers...
docker compose down
echo  Done!

echo  Killing Python processes...
taskkill /f /im python.exe >nul 2>&1
echo  Done!

echo.
echo  ============================================
echo   ✅ Everything stopped cleanly.
echo  ============================================
echo.
pause