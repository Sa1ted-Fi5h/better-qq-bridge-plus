@echo off
setlocal
cd /d "%~dp0"
if /i "%~1"=="stop" goto stop

echo.
echo   GPT-SoVITS 语音服务常驻约 2.6 GB 内存 / 2.5 GB 显存。加载后空闲 15 分钟自动退出，
echo   下次发语音时再按需拉起（第一次可能多等几十秒）。
set "ttsChoice="
set /p "ttsChoice=  现在就加载语音服务吗？ [1=加载  2=不加载]（默认 2）: "
if "%ttsChoice%"=="1" goto tts_on
set "TTS_ARG=-SkipTts"
goto launch

:tts_on
set "TTS_ARG="

:launch
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\start-all.ps1" %* %TTS_ARG%
echo.
echo   Started. Press any key to exit, or type s + Enter to STOP all services.
set "ans="
set /p "ans= > "
if /i "%ans%"=="s" goto stop
exit /b 0

:stop
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\stop-all.ps1"
echo.
echo   Stopped. Press any key to exit.
pause >nul
exit /b 0