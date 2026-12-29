@echo off
setlocal
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
    echo Please run Setup.cmd first.
    pause
    exit /b 1
)
for /d %%D in ("%ProgramFiles%\Microsoft\jdk-21*") do if exist "%%D\bin\java.exe" set "JAVA_HOME=%%D"
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" set "PATH=%JAVA_HOME%\bin;%PATH%"
set "PYTHONUTF8=1"
set "PATH=%CD%\.venv\Scripts;%PATH%"
".venv\Scripts\python.exe" -u bonus.py 2
if errorlevel 1 pause
