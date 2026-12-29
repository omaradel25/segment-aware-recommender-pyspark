@echo off
setlocal
cd /d "%~dp0"
echo CMP735 Spark setup for Windows 11
echo Uses Python 3.12 and Java 21. Setup installs Python packages in .venv in this folder.
echo Have several GB free for the PySpark download, build and working files.
call :checkpython
if not errorlevel 1 goto pythonReady
choice /M "Install Python 3.12 using Windows Package Manager"
if errorlevel 2 goto fail
winget install -e --id Python.Python.3.12 --source winget
call :checkpython
if errorlevel 1 goto restart
:pythonReady
call :checkjava
if not errorlevel 1 goto javaReady
choice /M "Install Microsoft OpenJDK 21 using Windows Package Manager"
if errorlevel 2 goto fail
winget install -e --id Microsoft.OpenJDK.21 --source winget
call :checkjava
if errorlevel 1 goto restart
:javaReady
if exist ".venv\Scripts\python.exe" goto packages
if defined PY312 (
    "%PY312%" -m venv .venv
) else (
    py -3.12 -m venv .venv
)
if errorlevel 1 goto fail
:packages
".venv\Scripts\python.exe" -m pip install -r requirements.txt
if errorlevel 1 goto fail
".venv\Scripts\python.exe" -c "import pyarrow, pyspark, numpy, pandas; print('Spark', pyspark.__version__)"
if errorlevel 1 goto fail
echo Setup complete. Close this window and follow START-HERE.txt.
pause
exit /b 0

:checkpython
set "PY312="
if exist "%LocalAppData%\Programs\Python\Python312\python.exe" set "PY312=%LocalAppData%\Programs\Python\Python312\python.exe"
if exist "%ProgramFiles%\Python312\python.exe" set "PY312=%ProgramFiles%\Python312\python.exe"
if defined PY312 exit /b 0
py -3.12 --version >nul 2>&1
exit /b %errorlevel%

:checkjava
for /d %%D in ("%ProgramFiles%\Microsoft\jdk-21*") do if exist "%%D\bin\java.exe" set "JAVA_HOME=%%D"
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" set "PATH=%JAVA_HOME%\bin;%PATH%"
java -version 2>&1 | findstr /C:"21.0." /C:"17.0." >nul
exit /b %errorlevel%

:restart
echo Close this window and run Setup.cmd again. Check START-HERE.txt if the install failed.
pause
exit /b 1
:fail
echo Setup incomplete. Check the first error above and START-HERE.txt.
pause
exit /b 1
