@echo off
cd /d "%~dp0\.."
if not exist data\slave-1 mkdir data\slave-1
bin\slave.exe --id slave-1 --port 9091 --master http://localhost:9090 --data data\slave-1
pause
