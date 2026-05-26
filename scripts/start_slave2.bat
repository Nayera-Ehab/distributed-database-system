@echo off
cd /d "%~dp0\.."
if not exist data\slave-2 mkdir data\slave-2
bin\slave.exe --id slave-2 --port 9092 --master http://localhost:9090 --data data\slave-2
pause
