@echo off
cd /d "%~dp0\.."
if not exist data\master mkdir data\master
if not exist logs mkdir logs
bin\master.exe --id master-1 --port 9090 --data data\master --web web
pause
