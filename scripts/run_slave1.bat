@echo off
REM Change MASTER_IP to your master machine's IP if on different machines
set MASTER_IP=localhost
set MASTER_PORT=9090
echo Starting Slave-1 on port 8081...
bin\slave.exe --id slave-1 --port 8081 --host localhost --master http://%MASTER_IP%:%MASTER_PORT% --data .\data\slave-1 --web .\web --logs .\logs
