@echo off
set MASTER_IP=localhost
set MASTER_PORT=9090
echo Starting Slave-3 on port 8083...
bin\slave.exe --id slave-3 --port 8083 --host localhost --master http://%MASTER_IP%:%MASTER_PORT% --data .\data\slave-3 --web .\web --logs .\logs
