@echo off
set MASTER_IP=localhost
set MASTER_PORT=9090
echo Starting Slave-2 on port 8082...
bin\slave.exe --id slave-2 --port 8082 --host localhost --master http://%MASTER_IP%:%MASTER_PORT% --data .\data\slave-2 --web .\web --logs .\logs
