#!/bin/bash
# Start full cluster (master + 2 slaves) in background
cd "$(dirname "$0")/.."
mkdir -p data/master data/slave-1 data/slave-2 logs

echo "Starting master on :9090..."
./bin/master --id master-1 --port 9090 --data ./data/master --web ./web --logs ./logs &
sleep 1

echo "Starting slave-1 on :8081..."
./bin/slave --id slave-1 --port 8081 --web ./web --host localhost --master http://localhost:9090 --data ./data/slave-1 --logs ./logs &
sleep 0.5

echo "Starting slave-2 on :8082..."
./bin/slave --id slave-2 --port 8082 --web ./web --host localhost --master http://localhost:9090 --data ./data/slave-2 --logs ./logs &

echo ""
echo "✓ Cluster running — open http://localhost:9090"
echo "  Master:  http://localhost:9090"
echo "  Slave-1: http://localhost:8081"
echo "  Slave-2: http://localhost:8082"
wait
