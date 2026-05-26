#!/bin/bash
# Start master node on port 9090
cd "$(dirname "$0")/.."
mkdir -p data/master logs
./bin/master --id master-1 --port 9090 --data ./data/master --web ./web
