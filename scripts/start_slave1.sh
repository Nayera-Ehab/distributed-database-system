#!/bin/bash
# Start slave-1 on port 9091 (connects to master at 9090)
cd "$(dirname "$0")/.."
mkdir -p data/slave-1 logs
./bin/slave --id slave-1 --port 9091 --master http://localhost:9090 --data ./data/slave-1
