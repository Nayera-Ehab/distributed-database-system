#!/bin/bash
# Start slave-2 on port 9092
cd "$(dirname "$0")/.."
mkdir -p data/slave-2 logs
./bin/slave --id slave-2 --port 9092 --master http://localhost:9090 --data ./data/slave-2
