#!/bin/bash
# scripts/stop_cluster.sh — gracefully stop all nodes

LOG_DIR="$(cd "$(dirname "$0")/.." && pwd)/logs"

for f in master slave-1 slave-2; do
  pid_file="$LOG_DIR/$f.pid"
  if [ -f "$pid_file" ]; then
    pid=$(cat "$pid_file")
    kill "$pid" 2>/dev/null && echo "Stopped $f (PID $pid)" || echo "$f already stopped"
    rm -f "$pid_file"
  fi
done
echo "Cluster stopped."
