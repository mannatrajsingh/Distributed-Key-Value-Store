#!/usr/bin/env bash
# Stop the 3-node cluster cleanly (SIGTERM -> clean shutdown, no crash).
DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$DIR"
for i in 0 1 2; do
  if [ -f "logs/node${i}.pid" ]; then
    pid="$(cat logs/node${i}.pid)"
    kill -TERM "$pid" 2>/dev/null && echo "stopped node $i (pid $pid)"
    rm -f "logs/node${i}.pid"
  fi
done
