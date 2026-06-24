#!/usr/bin/env bash
# Start a 3-node cluster. Run from the project root after building `server`.
set -e
DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$DIR"
mkdir -p logs
for i in 0 1 2; do
  ./server "config/node${i}.json" > "logs/node${i}.log" 2>&1 &
  echo "$!" > "logs/node${i}.pid"
  echo "started node $i (pid $(cat logs/node${i}.pid)) -> logs/node${i}.log"
done
echo "cluster up on ports 8080, 8081, 8082"
echo "check a node:   curl http://127.0.0.1:8080/status"
echo "stop:           scripts/stop_cluster.sh"
