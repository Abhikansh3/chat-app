#!/usr/bin/env bash
# Runs one load-test level against a freshly started server and a freshly dropped DB.
# Usage: ./run.sh <N> [extra env assignments are inherited, e.g. DURATION=60]
# The server runs as its own persistent Node process (NODE_ENV=development, no Vercel) with its
# working directory set to loadtest/run so dotenv can NOT pick up the repo's server/.env.
set -euo pipefail
N="${1:?usage: run.sh <N>}"
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
# Node 25 breaks jsonwebtoken's dependency chain (SlowBuffer removed), so use Node 22 LTS.
NODE_BIN="${NODE_BIN:-$HOME/.nvm/versions/node/v22.20.0/bin/node}"

# Stops the server process (if started) when the script exits for any reason.
cleanup() { [[ -n "${SERVER_PID:-}" ]] && kill "$SERVER_PID" 2>/dev/null && wait "$SERVER_PID" 2>/dev/null || true; }
trap cleanup EXIT

# Record machine load at the start of each level (a caveat for the results).
echo "N=$N $(date +%T) $(uptime | sed "s/.*load averages*: //")" >> logs/loadavg.txt

# Fresh database for every level so runs are independent.
mongosh --quiet --port 27018 chat-app --eval 'db.dropDatabase().ok' >/dev/null

# Start the server as a normal Node process, logging to a file.
(cd run && exec "$NODE_BIN" --env-file="$HERE/.env.loadtest" "$HERE/../server/server.js") > "logs/server-n$N.log" 2>&1 &
SERVER_PID=$!
for _ in $(seq 1 50); do
  curl -sf http://127.0.0.1:5000/api/status >/dev/null && break
  sleep 0.2
done
curl -sf http://127.0.0.1:5000/api/status >/dev/null || { echo "server failed to start"; exit 1; }

MONGO_PID="$(pgrep -f 'mongod --dbpath' | head -1)"
echo "server pid=$SERVER_PID mongod pid=$MONGO_PID"
N="$N" SERVER_PID="$SERVER_PID" MONGO_PID="$MONGO_PID" OUT="${OUT:-results/n$N.json}" "$NODE_BIN" "${LOADGEN:-loadtest.js}"
