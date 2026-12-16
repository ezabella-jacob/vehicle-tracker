#!/bin/bash

echo "[start] launching poller in background..."
(cd /app/poller && exec python -u poller.py) &
poller_pid=$!

echo "[start] launching backend..."
(cd /app/backend && exec uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}") &
backend_pid=$!

cleanup() {
    kill "$poller_pid" "$backend_pid" 2>/dev/null || true
    wait "$poller_pid" "$backend_pid" || true
}

trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

if kill -0 "$poller_pid" "$backend_pid" 2>/dev/null; then
    wait -n
fi
exit 1
