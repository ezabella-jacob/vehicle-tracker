#!/bin/sh
set -e

echo "[start] launching poller in background..."
cd /app/poller && python -u poller.py &

echo "[start] launching backend..."
cd /app/backend && exec uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}"