# Vehicle Tracker — Backend Scaffold

Live vehicle tracking pipeline: poller → MQTT (Mosquitto) → FastAPI (batches +
subscribes) → TimescaleDB → WebSocket (live) + REST (history).

Ships in **stub mode** by default — a fake fleet of buses moves in small
loops so you can verify the whole pipeline works before wiring up a real
GTFS-Realtime feed.

## Run it

```bash
cp .env.example .env
docker-compose up --build
```

This starts four containers: `mosquitto`, `timescaledb`, `backend`, `poller`.

- Backend health check: http://localhost:8000/api/health
- Latest vehicle positions: http://localhost:8000/api/vehicles/latest
- Live feed: connect a WebSocket client to `ws://localhost:8000/ws/live`
- History for one vehicle: http://localhost:8000/api/vehicles/bus_001/history?hours=1

## Switching to a real GTFS-Realtime feed

1. Pick an agency's feed (e.g. NYC MTA, 511 Bay Area — search the
   [Mobility Database](https://mobilitydatabase.org/) for others).
2. In `.env`, set `STUB_MODE=false`, `GTFS_RT_URL=<feed url>`, and
   `GTFS_RT_API_KEY=<key>` if the agency requires one.
3. `docker-compose up --build poller` to restart just the poller.

## What's next (not yet in this scaffold)

- **Frontend**: Next.js dashboard consuming the WebSocket (live map) and
  REST history endpoint (charts/table).
- **Auth**: JWT-protect the API before deploying anywhere public.
- **Deployment**: containers are ready to deploy as-is to Railway/Render;
  point `DATABASE_URL` at a managed Postgres (Supabase/Neon) instead of the
  local `timescaledb` container if you want managed storage in production.

## Project layout

```
vehicle-tracker/
├── docker-compose.yml
├── .env.example
├── mosquitto/config/mosquitto.conf
├── backend/            # FastAPI: MQTT subscriber, batching, DB, API
│   └── app/
│       ├── main.py
│       ├── mqtt_client.py
│       ├── db.py
│       └── config.py
└── poller/             # publishes vehicle positions to MQTT
    └── poller.py
```
