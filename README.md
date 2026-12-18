# Vehicle Tracker — Backend Scaffold

Live vehicle tracking pipeline: poller → MQTT (Mosquitto) → FastAPI (batches +
subscribes) → TimescaleDB → WebSocket (live) + REST (history).

The poller uses the eight MTA subway GTFS-Realtime feeds by default and
estimates train locations between stations using the reported stop times.

## Run it

```bash
cp .env.example .env
docker-compose up --build
```

This starts four containers: `mosquitto`, `timescaledb`, `backend`, `poller`.

- Backend health check: http://localhost:8000/api/health
- Latest vehicle positions: http://localhost:8000/api/vehicles/latest
- Live feed: connect a WebSocket client to `ws://localhost:8000/ws/live`
- History for one vehicle: use its ID from the latest positions response in `/api/vehicles/{id}/history?hours=1`.

## Poller configuration

- Set `STUB_MODE=true` for offline testing with simulated vehicles. Set
  `STUB_VEHICLE_COUNT` to change the fleet size (default 6).
- Set `GTFS_RT_URLS` to a comma-separated list to override the live feeds.
  The poller uses `GTFS_RT_URL` as a fallback when the list is empty.
- The poller publishes every `POLL_INTERVAL_SECONDS` (default 5) and
  refreshes its feeds every `FEED_REFRESH_SECONDS` (default 15).

Run `docker-compose up --build poller` after changing the poller settings.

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
