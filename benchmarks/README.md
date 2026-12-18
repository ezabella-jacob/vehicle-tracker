# Vehicle Tracker benchmarks

Run these commands manually from the repository root in PowerShell. Use a local,
disposable stack for the outage and cleanup benchmarks. Install the existing
backend requirements in your Python 3.12 environment. They include paho-mqtt,
asyncpg, and websockets (through Uvicorn).

```powershell
python -m pip install -r backend/requirements.txt
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker-compose up -d --build mosquitto timescaledb backend
$env:DATABASE_URL = 'postgresql://vt_user:vt_password@localhost:5433/vehicle_tracker'
Invoke-RestMethod http://localhost:8000/api/health
```

Wait for `db` to report `ok` and `mqtt_connected` to report `True`. The
publisher defaults to `localhost:1883` and `vehicles/{vehicle_id}/position`.
For a custom stack, set `MQTT_HOST`, `MQTT_PORT`, `MQTT_TOPIC_TEMPLATE`, and,
if required, `MQTT_USERNAME`, `MQTT_PASSWORD`, and `MQTT_USE_TLS` in the
shell. The benchmark scripts default to `localhost:5433` for PostgreSQL.
Set `DATABASE_URL` if your benchmark database differs from the local Compose
database. The backend connects to `timescaledb:5432` inside Docker.

Each script prints one labeled results block. Use a new CSV filename for each
load, WebSocket, or outage run. Only use send logs from successful runs.

## MQTT load

```powershell
python benchmarks/load_test.py --vehicles 100 --rate 200 --duration 30 --send-log bench-load.csv
```

The rate is shared across the simulated fleet. The publisher cycles through
`bench_0000`, `bench_0001`, and onward. Each reading appends a run ID and
sequence to its vehicle ID so it can be matched exactly. The CSV records
monotonic send timestamps taken immediately before publishing. The sent total
counts MQTT broker acknowledgements, and the actual rate uses elapsed publishing
time before the final acknowledgement wait.

## WebSocket latency

```powershell
python benchmarks/ws_latency.py --clients 5 --vehicles 100 --rate 200 --duration 30 --grace 2 --send-log bench-ws.csv
```

The script opens all clients before starting the MQTT publisher in the same
process. It keeps receiving for the grace period after publishing completes.
It reports matched messages per client and pooled p50, p95, p99, and maximum
send-to-receive latency. Use `--url` to override `ws://localhost:8000/ws/live`.

## Database loss

```powershell
python benchmarks/loss_check.py --send-log bench-load.csv --settle 5
```

The script waits for the settle interval and checks the exact IDs in the CSV.
It reports both the total stored rows and the count of distinct readings.
Loss uses distinct readings so duplicate rows cannot hide missing readings.
Allow enough settle time for any pending batches to flush before counting.

## TimescaleDB outage

```powershell
python benchmarks/outage_test.py --vehicles 100 --rate 200 --duration 60 --downtime 10 --recovery-timeout 60 --settle 5 --send-log bench-outage.csv
```

The script starts publishing in the background, runs `docker-compose stop
timescaledb`, waits for the configured downtime, and runs `docker-compose start
timescaledb`. Recovery time starts when the script begins the start command
and ends when `/api/health` reports `db: ok`. The script checks database loss
after the load completes and the settle interval passes. Choose a load duration
long enough to cover the Compose stop command and the downtime. Run this only
against the local Compose stack because it interrupts its database service.

## REST API latency

Run the load and database loss commands first so the history request can use a
stored reading. Run this while the reading is within the API's history window.

```powershell
$vehicle = (Import-Csv bench-load.csv | Select-Object -First 1).vehicle_id
python benchmarks/api_latency.py --vehicle-id $vehicle --requests 200 --parallel 10
```

If the first reading was lost, use a stored vehicle ID from the run. The script
reports p50, p95, and p99 for each endpoint in milliseconds, including the time
to read the full HTTP response. Use `--base-url` to override the local API URL.
Both latency scripts use nearest-rank percentiles.

## Cleanup

After collecting results, delete all database rows whose vehicle IDs begin
with the literal prefix `bench_`.

```powershell
python benchmarks/cleanup.py
```

## Metrics

```powershell
curl.exe http://localhost:8000/metrics
```

The endpoint exposes process-local counters and current buffer and WebSocket
counts in Prometheus text format. Dropped readings include malformed messages
and buffer evictions. Flush duration includes successful and failed attempts
that drained readings. Record measurements in [RESULTS.md](RESULTS.md).
