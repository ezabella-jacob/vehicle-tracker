import asyncio
import logging
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, Response
from fastapi.middleware.cors import CORSMiddleware

from app.config import (
    BATCH_FLUSH_INTERVAL,
    BATCH_MAX_SIZE,
    CORS_ORIGINS,
    LATEST_MAX_AGE_SECONDS,
    RETENTION_HOURS,
    RETENTION_INTERVAL_SECONDS,
    WS_SEND_TIMEOUT,
)
from app import db
from app import mqtt_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(__name__)

# --- WebSocket connection registry -----------------------------------------

class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, message: dict):
        clients = list(self.active)
        results = await asyncio.gather(
            *(asyncio.wait_for(ws.send_json(message), WS_SEND_TIMEOUT) for ws in clients),
            return_exceptions=True,
        )
        for ws, result in zip(clients, results):
            if isinstance(result, BaseException):
                self.disconnect(ws)


manager = ConnectionManager()
_main_loop: asyncio.AbstractEventLoop | None = None


def _on_reading(reading: dict):
    """Called from the MQTT thread — schedule the broadcast on the asyncio loop."""
    if _main_loop is None:
        return
    payload = {**reading, "time": reading["time"].isoformat()}
    asyncio.run_coroutine_threadsafe(manager.broadcast(payload), _main_loop)


async def _flush_buffer():
    rows = []
    offset = 0
    try:
        rows = mqtt_client.drain_buffer()
        for offset in range(0, len(rows), BATCH_MAX_SIZE):
            await db.insert_batch(rows[offset:offset + BATCH_MAX_SIZE])
    except Exception:
        mqtt_client.requeue(rows[offset:])
        logger.exception("Failed to flush MQTT readings")


async def _batch_flush_loop():
    while True:
        await asyncio.sleep(BATCH_FLUSH_INTERVAL)
        flush = asyncio.create_task(_flush_buffer())
        try:
            await asyncio.shield(flush)
        except asyncio.CancelledError:
            await flush
            raise


async def _retention_loop():
    while True:
        await asyncio.sleep(RETENTION_INTERVAL_SECONDS)
        try:
            await db.delete_older_than(RETENTION_HOURS)
        except Exception:
            logger.exception("Failed to delete expired vehicle positions")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _main_loop
    _main_loop = asyncio.get_running_loop()

    await db.init_db_pool()
    try:
        mqtt_client.register_reading_callback(_on_reading)
        mqtt_client.start_mqtt_client()
        flush_task = asyncio.create_task(_batch_flush_loop())
        retention_task = asyncio.create_task(_retention_loop()) if RETENTION_HOURS else None
        try:
            yield
        finally:
            flush_task.cancel()
            if retention_task is not None:
                retention_task.cancel()
                with suppress(asyncio.CancelledError):
                    await retention_task
            with suppress(asyncio.CancelledError):
                await flush_task
            mqtt_client.stop_mqtt_client()
            _main_loop = None
            await _flush_buffer()
    finally:
        await db.close_db_pool()


app = FastAPI(title="Vehicle Tracker API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
async def health(response: Response):
    db_ok = False
    try:
        db_ok = await db.get_pool().fetchval("SELECT 1") == 1
    except Exception:
        logger.exception("Database health check failed")

    if not db_ok:
        response.status_code = 503
    return {
        "status": "ok" if db_ok else "degraded",
        "db": "ok" if db_ok else "error",
        "mqtt_connected": mqtt_client.connected,
        "buffer_size": mqtt_client.buffer_size(),
        "ws_clients": len(manager.active),
    }


@app.get("/api/vehicles/latest")
async def latest_positions(
    route_id: str | None = None,
    max_age_seconds: int = Query(LATEST_MAX_AGE_SECONDS, ge=0),
):
    return await db.get_latest_positions(route_id, max_age_seconds)


@app.get("/api/vehicles/{vehicle_id}/history")
async def vehicle_history(
    vehicle_id: str,
    hours: int = Query(1, ge=1, le=168, description="How many hours back to fetch"),
    limit: int = Query(5000, ge=1, le=20000),
):
    end = datetime.now(timezone.utc)
    start = end - timedelta(hours=hours)
    return await db.get_history(vehicle_id, start, end, limit)


@app.get("/api/routes")
async def routes():
    return await db.get_routes()


@app.websocket("/ws/live")
async def live_feed(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            # We don't expect messages from the client; just keep the socket open.
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)
