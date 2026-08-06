import asyncio
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.middleware.cors import CORSMiddleware

from app.config import BATCH_FLUSH_INTERVAL, BATCH_MAX_SIZE
from app import db
from app import mqtt_client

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
        dead = []
        for ws in self.active:
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()
_main_loop: asyncio.AbstractEventLoop | None = None


def _on_reading(reading: dict):
    """Called from the MQTT thread — schedule the broadcast on the asyncio loop."""
    if _main_loop is None:
        return
    payload = {**reading, "time": reading["time"].isoformat()}
    asyncio.run_coroutine_threadsafe(manager.broadcast(payload), _main_loop)


async def _batch_flush_loop():
    while True:
        await asyncio.sleep(BATCH_FLUSH_INTERVAL)
        rows = mqtt_client.drain_buffer()
        if rows:
            await db.insert_batch(rows[:BATCH_MAX_SIZE])


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _main_loop
    _main_loop = asyncio.get_running_loop()

    await db.init_db_pool()
    mqtt_client.register_reading_callback(_on_reading)
    mqtt_client.start_mqtt_client()
    flush_task = asyncio.create_task(_batch_flush_loop())

    yield

    flush_task.cancel()
    mqtt_client.stop_mqtt_client()


app = FastAPI(title="Vehicle Tracker API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten this to your deployed frontend origin in production
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.get("/api/vehicles/latest")
async def latest_positions():
    return await db.get_latest_positions()


@app.get("/api/vehicles/{vehicle_id}/history")
async def vehicle_history(
    vehicle_id: str,
    hours: int = Query(1, ge=1, le=168, description="How many hours back to fetch"),
):
    end = datetime.now(timezone.utc)
    start = end - timedelta(hours=hours)
    return await db.get_history(vehicle_id, start, end)


@app.websocket("/ws/live")
async def live_feed(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            # We don't expect messages from the client; just keep the socket open.
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)
