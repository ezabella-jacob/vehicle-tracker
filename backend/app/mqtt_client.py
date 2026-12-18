import json
import ssl
import logging
from collections import deque
from datetime import datetime, timezone
from threading import Lock

import paho.mqtt.client as mqtt

from app import metrics
from app.config import BUFFER_MAX, MQTT_HOST, MQTT_PORT, MQTT_TOPIC, MQTT_USERNAME, MQTT_PASSWORD, MQTT_USE_TLS

logger = logging.getLogger(__name__)
connected = False

# Thread-safe buffer shared between the MQTT thread (paho runs its own loop
# in a background thread) and the asyncio batch-flush task in main.py.
_buffer: deque[dict] = deque(maxlen=BUFFER_MAX)
_buffer_lock = Lock()

# Callback fired for every parsed reading — main.py wires this up to
# broadcast to connected WebSocket clients.
_on_reading_callbacks: list = []


def register_reading_callback(fn):
    _on_reading_callbacks.append(fn)


def _on_connect(client, userdata, flags, reason_code, properties=None):
    global connected
    connected = reason_code == 0
    if connected:
        logger.info("MQTT connected, subscribing to %s", MQTT_TOPIC)
        client.subscribe(MQTT_TOPIC)
    else:
        logger.warning("MQTT connection refused: %s", reason_code)


def _on_disconnect(client, userdata, flags, reason_code, properties=None):
    global connected
    connected = False
    logger.info("MQTT disconnected: %s", reason_code)


def parse_reading(raw: bytes) -> dict:
    try:
        payload = json.loads(raw.decode())
        vehicle_id = str(payload["vehicle_id"])
        latitude = float(payload["latitude"])
        longitude = float(payload["longitude"])
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Invalid reading: {exc}") from exc

    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        raise ValueError("Latitude or longitude out of range")

    return {
        "vehicle_id": vehicle_id,
        "route_id": payload.get("route_id"),
        "latitude": latitude,
        "longitude": longitude,
        "speed": payload.get("speed"),
        "bearing": payload.get("bearing"),
        "status": payload.get("status"),
    }


def _on_message(client, userdata, msg):
    metrics.increment(readings_received_total=1)
    try:
        reading = parse_reading(msg.payload)
    except ValueError as exc:
        metrics.increment(readings_dropped_total=1)
        logger.warning("Dropped malformed message on %s: %s", msg.topic, exc)
        return

    reading = {"time": datetime.now(timezone.utc), **reading}
    with _buffer_lock:
        dropped = len(_buffer) == _buffer.maxlen
        _buffer.append(reading)
    if dropped:
        metrics.increment(readings_dropped_total=1)
        logger.warning("MQTT buffer full; dropped 1 reading")
    for cb in _on_reading_callbacks:
        try:
            cb(reading)
        except Exception:
            logger.exception("MQTT reading callback failed")


_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
_client.on_connect = _on_connect
_client.on_disconnect = _on_disconnect
_client.on_message = _on_message


def start_mqtt_client():
    if MQTT_USERNAME:
        _client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    if MQTT_USE_TLS:
        _client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
    _client.reconnect_delay_set(min_delay=1, max_delay=30)
    _client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    _client.loop_start()  # runs networking in its own background thread


def stop_mqtt_client():
    _client.disconnect()
    _client.loop_stop()


def drain_buffer() -> list[dict]:
    """Pop everything currently buffered (called from the asyncio flush task)."""
    with _buffer_lock:
        return [_buffer.popleft() for _ in range(len(_buffer))]


def buffer_size() -> int:
    return len(_buffer)


def requeue(rows: list[dict]) -> None:
    with _buffer_lock:
        dropped = len(_buffer) + len(rows) - _buffer.maxlen
        _buffer.extendleft(reversed(rows))
    if dropped > 0:
        metrics.increment(readings_dropped_total=dropped)
        logger.warning("MQTT buffer full while requeueing; dropped %d readings", dropped)
