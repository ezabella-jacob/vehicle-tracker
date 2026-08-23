import json
import asyncio
import ssl
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

from app.config import MQTT_HOST, MQTT_PORT, MQTT_TOPIC, MQTT_USERNAME, MQTT_PASSWORD, MQTT_USE_TLS

# Thread-safe buffer shared between the MQTT thread (paho runs its own loop
# in a background thread) and the asyncio batch-flush task in main.py.
_buffer: list[dict] = []
_buffer_lock = asyncio.Lock()

# Callback fired for every parsed reading — main.py wires this up to
# broadcast to connected WebSocket clients.
_on_reading_callbacks: list = []


def register_reading_callback(fn):
    _on_reading_callbacks.append(fn)


def _on_connect(client, userdata, flags, reason_code, properties=None):
    print(f"[mqtt] connected (rc={reason_code}), subscribing to {MQTT_TOPIC}")
    client.subscribe(MQTT_TOPIC)


def _on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode())
        reading = {
            "time": datetime.now(timezone.utc),
            "vehicle_id": str(payload["vehicle_id"]),
            "route_id": payload.get("route_id"),
            "latitude": float(payload["latitude"]),
            "longitude": float(payload["longitude"]),
            "speed": payload.get("speed"),
            "bearing": payload.get("bearing"),
            "status": payload.get("status"),
        }
    except (KeyError, ValueError, json.JSONDecodeError) as e:
        print(f"[mqtt] dropped malformed message on {msg.topic}: {e}")
        return

    _buffer.append(reading)
    for cb in _on_reading_callbacks:
        cb(reading)


_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
_client.on_connect = _on_connect
_client.on_message = _on_message


def start_mqtt_client():
    if MQTT_USERNAME:
        _client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    if MQTT_USE_TLS:
        _client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
    _client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    _client.loop_start()  # runs networking in its own background thread


def stop_mqtt_client():
    _client.loop_stop()
    _client.disconnect()


def drain_buffer() -> list[dict]:
    """Pop everything currently buffered (called from the asyncio flush task)."""
    drained, _buffer[:] = _buffer[:], []
    return drained