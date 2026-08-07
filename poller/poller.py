"""
Vehicle position poller.

Two modes, controlled by the STUB_MODE env var:

- STUB_MODE=true (default): generates a handful of fake vehicles moving in
  small loops, so you can bring up the whole pipeline (MQTT -> backend ->
  TimescaleDB -> WebSocket -> frontend) and see it working end-to-end before
  wiring up a real feed.

- STUB_MODE=false: fetches a real GTFS-Realtime VehiclePositions feed
  (protobuf) from GTFS_RT_URL and republishes each vehicle as an MQTT
  message. Fill in GTFS_RT_URL once you've picked a specific transit
  agency's feed (e.g. NYC MTA, 511 Bay Area).
"""

import os
import json
import time
import math
import random
from datetime import datetime, timezone

import requests
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC_TEMPLATE = os.getenv("MQTT_TOPIC_TEMPLATE", "vehicles/{vehicle_id}/position")

STUB_MODE = os.getenv("STUB_MODE", "true").lower() == "true"
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "5"))

# Fill these in once you've picked a real feed.
GTFS_RT_URL = os.getenv("GTFS_RT_URL", "")
GTFS_RT_API_KEY = os.getenv("GTFS_RT_API_KEY", "")  # some agencies require this


def make_client() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    return client


def publish_reading(client: mqtt.Client, reading: dict):
    topic = TOPIC_TEMPLATE.format(vehicle_id=reading["vehicle_id"])
    client.publish(topic, json.dumps(reading))


# --- Stub mode: fake vehicles moving in small circles ----------------------

def _generate_stub_fleet(n=6):
    fleet = []
    for i in range(n):
        fleet.append({
            "vehicle_id": f"bus_{i+1:03d}",
            "route_id": f"route_{(i % 3) + 1}",
            "center_lat": 40.70 + random.uniform(-0.05, 0.05),
            "center_lon": -73.95 + random.uniform(-0.05, 0.05),
            "radius": random.uniform(0.005, 0.02),
            "angle": random.uniform(0, 2 * math.pi),
            "angular_speed": random.uniform(0.05, 0.15),
        })
    return fleet


def run_stub_mode(client: mqtt.Client):
    print("[poller] running in STUB_MODE — publishing simulated vehicles")
    fleet = _generate_stub_fleet()
    while True:
        for v in fleet:
            v["angle"] += v["angular_speed"]
            lat = v["center_lat"] + v["radius"] * math.sin(v["angle"])
            lon = v["center_lon"] + v["radius"] * math.cos(v["angle"])
            reading = {
                "vehicle_id": v["vehicle_id"],
                "route_id": v["route_id"],
                "latitude": lat,
                "longitude": lon,
                "speed": round(random.uniform(5, 18), 1),  # m/s
                "bearing": round(math.degrees(v["angle"]) % 360, 1),
                "status": "IN_TRANSIT_TO",
            }
            publish_reading(client, reading)
        time.sleep(POLL_INTERVAL_SECONDS)


# --- Real mode: fetch and decode a GTFS-Realtime feed -----------------------

def run_real_mode(client: mqtt.Client):
    from google.transit import gtfs_realtime_pb2  # imported lazily, only needed here

    if not GTFS_RT_URL:
        raise RuntimeError("STUB_MODE=false but GTFS_RT_URL is not set")

    print(f"[poller] polling real GTFS-RT feed: {GTFS_RT_URL}")
    headers = {"Authorization": GTFS_RT_API_KEY} if GTFS_RT_API_KEY else {}

    while True:
        try:
            resp = requests.get(GTFS_RT_URL, headers=headers, timeout=10)
            resp.raise_for_status()
            feed = gtfs_realtime_pb2.FeedMessage()
            feed.ParseFromString(resp.content)

            for entity in feed.entity:
                if not entity.HasField("vehicle"):
                    continue
                v = entity.vehicle
                reading = {
                    "vehicle_id": v.vehicle.id or entity.id,
                    "route_id": v.trip.route_id if v.HasField("trip") else None,
                    "latitude": v.position.latitude,
                    "longitude": v.position.longitude,
                    "speed": v.position.speed if v.position.HasField("speed") else None,
                    "bearing": v.position.bearing if v.position.HasField("bearing") else None,
                    "status": gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name(
                        v.current_status
                    ) if v.HasField("current_status") else None,
                }
                publish_reading(client, reading)

            print(f"[poller] published {len(feed.entity)} entities @ "
                  f"{datetime.now(timezone.utc).isoformat()}")
        except Exception as e:
            print(f"[poller] fetch/parse error: {e}")

        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    mqtt_client = make_client()
    if STUB_MODE:
        run_stub_mode(mqtt_client)
    else:
        run_real_mode(mqtt_client)

