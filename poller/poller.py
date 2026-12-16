"""
Vehicle position poller.

Two modes, controlled by the STUB_MODE env var:

- STUB_MODE=true (default): generates a handful of fake vehicles moving in
  small loops, so you can bring up the whole pipeline (MQTT -> backend ->
  TimescaleDB -> WebSocket -> frontend) and see it working end-to-end before
  wiring up a real feed.

- STUB_MODE=false: fetches MTA's real GTFS-Realtime TripUpdate feed and
  turns each train's next/current station into a position reading, using
  MTA's static station list to look up real lat/lon coordinates. Subway
  trains don't broadcast GPS (they're underground) — MTA's realtime feed
  instead reports which station a train is at or approaching, so this is
  the correct way to get real positions for subway trains.
"""

import os
import io
import csv
import json
import time
import math
import random
import ssl
import logging
import zipfile

import requests
import paho.mqtt.client as mqtt

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(__name__)
connected = False

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
MQTT_USE_TLS = os.getenv("MQTT_USE_TLS", "false").lower() == "true"
TOPIC_TEMPLATE = os.getenv("MQTT_TOPIC_TEMPLATE", "vehicles/{vehicle_id}/position")

STUB_MODE = os.getenv("STUB_MODE", "true").lower() == "true"
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "5"))

# Fill these in once you've picked a real feed.
GTFS_RT_URL = os.getenv("GTFS_RT_URL", "")
GTFS_RT_API_KEY = os.getenv("GTFS_RT_API_KEY", "")  # some agencies require this

# MTA's static data (station names + coordinates) — free, no key required.
MTA_STATIC_GTFS_URL = os.getenv(
    "MTA_STATIC_GTFS_URL",
    "http://web.mta.info/developers/data/nyct/subway/google_transit.zip",
)


def _on_connect(client, userdata, flags, reason_code, properties=None):
    global connected
    connected = reason_code == 0
    if connected:
        logger.info("MQTT connected to %s:%s", MQTT_HOST, MQTT_PORT)
    else:
        logger.warning("MQTT connection refused: %s", reason_code)


def _on_disconnect(client, userdata, flags, reason_code, properties=None):
    global connected
    connected = False
    logger.info("MQTT disconnected: %s", reason_code)


def make_client() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = _on_connect
    client.on_disconnect = _on_disconnect
    client.enable_logger()
    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    if MQTT_USE_TLS:
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    return client


def publish_reading(client: mqtt.Client, reading: dict):
    topic = TOPIC_TEMPLATE.format(vehicle_id=reading["vehicle_id"])
    result = client.publish(topic, json.dumps(reading))
    if result.rc != mqtt.MQTT_ERR_SUCCESS:
        logger.warning("Publish failed (rc=%s) for topic %s", result.rc, topic)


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
    logger.info("Running in STUB_MODE, publishing simulated vehicles")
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


# --- Station lookup: static GTFS data, downloaded once at startup ----------

def load_station_coordinates() -> dict:
    """Downloads MTA's static GTFS zip and builds a stop_id -> (lat, lon,
    name) lookup from stops.txt. This only needs to run once — station
    locations don't change minute to minute the way vehicle positions do."""
    logger.info("Downloading static station data from %s", MTA_STATIC_GTFS_URL)
    resp = requests.get(MTA_STATIC_GTFS_URL, timeout=30)
    resp.raise_for_status()

    stations = {}
    with zipfile.ZipFile(io.BytesIO(resp.content)) as z:
        with z.open("stops.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                try:
                    stations[row["stop_id"]] = {
                        "lat": float(row["stop_lat"]),
                        "lon": float(row["stop_lon"]),
                        "name": row.get("stop_name", ""),
                    }
                except (KeyError, ValueError):
                    continue

    logger.info("Loaded %d station coordinates", len(stations))
    return stations


# --- Real mode: fetch and decode a GTFS-Realtime feed -----------------------

def run_real_mode(client: mqtt.Client):
    from google.transit import gtfs_realtime_pb2  # imported lazily, only needed here

    if not GTFS_RT_URL:
        raise RuntimeError("STUB_MODE=false but GTFS_RT_URL is not set")

    stations = load_station_coordinates()

    logger.info("Polling real GTFS-RT feed: %s", GTFS_RT_URL)
    headers = {"Authorization": GTFS_RT_API_KEY} if GTFS_RT_API_KEY else {}

    while True:
        try:
            resp = requests.get(GTFS_RT_URL, headers=headers, timeout=10)
            resp.raise_for_status()
            feed = gtfs_realtime_pb2.FeedMessage()
            feed.ParseFromString(resp.content)

            published_count = 0
            skipped_no_stop_match = 0

            for entity in feed.entity:
                if entity.HasField("vehicle") and entity.vehicle.HasField("position"):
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
                    published_count += 1
                    continue

                if entity.HasField("trip_update"):
                    tu = entity.trip_update
                    if len(tu.stop_time_update) == 0:
                        skipped_no_stop_match += 1
                        continue

                    next_stop_id = tu.stop_time_update[0].stop_id
                    station = stations.get(next_stop_id)
                    if station is None:
                        skipped_no_stop_match += 1
                        continue

                    reading = {
                        "vehicle_id": tu.trip.trip_id,
                        "route_id": tu.trip.route_id if tu.HasField("trip") else None,
                        "latitude": station["lat"],
                        "longitude": station["lon"],
                        "speed": None,
                        "bearing": None,
                        "status": f"APPROACHING {station['name']}",
                    }
                    publish_reading(client, reading)
                    published_count += 1

            logger.info(
                "Feed had %d entities, published %d, skipped %d (no stop match)",
                len(feed.entity), published_count, skipped_no_stop_match,
            )
        except Exception as exc:
            logger.warning("Feed fetch or parse failed: %s", exc)

        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    mqtt_client = make_client()
    if STUB_MODE:
        run_stub_mode(mqtt_client)
    else:
        run_real_mode(mqtt_client)
