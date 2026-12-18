"""
Vehicle position poller.

Two modes, controlled by the STUB_MODE env var:

- STUB_MODE=true: generates a configurable fleet of fake vehicles moving in
  small loops, so you can bring up the whole pipeline (MQTT -> backend ->
  TimescaleDB -> WebSocket -> frontend) and see it working end-to-end before
  wiring up a real feed.

- STUB_MODE=false (default): estimates train positions from MTA GTFS-Realtime
  vehicle reports and stop times, using station coordinates from static GTFS.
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
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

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

STUB_MODE = os.getenv("STUB_MODE", "false").lower() == "true"
STUB_VEHICLE_COUNT = int(os.getenv("STUB_VEHICLE_COUNT", "6"))
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "5"))
FEED_REFRESH_SECONDS = float(os.getenv("FEED_REFRESH_SECONDS", "15"))
FEED_MAX_AGE_SECONDS = float(os.getenv("FEED_MAX_AGE_SECONDS", "90"))

MTA_FEED_BASE = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"
MTA_FEEDS = ("gtfs", "gtfs-ace", "gtfs-bdfm", "gtfs-g", "gtfs-jz", "gtfs-nqrw", "gtfs-l", "gtfs-si")
GTFS_RT_URLS = [url.strip() for url in os.getenv("GTFS_RT_URLS", "").split(",") if url.strip()]
if not GTFS_RT_URLS:
    legacy_url = os.getenv("GTFS_RT_URL", "").strip()
    GTFS_RT_URLS = [legacy_url] if legacy_url else [MTA_FEED_BASE + "nyct%2F" + feed for feed in MTA_FEEDS]
GTFS_RT_URLS = list(dict.fromkeys(GTFS_RT_URLS))
GTFS_RT_API_KEY = os.getenv("GTFS_RT_API_KEY", "")
FEED_TIMEOUT_SECONDS = float(os.getenv("FEED_TIMEOUT_SECONDS", "10"))
STATIC_GTFS_TIMEOUT_SECONDS = float(os.getenv("STATIC_GTFS_TIMEOUT_SECONDS", "30"))

# MTA's static data (station names + coordinates) — free, no key required.
MTA_STATIC_GTFS_URL = os.getenv(
    "MTA_STATIC_GTFS_URL",
    "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip",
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

def _generate_stub_fleet(n):
    center_lat = float(os.getenv("STUB_CENTER_LAT", "40.70"))
    center_lon = float(os.getenv("STUB_CENTER_LON", "-73.95"))
    center_spread = float(os.getenv("STUB_CENTER_SPREAD", "0.05"))
    min_radius = float(os.getenv("STUB_MIN_RADIUS", "0.005"))
    max_radius = float(os.getenv("STUB_MAX_RADIUS", "0.02"))
    min_angular_speed = float(os.getenv("STUB_MIN_ANGULAR_SPEED", "0.05"))
    max_angular_speed = float(os.getenv("STUB_MAX_ANGULAR_SPEED", "0.15"))
    route_count = int(os.getenv("STUB_ROUTE_COUNT", "3"))
    fleet = []
    for i in range(n):
        fleet.append({
            "vehicle_id": f"bus_{i+1:03d}",
            "route_id": f"route_{(i % route_count) + 1}",
            "center_lat": center_lat + random.uniform(-center_spread, center_spread),
            "center_lon": center_lon + random.uniform(-center_spread, center_spread),
            "radius": random.uniform(min_radius, max_radius),
            "angle": random.uniform(0, 2 * math.pi),
            "angular_speed": random.uniform(min_angular_speed, max_angular_speed),
        })
    return fleet


def run_stub_mode(client: mqtt.Client):
    logger.info("Running in STUB_MODE, publishing simulated vehicles")
    fleet = _generate_stub_fleet(STUB_VEHICLE_COUNT)
    min_speed = float(os.getenv("STUB_MIN_SPEED_MPS", "5"))
    max_speed = float(os.getenv("STUB_MAX_SPEED_MPS", "18"))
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
                "speed": round(random.uniform(min_speed, max_speed), 1),
                "bearing": round(math.degrees(v["angle"]) % 360, 1),
                "status": "IN_TRANSIT_TO",
            }
            publish_reading(client, reading)
        time.sleep(POLL_INTERVAL_SECONDS)


# --- Station lookup: static GTFS data, downloaded once at startup ----------

def load_station_coordinates() -> dict:
    """Build a stop ID to (latitude, longitude) lookup from static GTFS."""
    logger.info("Downloading static station data from %s", MTA_STATIC_GTFS_URL)
    resp = requests.get(MTA_STATIC_GTFS_URL, timeout=STATIC_GTFS_TIMEOUT_SECONDS)
    resp.raise_for_status()

    stations = {}
    with zipfile.ZipFile(io.BytesIO(resp.content)) as z:
        with z.open("stops.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                try:
                    latitude = float(row["stop_lat"])
                    longitude = float(row["stop_lon"])
                    if math.isfinite(latitude) and math.isfinite(longitude):
                        stations[row["stop_id"]] = (latitude, longitude)
                except (KeyError, ValueError):
                    continue

    logger.info("Loaded %d station coordinates", len(stations))
    return stations


# --- Real mode: fetch and decode a GTFS-Realtime feed -----------------------

def fetch_feed(url):
    headers = {"Authorization": GTFS_RT_API_KEY} if GTFS_RT_API_KEY else {}
    response = requests.get(url, headers=headers, timeout=FEED_TIMEOUT_SECONDS)
    response.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)
    if not feed.HasField("header") or not feed.header.IsInitialized():
        raise DecodeError("GTFS-Realtime feed is missing its header or version")
    return feed


@dataclass
class TripPosition:
    vehicle_id: str
    route_id: str | None
    status: str
    stop_id: str
    stop_sequence: int | None
    observed_at: int
    departure: int | None
    previous_stop_id: str | None
    previous_departure: int | None
    arrival: int | None


def interpolate_position(prev, next, prev_depart_ts, next_arrive_ts, now_ts):
    duration = next_arrive_ts - prev_depart_ts
    if duration <= 0:
        return next
    fraction = max(0.0, min(1.0, (now_ts - prev_depart_ts) / duration))
    return tuple(start + (end - start) * fraction for start, end in zip(prev, next))


def haversine(prev, next):
    prev_lat, prev_lon = map(math.radians, prev)
    next_lat, next_lon = map(math.radians, next)
    a = (
        math.sin((next_lat - prev_lat) / 2) ** 2
        + math.cos(prev_lat) * math.cos(next_lat) * math.sin((next_lon - prev_lon) / 2) ** 2
    )
    return 2 * 6371000 * math.asin(math.sqrt(max(0.0, min(1.0, a))))


def bearing(prev, next):
    prev_lat, prev_lon = map(math.radians, prev)
    next_lat, next_lon = map(math.radians, next)
    delta_lon = next_lon - prev_lon
    east = math.sin(delta_lon) * math.cos(next_lat)
    north = math.cos(prev_lat) * math.sin(next_lat) - math.sin(prev_lat) * math.cos(next_lat) * math.cos(delta_lon)
    return math.degrees(math.atan2(east, north)) % 360


def stop_time(stop, field):
    if stop is None:
        return None
    event = getattr(stop, field)
    if event.HasField("time") and event.time > 0:
        return event.time
    return None


def parse_trips(feed, previous_trips):
    updates = {}
    vehicles = {}
    skipped = 0
    for entity in feed.entity:
        if entity.is_deleted:
            continue
        if entity.HasField("trip_update") and entity.trip_update.trip.trip_id:
            update = entity.trip_update
            updates[update.trip.trip_id] = update
        if entity.HasField("vehicle"):
            vehicle = entity.vehicle
            if vehicle.trip.trip_id:
                vehicles[vehicle.trip.trip_id] = vehicle
            else:
                skipped += 1

    trips = {}
    for trip_id, vehicle in vehicles.items():
        update = updates.get(trip_id)
        if (
            update is None
            or not vehicle.stop_id
            or not vehicle.HasField("current_status")
            or not vehicle.timestamp
        ):
            skipped += 1
            continue

        sequence = vehicle.current_stop_sequence if vehicle.HasField("current_stop_sequence") else None
        stops = update.stop_time_update
        index = next(
            (
                i for i, stop in enumerate(stops)
                if stop.stop_id == vehicle.stop_id
                and (sequence is None or not stop.HasField("stop_sequence") or stop.stop_sequence == sequence)
            ),
            None,
        )
        current = stops[index] if index is not None else None
        previous = stops[index - 1] if index else None
        previous_stop_id = previous.stop_id if previous and previous.stop_id else None
        previous_departure = stop_time(previous, "departure")
        departure = stop_time(current, "departure")
        arrival = stop_time(current, "arrival")

        # MTA commonly drops past stop updates. Retain the last observed stop
        # and its reported departure when the vehicle advances.
        prior = previous_trips.get(trip_id)
        if prior and vehicle.timestamp < prior.observed_at:
            trips[trip_id] = prior
            continue
        if prior and prior.stop_id == vehicle.stop_id and (
            sequence is None or prior.stop_sequence is None or sequence == prior.stop_sequence
        ):
            sequence = sequence if sequence is not None else prior.stop_sequence
            departure = departure or prior.departure
            arrival = arrival or prior.arrival
            if previous_stop_id is None or previous_stop_id == prior.previous_stop_id:
                previous_stop_id = previous_stop_id or prior.previous_stop_id
                previous_departure = previous_departure or prior.previous_departure
        elif prior and (sequence is None or prior.stop_sequence is None or sequence == prior.stop_sequence + 1):
            if previous_stop_id is None or previous_stop_id == prior.stop_id:
                previous_stop_id = previous_stop_id or prior.stop_id
                previous_departure = previous_departure or prior.departure

        if previous is not None and previous_stop_id is None:
            skipped += 1
            continue

        trips[trip_id] = TripPosition(
            vehicle_id=trip_id,
            route_id=vehicle.trip.route_id or update.trip.route_id or None,
            status=gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name(vehicle.current_status),
            stop_id=vehicle.stop_id,
            stop_sequence=sequence,
            observed_at=vehicle.timestamp,
            departure=departure,
            previous_stop_id=previous_stop_id,
            previous_departure=previous_departure,
            arrival=arrival,
        )

    if skipped:
        logger.info("Skipped %d vehicles with incomplete trip reports", skipped)
    return trips


def reading_for_trip(trip, stations, now_ts):
    destination = stations.get(trip.stop_id)
    if destination is None:
        return None

    position = destination
    speed = heading = None
    if trip.previous_stop_id is not None:
        previous = stations.get(trip.previous_stop_id)
        if previous is None or trip.previous_departure is None or trip.arrival is None:
            return None
        duration = trip.arrival - trip.previous_departure
        if duration <= 0:
            return None
        speed = haversine(previous, destination) / duration
        heading = bearing(previous, destination)
        if trip.status != "STOPPED_AT":
            position = interpolate_position(
                previous, destination, trip.previous_departure, trip.arrival, now_ts
            )
    elif trip.status != "STOPPED_AT":
        return None

    return {
        "vehicle_id": trip.vehicle_id,
        "route_id": trip.route_id,
        "latitude": position[0],
        "longitude": position[1],
        "speed": speed,
        "bearing": heading,
        "status": trip.status,
    }


def run_real_mode(client: mqtt.Client):
    stations = load_station_coordinates()
    logger.info("Polling %d real GTFS-RT feeds", len(GTFS_RT_URLS))
    trips_by_feed = {}
    last_success = {}
    pending = {}
    next_refresh = next_publish = time.monotonic()
    refresh_interval = FEED_REFRESH_SECONDS if FEED_REFRESH_SECONDS > 0 else POLL_INTERVAL_SECONDS

    with ThreadPoolExecutor(max_workers=len(GTFS_RT_URLS)) as executor:
        while True:
            delay = min(next_refresh, next_publish) - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            cycle_started = time.monotonic()
            for url, future in list(pending.items()):
                if not future.done():
                    continue
                del pending[url]
                try:
                    feed = future.result()
                except (requests.RequestException, DecodeError) as exc:
                    logger.warning("Feed failed (%s): %s", url, exc)
                    continue
                trips_by_feed[url] = parse_trips(feed, trips_by_feed.get(url, {}))
                last_success[url] = cycle_started

            if cycle_started >= next_refresh:
                for url in GTFS_RT_URLS:
                    if url not in pending:
                        pending[url] = executor.submit(fetch_feed, url)
                next_refresh = cycle_started + refresh_interval

            if cycle_started < next_publish:
                continue
            next_publish = cycle_started + POLL_INTERVAL_SECONDS

            active_trips = {}
            for url, trips in trips_by_feed.items():
                if cycle_started - last_success[url] > FEED_MAX_AGE_SECONDS:
                    continue
                for trip_id, trip in trips.items():
                    current = active_trips.get(trip_id)
                    if current is None or trip.observed_at > current.observed_at:
                        active_trips[trip_id] = trip

            published = skipped = 0
            now_ts = time.time()
            for trip in active_trips.values():
                reading = reading_for_trip(trip, stations, now_ts)
                if reading is None:
                    skipped += 1
                    continue
                publish_reading(client, reading)
                published += 1

            logger.info("Published %d readings, skipped %d without usable stop data", published, skipped)


if __name__ == "__main__":
    mqtt_client = make_client()
    if STUB_MODE:
        run_stub_mode(mqtt_client)
    else:
        run_real_mode(mqtt_client)
