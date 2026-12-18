from concurrent.futures import Future
from types import SimpleNamespace

import pytest
from google.transit import gtfs_realtime_pb2

import poller
from poller import bearing, haversine, interpolate_position, parse_trips, reading_for_trip


@pytest.mark.parametrize(
    ("now", "expected"),
    [(100, (40, -74)), (150, (41, -72)), (200, (42, -70)),
     (50, (40, -74)), (250, (42, -70))],
)
def test_interpolate_position(now, expected):
    assert interpolate_position((40, -74), (42, -70), 100, 200, now) == expected


def test_interpolate_position_at_same_coordinates():
    assert interpolate_position((40, -74), (40, -74), 100, 200, 150) == (40, -74)


def test_interpolate_position_with_zero_travel_time():
    assert interpolate_position((40, -74), (42, -70), 100, 100, 100) == (42, -70)


def test_haversine_returns_meters():
    assert haversine((0, 0), (0, 1)) == pytest.approx(111_195, abs=1)
    assert haversine((40, -74), (40, -74)) == 0


@pytest.mark.parametrize(
    ("destination", "expected"),
    [((1, 0), 0), ((0, 1), 90), ((-1, 0), 180), ((0, -1), 270)],
)
def test_bearing(destination, expected):
    assert bearing((0, 0), destination) == pytest.approx(expected)


def make_feed(stop_id, sequence, status, timestamp, stop_time):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    vehicle = feed.entity.add(id="vehicle").vehicle
    vehicle.trip.trip_id = "train-1"
    vehicle.stop_id = stop_id
    vehicle.current_stop_sequence = sequence
    vehicle.current_status = status
    vehicle.timestamp = timestamp
    trip = feed.entity.add(id="trip-update").trip_update
    trip.trip.trip_id = "train-1"
    trip.trip.route_id = "1"
    return feed, trip.stop_time_update.add(stop_id=stop_id, stop_sequence=sequence), stop_time


def test_trip_keeps_previous_stop_after_feed_drops_it():
    status = gtfs_realtime_pb2.VehiclePosition
    first, stop, departure = make_feed("A", 1, status.STOPPED_AT, 100, 110)
    stop.departure.time = departure
    second, stop, arrival = make_feed("B", 2, status.IN_TRANSIT_TO, 120, 210)
    stop.arrival.time = arrival
    stations = {"A": (0, 0), "B": (0, 0.02)}

    previous = parse_trips(first, {})
    trip = parse_trips(second, previous)["train-1"]
    reading = reading_for_trip(trip, stations, 160)

    assert reading["vehicle_id"] == "train-1"
    assert reading["route_id"] == "1"
    assert reading["latitude"] == 0
    assert reading["longitude"] == pytest.approx(0.01)
    assert reading["speed"] == pytest.approx(22.239, abs=0.001)
    assert reading["bearing"] == pytest.approx(90)
    assert reading_for_trip(trip, stations, 185)["longitude"] == pytest.approx(0.015)


def test_trip_keeps_arrival_time_when_stopped_update_omits_it():
    status = gtfs_realtime_pb2.VehiclePosition
    feed, stop, _ = make_feed("B", 2, status.INCOMING_AT, 150, 200)
    stop.arrival.time = 200
    stops = feed.entity[1].trip_update.stop_time_update
    stops.insert(0, gtfs_realtime_pb2.TripUpdate.StopTimeUpdate(stop_id="A", stop_sequence=1))
    stops[0].departure.time = 100
    stations = {"A": (0, 0), "B": (0, 0.02)}

    incoming = parse_trips(feed, {})
    assert reading_for_trip(incoming["train-1"], stations, 175)["longitude"] == pytest.approx(0.015)

    stopped, _, _ = make_feed("B", 2, status.STOPPED_AT, 180, 200)
    trip = parse_trips(stopped, incoming)["train-1"]
    reading = reading_for_trip(trip, stations, 180)

    assert reading["longitude"] == 0.02
    assert reading["speed"] == pytest.approx(22.239, abs=0.001)
    assert reading["bearing"] == pytest.approx(90)


def test_incomplete_vehicle_is_skipped():
    status = gtfs_realtime_pb2.VehiclePosition
    feed, _, _ = make_feed("A", 1, status.STOPPED_AT, 100, 110)
    feed.entity[0].vehicle.ClearField("timestamp")
    assert parse_trips(feed, {}) == {}


def test_publish_ticks_use_cached_trip_between_refreshes(monkeypatch):
    status = gtfs_realtime_pb2.VehiclePosition
    feed, stop, _ = make_feed("B", 2, status.IN_TRANSIT_TO, 100, 120)
    stop.arrival.time = 120
    stops = feed.entity[1].trip_update.stop_time_update
    stops.insert(0, gtfs_realtime_pb2.TripUpdate.StopTimeUpdate(stop_id="A", stop_sequence=1))
    stops[0].departure.time = 100
    now = 100
    refreshes = []
    published = []

    def clock():
        return now

    def sleep(seconds):
        nonlocal now
        now += seconds
        if now > 115:
            raise StopIteration

    def fetch(url):
        refreshes.append((now, url))
        return feed

    class ImmediateExecutor:
        def __init__(self, max_workers):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def submit(self, function, url):
            future = Future()
            future.set_result(function(url))
            return future

    monkeypatch.setattr(poller, "time", SimpleNamespace(time=clock, monotonic=clock, sleep=sleep))
    monkeypatch.setattr(poller, "ThreadPoolExecutor", ImmediateExecutor)
    monkeypatch.setattr(poller, "GTFS_RT_URLS", ["feed"])
    monkeypatch.setattr(poller, "POLL_INTERVAL_SECONDS", 5)
    monkeypatch.setattr(poller, "FEED_REFRESH_SECONDS", 7)
    monkeypatch.setattr(poller, "fetch_feed", fetch)
    monkeypatch.setattr(poller, "load_station_coordinates", lambda: {"A": (0, 0), "B": (0, 0.02)})
    monkeypatch.setattr(poller, "publish_reading", lambda client, reading: published.append((now, reading)))

    with pytest.raises(StopIteration):
        poller.run_real_mode(None)

    assert refreshes == [(100, "feed"), (107, "feed"), (114, "feed")]
    assert [when for when, _ in published] == [105, 110, 115]
    assert [reading["longitude"] for _, reading in published] == pytest.approx([0.005, 0.01, 0.015])
