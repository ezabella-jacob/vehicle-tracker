import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier
from unittest.mock import AsyncMock, Mock, call

import httpx
import pytest

from app import main
from app.latest import LatestCache


@pytest.fixture
def reading():
    now = datetime.now(timezone.utc)

    def make(vehicle_id, route_id="A", age_seconds=0):
        return {
            "vehicle_id": vehicle_id,
            "route_id": route_id,
            "latitude": 40.75,
            "longitude": -73.99,
            "speed": 10.0,
            "bearing": 90.0,
            "status": "IN_TRANSIT_TO",
            "time": now - timedelta(seconds=age_seconds),
        }

    return make


def test_update_replaces_older_reading(reading):
    cache = LatestCache()
    older = reading("1", age_seconds=20)
    newer = reading("1", route_id="B")
    cache.update(older)
    cache.update(newer)
    cache.update(older)

    assert cache.positions(None, 60) == [newer]


def test_positions_filters_by_latest_route(reading):
    cache = LatestCache()
    on_route = reading("2", route_id="A")
    cache.seed([reading("1", route_id="A", age_seconds=20), on_route])
    cache.update(reading("1", route_id="B"))

    assert cache.positions("A", 60) == [on_route]
    assert cache.positions("C", 60) == []


def test_positions_filters_by_age_without_evicting(reading):
    cache = LatestCache()
    old = reading("1", age_seconds=120)
    recent = reading("2")
    cache.seed([recent, old])

    assert cache.positions(None, 60) == [recent]
    assert cache.positions(None, 240) == [old, recent]


def test_prune_removes_old_positions():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    cache = LatestCache()
    cache.seed([
        {"vehicle_id": "stale", "time": now - timedelta(seconds=301)},
        {"vehicle_id": "fresh", "time": now - timedelta(seconds=299)},
    ])

    assert cache.prune(300, now=now) == 1
    assert cache.size() == 1
    assert cache.prune(300, now=now) == 0
    assert cache.prune(300, now=now + timedelta(seconds=2)) == 1
    assert cache.size() == 0


@pytest.mark.asyncio
async def test_prune_loop_retries_after_error(monkeypatch, caplog):
    sleep = AsyncMock(side_effect=[None, None, asyncio.CancelledError()])
    prune = Mock(side_effect=[RuntimeError("prune failed"), 2])
    increment = Mock()
    monkeypatch.setattr(main.asyncio, "sleep", sleep)
    monkeypatch.setattr(main.latest_cache, "prune", prune)
    monkeypatch.setattr(main.metrics, "increment", increment)
    monkeypatch.setattr(main, "LATEST_MAX_AGE_SECONDS", 300)
    monkeypatch.setattr(main, "RETENTION_HOURS", 168)

    with pytest.raises(asyncio.CancelledError):
        await main._latest_prune_loop()

    assert sleep.await_args_list == [call(60)] * 3
    assert prune.call_args_list == [call(300), call(300)]
    increment.assert_called_once_with(latest_cache_pruned_total=2)
    assert "Failed to prune latest positions cache" in caplog.text


def test_concurrent_updates_keep_all_vehicles(reading):
    cache = LatestCache()
    workers = 8
    vehicles_per_worker = 100
    start = Barrier(workers, timeout=5)

    def update(worker):
        start.wait()
        for vehicle in range(vehicles_per_worker):
            cache.update(reading(f"{worker}-{vehicle}"))

    with ThreadPoolExecutor(max_workers=workers) as executor:
        list(executor.map(update, range(workers)))

    assert {row["vehicle_id"] for row in cache.positions(None, 60)} == {
        f"{worker}-{vehicle}"
        for worker in range(workers)
        for vehicle in range(vehicles_per_worker)
    }


@pytest.mark.asyncio
async def test_latest_endpoint_preserves_reading_json(monkeypatch, reading):
    monkeypatch.setattr(main, "latest_cache", LatestCache())
    monkeypatch.setattr(main, "_main_loop", None)
    row = reading("1")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=main.app), base_url="http://test",
    ) as client:
        empty = await client.get("/api/vehicles/latest")
        main._on_reading(row)
        response = await client.get("/api/vehicles/latest?route_id=A&max_age_seconds=60")
        metrics = await client.get("/metrics")

    assert empty.status_code == response.status_code == 200
    assert empty.json() == []
    assert response.json() == [{**row, "time": row["time"].isoformat()}]
    assert metrics.status_code == 200
    assert "# TYPE latest_cache_pruned_total counter\nlatest_cache_pruned_total " in metrics.text
    assert "# TYPE latest_cache_size gauge\nlatest_cache_size 1\n" in metrics.text
