import asyncio
from collections import deque
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app import main, mqtt_client


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["error", "timeout"])
async def test_broadcast_removes_failed_client(monkeypatch, failure):
    monkeypatch.setattr(main, "WS_SEND_TIMEOUT", 0.02)
    slow_finished = asyncio.Event()

    async def fail_send(message):
        if failure == "error":
            raise RuntimeError("send failed")
        try:
            await asyncio.Event().wait()
        finally:
            slow_finished.set()

    async def receive(message):
        assert not slow_finished.is_set()

    failing = SimpleNamespace(send_json=AsyncMock(side_effect=fail_send))
    healthy = SimpleNamespace(send_json=AsyncMock(side_effect=receive))
    manager = main.ConnectionManager()
    manager.active.extend([failing, healthy])
    message = {"vehicle_id": "12"}

    await manager.broadcast(message)

    failing.send_json.assert_awaited_once_with(message)
    healthy.send_json.assert_awaited_once_with(message)
    assert manager.active == [healthy]
    if failure == "timeout":
        assert slow_finished.is_set()


@pytest.mark.asyncio
async def test_flush_requeues_only_unsent_rows(monkeypatch):
    rows = [{"vehicle_id": str(i)} for i in range(5)]
    buffer = deque(rows, maxlen=10)
    monkeypatch.setattr(mqtt_client, "_buffer", buffer)
    monkeypatch.setattr(main, "BATCH_MAX_SIZE", 2)
    insert_batch = AsyncMock(side_effect=[None, RuntimeError("insert failed"), None, None])
    monkeypatch.setattr(main.db, "insert_batch", insert_batch)

    await main._flush_buffer()
    assert list(buffer) == rows[2:]

    await main._flush_buffer()
    assert list(buffer) == []
    assert [call.args[0] for call in insert_batch.await_args_list] == [
        rows[:2], rows[2:4], rows[2:4], rows[4:],
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("db_ok", [True, False])
async def test_health_checks_database(monkeypatch, db_ok):
    fetchval = AsyncMock(return_value=1, side_effect=None if db_ok else RuntimeError("DB unavailable"))
    monkeypatch.setattr(main.db, "get_pool", lambda: SimpleNamespace(fetchval=fetchval))
    monkeypatch.setattr(mqtt_client, "connected", True)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=main.app), base_url="http://test",
    ) as client:
        response = await client.get("/api/health")

    fetchval.assert_awaited_once_with("SELECT 1")
    assert response.status_code == (200 if db_ok else 503)
    assert response.json() == {
        "status": "ok" if db_ok else "degraded",
        "db": "ok" if db_ok else "error",
        "mqtt_connected": True,
        "buffer_size": 0,
        "ws_clients": 0,
    }
