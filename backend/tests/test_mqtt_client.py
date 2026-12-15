import json
import logging
from collections import deque
from types import SimpleNamespace

import pytest

from app import mqtt_client


def test_parse_reading():
    raw = b'{"vehicle_id": 12, "route_id": "A", "latitude": "-90", "longitude": 180}'

    assert mqtt_client.parse_reading(raw) == {
        "vehicle_id": "12",
        "route_id": "A",
        "latitude": -90.0,
        "longitude": 180.0,
        "speed": None,
        "bearing": None,
        "status": None,
    }


@pytest.mark.parametrize(
    "raw",
    [
        b'{"vehicle_id": "12", "longitude": 10}',
        b'{"vehicle_id": "12", "latitude": -90.1, "longitude": 10}',
        b'{"vehicle_id": "12", "latitude": 90.1, "longitude": 10}',
        b'{"vehicle_id": "12", "latitude": 10, "longitude": -180.1}',
        b'{"vehicle_id": "12", "latitude": 10, "longitude": 180.1}',
        b'{"vehicle_id": "12", "latitude": null, "longitude": 10}',
        b'{"vehicle_id": "12", "latitude": "NaN", "longitude": 10}',
        b"{",
    ],
)
def test_parse_reading_rejects_bad_input(raw):
    with pytest.raises(ValueError):
        mqtt_client.parse_reading(raw)


@pytest.fixture
def buffer(monkeypatch):
    readings = deque(maxlen=3)
    monkeypatch.setattr(mqtt_client, "_buffer", readings)
    monkeypatch.setattr(mqtt_client, "_on_reading_callbacks", [])
    return readings


def test_drain_and_requeue(buffer):
    first, second, third = ({"vehicle_id": str(i)} for i in range(3))
    buffer.extend([first, second])

    drained = mqtt_client.drain_buffer()
    assert drained == [first, second]
    assert mqtt_client.drain_buffer() == []

    buffer.append(third)
    mqtt_client.requeue(drained)
    assert mqtt_client.drain_buffer() == [first, second, third]


def test_full_buffer_drops_oldest_reading(buffer, caplog):
    with caplog.at_level(logging.WARNING, logger=mqtt_client.__name__):
        for vehicle_id in range(4):
            payload = json.dumps({
                "vehicle_id": vehicle_id, "latitude": 40, "longitude": -74,
            }).encode()
            message = SimpleNamespace(payload=payload, topic="vehicles/test/position")
            mqtt_client._on_message(None, None, message)

    assert [row["vehicle_id"] for row in mqtt_client.drain_buffer()] == ["1", "2", "3"]
    assert "dropped 1 reading" in caplog.text
