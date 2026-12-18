from datetime import datetime, timedelta, timezone
from threading import Lock


class LatestCache:
    def __init__(self):
        self._readings: dict[str, dict] = {}
        self._lock = Lock()

    def seed(self, readings: list[dict]) -> None:
        with self._lock:
            self._readings = {reading["vehicle_id"]: reading for reading in readings}

    def update(self, reading: dict) -> None:
        vehicle_id = reading["vehicle_id"]
        with self._lock:
            previous = self._readings.get(vehicle_id)
            if previous is None or reading["time"] > previous["time"]:
                self._readings[vehicle_id] = reading

    def positions(self, route_id: str | None, max_age_seconds: int) -> list[dict]:
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=max_age_seconds)
        with self._lock:
            readings = list(self._readings.values())
        return sorted(
            (
                reading for reading in readings
                if reading["time"] > cutoff
                and (route_id is None or reading["route_id"] == route_id)
            ),
            key=lambda reading: reading["vehicle_id"],
        )

    def size(self) -> int:
        with self._lock:
            return len(self._readings)

    def prune(self, max_age_seconds: int, *, now: datetime | None = None) -> int:
        if now is None:
            now = datetime.now(timezone.utc)
        cutoff = now - timedelta(seconds=max_age_seconds)
        with self._lock:
            expired = [
                vehicle_id for vehicle_id, reading in self._readings.items()
                if reading["time"] <= cutoff
            ]
            for vehicle_id in expired:
                del self._readings[vehicle_id]
            return len(expired)
