from threading import Lock

_lock = Lock()
_counters = {
    "readings_received_total": 0,
    "readings_dropped_total": 0,
    "rows_inserted_total": 0,
    "flush_failures_total": 0,
    "latest_cache_pruned_total": 0,
    "flush_duration_seconds_sum": 0.0,
    "flush_duration_seconds_count": 0,
}


def increment(**increments: int | float) -> None:
    with _lock:
        for name, amount in increments.items():
            _counters[name] += amount


def render(buffer_size: int, ws_clients: int, latest_cache_size: int) -> str:
    with _lock:
        counters = _counters.copy()

    lines = []
    for name in (
        "readings_received_total",
        "readings_dropped_total",
        "rows_inserted_total",
        "flush_failures_total",
        "latest_cache_pruned_total",
    ):
        lines.extend((f"# TYPE {name} counter", f"{name} {counters[name]}"))

    lines.append("# TYPE flush_duration_seconds summary")
    for suffix in ("sum", "count"):
        name = f"flush_duration_seconds_{suffix}"
        lines.append(f"{name} {counters[name]}")

    for name, value in (
        ("buffer_size", buffer_size),
        ("ws_clients", ws_clients),
        ("latest_cache_size", latest_cache_size),
    ):
        lines.extend((f"# TYPE {name} gauge", f"{name} {value}"))

    return "\n".join(lines) + "\n"
