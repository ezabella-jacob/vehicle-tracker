import argparse
import asyncio
import json
import time
from contextlib import AsyncExitStack

from common import percentiles_ms, positive_int, positive_seconds, read_send_log, run_cli
from load_test import add_load_arguments, run_load


async def receive(socket, readings):
    while True:
        message = await socket.recv()
        received_ns = time.perf_counter_ns()
        vehicle_id = json.loads(message)["vehicle_id"]
        if vehicle_id.startswith("bench_"):
            readings.append((vehicle_id, received_ns))


async def benchmark(args):
    from websockets import connect

    readings = [[] for _ in range(args.clients)]
    tasks = []
    async with AsyncExitStack() as stack:
        try:
            for client_readings in readings:
                socket = await stack.enter_async_context(connect(args.url, open_timeout=10))
                tasks.append(asyncio.create_task(receive(socket, client_readings)))
            load = await asyncio.to_thread(run_load, args)
            await asyncio.sleep(args.grace)
        finally:
            for task in tasks:
                task.cancel()
            receiver_results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in receiver_results:
            if isinstance(result, Exception):
                raise result

    sends = read_send_log(args.send_log)
    latencies = []
    results = dict(load)
    for index, client_readings in enumerate(readings, 1):
        samples = [
            (received_ns - sends[vehicle_id]) / 1_000_000
            for vehicle_id, received_ns in client_readings
            if vehicle_id in sends
        ]
        results[f"Client {index} messages received"] = len(samples)
        latencies.extend(samples)
    results.update(percentiles_ms(latencies))
    results["Max (ms)"] = f"{max(latencies):.3f}" if latencies else "n/a"
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Measure WebSocket latency during an MQTT load run.")
    add_load_arguments(parser)
    parser.add_argument("--clients", type=positive_int, required=True)
    parser.add_argument("--url", default="ws://localhost:8000/ws/live")
    parser.add_argument("--grace", type=positive_seconds, default=2.0, help="Receive seconds after load")
    run_cli("WEBSOCKET LATENCY", parser, lambda args: asyncio.run(benchmark(args)))
