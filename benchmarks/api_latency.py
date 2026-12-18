import argparse
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote
from urllib.request import urlopen

from common import percentiles_ms, positive_int, positive_seconds, run_cli


def request_ms(url, timeout):
    started = time.perf_counter()
    with urlopen(url, timeout=timeout) as response:
        response.read()
    return (time.perf_counter() - started) * 1000


def benchmark(args):
    base_url = args.base_url.rstrip("/")
    vehicle_id = quote(args.vehicle_id, safe="")
    results = {"Requests per endpoint": args.requests, "Parallel requests": args.parallel}
    with ThreadPoolExecutor(max_workers=args.parallel) as executor:
        for path in ("/api/vehicles/latest", f"/api/vehicles/{vehicle_id}/history"):
            url = base_url + path
            samples = list(executor.map(lambda _: request_ms(url, args.timeout), range(args.requests)))
            for percentile, value in percentiles_ms(samples).items():
                results[f"{path} {percentile}"] = value
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Measure latest and history API response latency.")
    parser.add_argument("--vehicle-id", required=True)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--requests", type=positive_int, default=200)
    parser.add_argument("--parallel", type=positive_int, default=10)
    parser.add_argument("--timeout", type=positive_seconds, default=10.0)
    run_cli("REST API LATENCY", parser, benchmark)
