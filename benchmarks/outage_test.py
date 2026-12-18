import argparse
import asyncio
import json
import shutil
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import urlopen

from common import positive_seconds, read_send_log, run_cli
from load_test import add_load_arguments, run_load
from loss_check import add_settle_argument, check_database, check_loss

REPO_ROOT = Path(__file__).resolve().parents[1]


def compose(executable, command):
    result = subprocess.run(
        [executable, command, "timescaledb"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if result.returncode:
        detail = (result.stderr or result.stdout).strip()
        raise RuntimeError(f"docker-compose {command} timescaledb failed: {detail}")


def database_is_healthy(url, timeout):
    with urlopen(url, timeout=timeout) as response:
        return json.load(response).get("db") == "ok"


def wait_for_recovery(url, started, timeout):
    deadline = started + timeout
    while (remaining := deadline - time.perf_counter()) > 0:
        try:
            if database_is_healthy(url, timeout=min(remaining, 2)):
                return time.perf_counter() - started
        except OSError:
            pass
        time.sleep(min(remaining, 0.25))
    raise TimeoutError(f"Database did not report db ok at {url} within {timeout:g} seconds")


def benchmark(args):
    executable = shutil.which("docker-compose")
    if executable is None:
        raise RuntimeError("docker-compose is required on PATH")
    if args.duration <= args.downtime:
        raise ValueError("--duration must be longer than --downtime")
    url = args.base_url.rstrip("/") + "/api/health"
    if not database_is_healthy(url, timeout=5):
        raise RuntimeError(f"Database must report db ok at {url} before the outage")
    asyncio.run(check_database())

    first_send = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as executor:
        load = executor.submit(run_load, args, first_send)
        while not first_send.wait(timeout=0.05):
            if load.done():
                load.result()
        if load.done():
            load.result()
            raise RuntimeError("The load run ended before the database outage started")
        try:
            compose(executable, "stop")
            down_ns = time.perf_counter_ns()
            time.sleep(args.downtime)
        finally:
            restart_ns = time.perf_counter_ns()
            restart_started = time.perf_counter()
            compose(executable, "start")
        recovery = wait_for_recovery(url, restart_started, args.recovery_timeout)
        load_results = load.result()

    if not any(down_ns <= sent_ns < restart_ns for sent_ns in read_send_log(args.send_log).values()):
        raise RuntimeError("The load run sent no readings while TimescaleDB was stopped")
    return {
        **load_results,
        **asyncio.run(check_loss(args)),
        "Recovery time (s)": f"{recovery:.3f}",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Measure database recovery and reading loss during an outage.")
    add_load_arguments(parser)
    add_settle_argument(parser)
    parser.add_argument("--downtime", type=positive_seconds, required=True)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--recovery-timeout", type=positive_seconds, default=60.0)
    run_cli("TIMESCALEDB OUTAGE", parser, benchmark)
