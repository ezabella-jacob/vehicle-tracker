import argparse
import csv
import math
import os
import sys
from pathlib import Path


def positive_int(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def positive_seconds(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("must be positive and finite")
    return number


def add_log_argument(parser):
    parser.add_argument("--send-log", type=Path, required=True, help="CSV file with send times")


def database_url():
    return os.getenv("DATABASE_URL", "postgresql://vt_user:vt_password@localhost:5433/vehicle_tracker")


def read_send_log(path):
    with path.open(newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames != ["vehicle_id", "sent_ns"]:
            raise ValueError(f"Invalid send log header in {path}")
        sends = {}
        for row in reader:
            vehicle_id = row["vehicle_id"]
            if not vehicle_id.startswith("bench_") or vehicle_id in sends:
                raise ValueError(f"Invalid or duplicate benchmark ID in {path}: {vehicle_id}")
            sends[vehicle_id] = int(row["sent_ns"])
    if not sends:
        raise ValueError(f"No readings in {path}")
    return sends


def percentiles_ms(samples):
    ordered = sorted(samples)
    return {
        f"p{p} (ms)": f"{ordered[math.ceil(len(ordered) * p / 100) - 1]:.3f}"
        if ordered else "n/a"
        for p in (50, 95, 99)
    }


def run_cli(name, parser, benchmark):
    args = parser.parse_args()
    status = 0
    try:
        results = benchmark(args)
    except (Exception, KeyboardInterrupt) as exc:
        results = {"Error": str(exc) or type(exc).__name__}
        status = 1
    print(f"=== {name} RESULTS ===")
    for label, value in results.items():
        print(f"{label}: {value}")
    print(f"=== END {name} RESULTS ===")
    sys.exit(status)
