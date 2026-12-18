import argparse
import asyncio

from common import database_url, run_cli


async def benchmark():
    import asyncpg

    connection = await asyncpg.connect(database_url(), timeout=10, command_timeout=30)
    try:
        command = await connection.execute(
            "DELETE FROM vehicle_positions WHERE starts_with(vehicle_id, $1)", "bench_",
        )
    finally:
        await connection.close()
    return {"Rows deleted": int(command.split()[-1])}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Delete rows whose vehicle ID starts with bench_.")
    run_cli("BENCHMARK CLEANUP", parser, lambda args: asyncio.run(benchmark()))
