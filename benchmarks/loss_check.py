import argparse
import asyncio

from common import add_log_argument, database_url, positive_seconds, read_send_log, run_cli


def add_settle_argument(parser):
    parser.add_argument(
        "--settle", type=positive_seconds, default=5.0,
        help="Seconds to allow pending readings to flush before counting",
    )


async def check_database():
    import asyncpg

    connection = await asyncpg.connect(database_url(), timeout=10, command_timeout=30)
    try:
        await connection.fetchval("SELECT 1 FROM vehicle_positions LIMIT 1")
    finally:
        await connection.close()


async def check_loss(args):
    import asyncpg

    url = database_url()
    ids = list(read_send_log(args.send_log))
    await asyncio.sleep(args.settle)
    connection = await asyncpg.connect(url, timeout=10, command_timeout=30)
    try:
        stored = 0
        stored_rows = 0
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            for offset in range(0, len(ids), 10_000):
                counts = await connection.fetchrow(
                    """
                    SELECT count(*) AS rows, count(DISTINCT vehicle_id) AS matched
                    FROM vehicle_positions
                    WHERE vehicle_id = ANY($1::text[])
                    """,
                    ids[offset:offset + 10_000],
                )
                stored += counts["matched"]
                stored_rows += counts["rows"]
    finally:
        await connection.close()

    lost = len(ids) - stored
    return {
        "Sent": len(ids),
        "Stored (unique readings)": stored,
        "Stored rows": stored_rows,
        "Rows lost": lost,
        "Loss (%)": f"{100 * lost / len(ids):.3f}",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compare a send log with persisted benchmark readings.")
    add_log_argument(parser)
    add_settle_argument(parser)
    run_cli("DATABASE LOSS", parser, lambda args: asyncio.run(check_loss(args)))
