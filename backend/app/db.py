import asyncpg
from app.config import DATABASE_URL

_pool: asyncpg.Pool | None = None


async def init_db_pool() -> asyncpg.Pool:
    global _pool
    _pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)
    await _create_schema(_pool)
    return _pool


def get_pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("DB pool not initialized yet — call init_db_pool() first")
    return _pool


async def _create_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS vehicle_positions (
                time        TIMESTAMPTZ NOT NULL,
                vehicle_id  TEXT NOT NULL,
                route_id    TEXT,
                latitude    DOUBLE PRECISION NOT NULL,
                longitude   DOUBLE PRECISION NOT NULL,
                speed       DOUBLE PRECISION,
                bearing     DOUBLE PRECISION,
                status      TEXT
            );
            """
        )

        # Try to turn it into a TimescaleDB hypertable, if the extension is
        # available. Managed Postgres providers (like Neon's free tier)
        # often don't support this extension — in that case we just fall
        # back to a plain table. Everything still works correctly; you
        # just lose TimescaleDB's automatic time-based partitioning, which
        # only matters at a much larger data scale than this project hits.
        try:
            await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")
            await conn.execute(
                """
                SELECT create_hypertable(
                    'vehicle_positions', 'time',
                    if_not_exists => TRUE
                );
                """
            )
            print("[db] TimescaleDB hypertable enabled")
        except Exception as e:
            print(f"[db] TimescaleDB extension not available, using plain table: {e}")

        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_vehicle_positions_vehicle_id "
            "ON vehicle_positions (vehicle_id, time DESC);"
        )


async def insert_batch(rows: list[dict]) -> None:
    """rows: list of dicts with keys time, vehicle_id, route_id, latitude,
    longitude, speed, bearing, status"""
    if not rows:
        return
    pool = get_pool()
    async with pool.acquire() as conn:
        await conn.executemany(
            """
            INSERT INTO vehicle_positions
                (time, vehicle_id, route_id, latitude, longitude, speed, bearing, status)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            """,
            [
                (
                    r["time"],
                    r["vehicle_id"],
                    r.get("route_id"),
                    r["latitude"],
                    r["longitude"],
                    r.get("speed"),
                    r.get("bearing"),
                    r.get("status"),
                )
                for r in rows
            ],
        )


async def get_latest_positions() -> list[dict]:
    pool = get_pool()
    async with pool.acquire() as conn:
        records = await conn.fetch(
            """
            SELECT DISTINCT ON (vehicle_id)
                vehicle_id, route_id, latitude, longitude, speed, bearing, status, time
            FROM vehicle_positions
            WHERE time > NOW() - INTERVAL '5 minutes'
            ORDER BY vehicle_id, time DESC
            """
        )
        return [dict(r) for r in records]


async def get_history(vehicle_id: str, start, end) -> list[dict]:
    pool = get_pool()
    async with pool.acquire() as conn:
        records = await conn.fetch(
            """
            SELECT time, vehicle_id, route_id, latitude, longitude, speed, bearing, status
            FROM vehicle_positions
            WHERE vehicle_id = $1 AND time BETWEEN $2 AND $3
            ORDER BY time ASC
            """,
            vehicle_id, start, end,
        )
        return [dict(r) for r in records]