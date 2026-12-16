import logging
from datetime import timedelta

import asyncpg
from app.config import DATABASE_URL, LATEST_MAX_AGE_SECONDS

logger = logging.getLogger(__name__)
_pool: asyncpg.Pool | None = None


async def init_db_pool() -> asyncpg.Pool:
    global _pool
    _pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)
    await _create_schema(_pool)
    return _pool


async def close_db_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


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
                    if_not_exists => TRUE,
                    migrate_data => TRUE
                );
                """
            )
            logger.info("TimescaleDB hypertable enabled")
        except Exception as exc:
            logger.warning("Could not enable TimescaleDB hypertable, using plain table: %s", exc)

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


async def delete_older_than(hours: int) -> None:
    await get_pool().execute(
        "DELETE FROM vehicle_positions WHERE time < NOW() - $1::interval",
        timedelta(hours=hours),
    )


async def get_latest_positions(
    route_id: str | None = None,
    max_age_seconds: int = LATEST_MAX_AGE_SECONDS,
) -> list[dict]:
    pool = get_pool()
    async with pool.acquire() as conn:
        records = await conn.fetch(
            """
            SELECT *
            FROM (
                SELECT DISTINCT ON (vehicle_id)
                    vehicle_id, route_id, latitude, longitude, speed, bearing, status, time
                FROM vehicle_positions
                WHERE time > NOW() - $1::interval
                ORDER BY vehicle_id, time DESC
            ) AS latest
            WHERE $2::text IS NULL OR route_id = $2
            ORDER BY vehicle_id
            """,
            timedelta(seconds=max_age_seconds), route_id,
        )
        return [dict(r) for r in records]


async def get_history(vehicle_id: str, start, end, limit: int = 5000) -> list[dict]:
    pool = get_pool()
    async with pool.acquire() as conn:
        records = await conn.fetch(
            """
            SELECT *
            FROM (
                SELECT time, vehicle_id, route_id, latitude, longitude, speed, bearing, status
                FROM vehicle_positions
                WHERE vehicle_id = $1 AND time BETWEEN $2 AND $3
                ORDER BY time DESC
                LIMIT $4
            ) AS newest
            ORDER BY time ASC
            """,
            vehicle_id, start, end, limit,
        )
        return [dict(r) for r in records]


async def get_routes() -> list[str]:
    records = await get_pool().fetch(
        """
        SELECT DISTINCT route_id
        FROM vehicle_positions
        WHERE time > NOW() - $1::interval AND route_id IS NOT NULL
        ORDER BY route_id
        """,
        timedelta(seconds=LATEST_MAX_AGE_SECONDS),
    )
    return [record["route_id"] for record in records]
