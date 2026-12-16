"""Apply ordered PostgreSQL migrations exactly once."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

import asyncpg

from .database_url_guard import validated_database_url


# CREATE INDEX CONCURRENTLY cannot run inside a transaction. Map each such
# migration to the index name it must leave valid. A previous attempt may have
# been killed mid-build and left an invalid index of that same name.
CONCURRENT_INDEX_MIGRATIONS = {
    "052_retry_queue_fairness_index.sql": "idx_collector_raw_retry_fair",
    "058_raw_notification_received_at_index.sql": "idx_collector_raw_received_at",
    "059_decoded_events_observed_at_index.sql": "idx_collector_decoded_events_observed_at",
    "067_market_snapshot_ohlcv_lookup_index.sql": "idx_market_snapshots_ohlcv_lookup",
    "080_pump_trade_event_confirmed_feed_index.sql": "idx_pump_trade_events_confirmed_feed",
    "081_pump_trade_event_unindexed_feed_index.sql": "idx_pump_trade_events_unindexed_feed",
    "083_raw_status_received_index.sql": "idx_collector_raw_status_received",
}
REQUIRED_SCHEMA_COLUMNS = (
    ("collector_jupiter_route_quotes", "buy_transaction_sha256"),
    ("collector_jupiter_route_quotes", "sell_transaction_sha256"),
    ("paper_calibration_mode", "enabled"),
    ("paper_decisions", "calibration_mode"),
    ("paper_positions", "calibration_mode"),
    ("paper_strategy_observations", "calibration_mode"),
)


def concurrent_index_name(migration_name: str) -> str | None:
    return CONCURRENT_INDEX_MIGRATIONS.get(migration_name)


async def apply_concurrent_index(
    conn: asyncpg.Connection, sql: str, index_name: str,
) -> None:
    """Build one large index without blocking collector writes.

    If a previous attempt was interrupted, PostgreSQL may leave an invalid
    index with the target name; remove only that invalid index before retrying.
    """
    if not index_name.isidentifier():
        raise RuntimeError("concurrent_index_name_rejected")
    index_state = await conn.fetchrow(
        """
        SELECT index_row.indisvalid AS is_valid
        FROM pg_class AS index_class
        JOIN pg_namespace AS index_schema ON index_schema.oid = index_class.relnamespace
        JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
        WHERE index_schema.nspname = current_schema()
          AND index_class.relname = $1
        """,
        index_name,
    )

    # Ordinary migrations stay on a 30-second budget. These indexes scan the
    # large raw and decoded tables and need a separate server-side limit.
    await conn.execute("SET statement_timeout = '30min'")
    try:
        if index_state is not None and not index_state["is_valid"]:
            await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index_name}")
        print(f"building {index_name}; large tables can take several minutes", flush=True)
        await conn.execute(sql)
    finally:
        await conn.execute("SET statement_timeout = '30s'")

    is_valid = await conn.fetchval(
        """
        SELECT index_row.indisvalid
        FROM pg_class AS index_class
        JOIN pg_namespace AS index_schema ON index_schema.oid = index_class.relnamespace
        JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
        WHERE index_schema.nspname = current_schema()
          AND index_class.relname = $1
        """,
        index_name,
    )
    if not is_valid:
        raise RuntimeError(f"{index_name} was not created as a valid index")


async def assert_required_schema(conn: asyncpg.Connection) -> None:
    """Fail closed when code-required columns are absent after migrations."""
    missing = []
    for table_name, column_name in REQUIRED_SCHEMA_COLUMNS:
        exists = await conn.fetchval(
            """SELECT EXISTS(
                 SELECT 1 FROM information_schema.columns
                 WHERE table_schema=current_schema()
                   AND table_name=$1 AND column_name=$2
               )""",
            table_name, column_name,
        )
        if not exists:
            missing.append(f"{table_name}.{column_name}")
    if missing:
        raise RuntimeError("schema_missing_required_columns:" + ",".join(missing))


async def main() -> None:
    database_url = validated_database_url(os.getenv("DATABASE_URL", ""))
    root = Path(__file__).with_name("migrations")
    # PostgreSQL statement_timeout below bounds ordinary SQL. The asyncpg
    # client timeout is disabled so a concurrent index can use its 30-minute
    # server-side limit without being cut off at 30 seconds.
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, command_timeout=None)
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT pg_advisory_lock($1)", 731984205)
            try:
                await conn.execute("SET statement_timeout = '30s'")
                await conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
            """)
                for path in sorted(root.glob("*.sql")):
                    exists = await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)",
                        path.name,
                    )
                    if exists:
                        continue

                    sql = path.read_text(encoding="utf-8")
                    index_name = concurrent_index_name(path.name)
                    if index_name is not None:
                        await apply_concurrent_index(conn, sql, index_name)
                        await conn.execute(
                            "INSERT INTO schema_migrations(version) VALUES($1)", path.name
                        )
                    else:
                        async with conn.transaction():
                            await conn.execute(sql)
                            await conn.execute(
                                "INSERT INTO schema_migrations(version) VALUES($1)", path.name
                            )
                    print(f"applied {path.name}", flush=True)
                for migration_name, index_name in CONCURRENT_INDEX_MIGRATIONS.items():
                    recorded = await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)",
                        migration_name,
                    )
                    valid = await conn.fetchval(
                        """
                        SELECT index_row.indisvalid
                        FROM pg_class AS index_class
                        JOIN pg_namespace AS index_schema
                          ON index_schema.oid = index_class.relnamespace
                        JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
                        WHERE index_schema.nspname = current_schema()
                          AND index_class.relname = $1
                        """,
                        index_name,
                    )
                    if recorded and valid:
                        continue
                    sql = (root / migration_name).read_text(encoding="utf-8")
                    await apply_concurrent_index(conn, sql, index_name)
                    if not recorded:
                        await conn.execute(
                            "INSERT INTO schema_migrations(version) VALUES($1) ON CONFLICT DO NOTHING",
                            migration_name,
                        )
                await assert_required_schema(conn)
            finally:
                await conn.fetchval("SELECT pg_advisory_unlock($1)", 731984205)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
