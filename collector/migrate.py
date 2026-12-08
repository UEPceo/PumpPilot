"""Apply ordered PostgreSQL migrations exactly once."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

import asyncpg


RETRY_INDEX_MIGRATION = "052_retry_queue_fairness_index.sql"
RETRY_INDEX_NAME = "idx_collector_raw_retry_fair"


async def apply_retry_index_concurrently(conn: asyncpg.Connection, sql: str) -> None:
    """Build the large retry index without blocking collector writes.

    CREATE INDEX CONCURRENTLY cannot run inside a transaction. If a previous
    attempt was interrupted, PostgreSQL may leave an invalid index with the
    target name; remove only that invalid index before retrying.
    """
    index_state = await conn.fetchrow(
        """
        SELECT index_row.indisvalid AS is_valid
        FROM pg_class AS index_class
        JOIN pg_namespace AS index_schema ON index_schema.oid = index_class.relnamespace
        JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
        WHERE index_schema.nspname = current_schema()
          AND index_class.relname = $1
        """,
        RETRY_INDEX_NAME,
    )

    # Keep a server-side safety limit while allowing this large concurrent
    # index build more time than the ordinary 30-second migration budget.
    await conn.execute("SET statement_timeout = '15min'")
    try:
        if index_state is not None and not index_state["is_valid"]:
            await conn.execute(
                f"DROP INDEX CONCURRENTLY IF EXISTS {RETRY_INDEX_NAME}"
            )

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
        RETRY_INDEX_NAME,
    )
    if not is_valid:
        raise RuntimeError(f"{RETRY_INDEX_NAME} was not created as a valid index")


async def main() -> None:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    root = Path(__file__).with_name("migrations")
    # PostgreSQL statement_timeout below bounds ordinary SQL. The asyncpg
    # client timeout is disabled so the concurrent index can use its 15m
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
                    if path.name == RETRY_INDEX_MIGRATION:
                        await apply_retry_index_concurrently(conn, sql)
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
            finally:
                await conn.fetchval("SELECT pg_advisory_unlock($1)", 731984205)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
