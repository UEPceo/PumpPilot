"""Apply ordered PostgreSQL migrations exactly once."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

import asyncpg


async def main() -> None:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    root = Path(__file__).with_name("migrations")
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, command_timeout=30)
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT pg_advisory_lock($1)", 731984205)
            try:
                await conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
            """)
                for path in sorted(root.glob("*.sql")):
                    async with conn.transaction():
                        exists = await conn.fetchval(
                            "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)",
                            path.name,
                        )
                        if exists:
                            continue
                        await conn.execute(path.read_text(encoding="utf-8"))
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
