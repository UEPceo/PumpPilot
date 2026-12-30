"""Bounded, read-only host-supervisor snapshot for monitor event production."""
from __future__ import annotations

import asyncio
import json
import os
import sys

import asyncpg


async def collect() -> dict:
    dsn = os.getenv("DATABASE_URL", "").strip()
    provider_ids = [
        os.getenv("SOLANA_PROVIDER_A_ID", "").strip(),
        os.getenv("SOLANA_PROVIDER_B_ID", "").strip(),
    ]
    if not dsn or not all(provider_ids) or len(set(provider_ids)) != 2:
        return {"ok": False, "error": "monitor_database_or_provider_config_missing"}
    conn = None
    try:
        conn = await asyncio.wait_for(
            asyncpg.connect(dsn, timeout=4, command_timeout=4),
            timeout=5,
        )
        feed_rows = await asyncio.wait_for(
            conn.fetch(
                """SELECT provider_id, connected,
                          EXTRACT(EPOCH FROM (now() - last_heartbeat_at))::double precision AS age_seconds
                   FROM collector_feeds WHERE provider_id = ANY($1::text[])
                   ORDER BY provider_id""",
                provider_ids,
            ),
            timeout=5,
        )
        if {row["provider_id"] for row in feed_rows} != set(provider_ids):
            return {"ok": False, "error": "monitor_provider_rows_incomplete"}
        ingestion = await asyncio.wait_for(
            conn.fetchrow(
                """SELECT count(*) FILTER (
                           WHERE received_at >= now() - interval '10 minutes'
                       )::bigint AS received_10m,
                       EXTRACT(EPOCH FROM (now() - max(received_at)))::double precision
                           AS last_received_age_seconds
                   FROM collector_raw_notifications
                   WHERE received_at >= now() - interval '24 hours'"""
            ),
            timeout=5,
        )
        return {
            "ok": True,
            "feeds": [
                {
                    "provider_id": row["provider_id"],
                    "connected": bool(row["connected"]),
                    "age_seconds": (
                        max(0.0, float(row["age_seconds"]))
                        if row["age_seconds"] is not None else None
                    ),
                }
                for row in feed_rows
            ],
            "received_10m": int(ingestion["received_10m"] or 0),
            "last_received_age_seconds": (
                max(0.0, float(ingestion["last_received_age_seconds"]))
                if ingestion["last_received_age_seconds"] is not None else None
            ),
        }
    except Exception as error:
        return {"ok": False, "error": type(error).__name__}
    finally:
        if conn is not None and not conn.is_closed():
            try:
                await asyncio.wait_for(conn.close(), timeout=2)
            except Exception:
                pass


def main() -> None:
    try:
        result = asyncio.run(collect())
    except Exception as error:
        result = {"ok": False, "error": type(error).__name__}
    print(json.dumps(result, separators=(",", ":"), sort_keys=True))
    # Snapshot failures are data, not a process crash: the host producer
    # turns them into a monitor exception transition.
    sys.exit(0)


if __name__ == "__main__":
    main()
