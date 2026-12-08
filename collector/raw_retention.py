"""Delete only terminal raw notifications after a bounded retention window.

Pending, unavailable and decode-error rows stay until retry or an operator
review. This never touches decoded events, quotes, or the paper ledger.
"""
from __future__ import annotations

import asyncio
import logging
import os

import asyncpg

LOG = logging.getLogger("pumppilot.raw_retention")

TERMINAL_DECODE_STATUSES = (
    "decoded",
    "no_matching_instruction",
    "failed_transaction",
)
MIN_RETENTION_HOURS = 24
MAX_RETENTION_HOURS = 24 * 14
DEFAULT_RETENTION_HOURS = 48
DEFAULT_BATCH_SIZE = 2000
MAX_BATCH_SIZE = 5000


def retention_settings_from_env(environ: dict[str, str] | None = None) -> tuple[int, int]:
    """Return (retention_seconds, batch_size). Invalid values fail closed."""
    env = os.environ if environ is None else environ
    try:
        hours = int(env.get("COLLECTOR_RAW_RETENTION_HOURS", str(DEFAULT_RETENTION_HOURS)))
        batch = int(env.get("COLLECTOR_RAW_RETENTION_BATCH", str(DEFAULT_BATCH_SIZE)))
    except ValueError as exc:
        raise RuntimeError("raw_retention_configuration_invalid") from exc
    if not MIN_RETENTION_HOURS <= hours <= MAX_RETENTION_HOURS:
        raise RuntimeError("raw_retention_hours_out_of_range")
    if not 1 <= batch <= MAX_BATCH_SIZE:
        raise RuntimeError("raw_retention_batch_out_of_range")
    return hours * 3600, batch


def terminal_status_list() -> list[str]:
    return list(TERMINAL_DECODE_STATUSES)


async def delete_expired_terminal_notifications(
    pool: asyncpg.Pool, *, retention_seconds: int, batch_size: int,
) -> int:
    """Delete one bounded batch. Returns the number of rows removed."""
    if retention_seconds < MIN_RETENTION_HOURS * 3600 or not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise RuntimeError("raw_retention_arguments_rejected")
    async with pool.acquire() as conn:
        deleted = await conn.fetch(
            """WITH doomed AS (
                 SELECT id FROM collector_raw_notifications
                 WHERE decode_status = ANY($1::text[])
                   AND received_at < now() - ($2::int * interval '1 second')
                 ORDER BY received_at
                 LIMIT $3
               )
               DELETE FROM collector_raw_notifications AS raw
               USING doomed
               WHERE raw.id = doomed.id
                 AND raw.decode_status = ANY($1::text[])
               RETURNING raw.id""",
            terminal_status_list(), retention_seconds, batch_size,
        )
    return len(deleted)


async def retention_loop(pool: asyncpg.Pool) -> None:
    retention_seconds, batch_size = retention_settings_from_env()
    LOG.info(
        "raw_retention_started retention_hours=%s batch=%s statuses=%s",
        retention_seconds // 3600, batch_size, ",".join(TERMINAL_DECODE_STATUSES),
    )
    while True:
        try:
            deleted = await delete_expired_terminal_notifications(
                pool, retention_seconds=retention_seconds, batch_size=batch_size,
            )
            if deleted:
                LOG.info("raw_retention_deleted rows=%s", deleted)
            await asyncio.sleep(15 if deleted >= batch_size else 60)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("raw_retention_cycle_failed error=%s", type(exc).__name__)
            await asyncio.sleep(60)
