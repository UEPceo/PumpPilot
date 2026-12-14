"""Delete only terminal raw notifications after a bounded retention window.

Pending, unavailable and decode-error rows stay until retry or an operator
review -- except orphaned pending rows, which expire. The retry loop only
claims rows younger than PENDING_MAX_AGE_SECONDS (15 minutes by default) and
a lone-provider row can only reach a terminal status once both providers
hydrate the same signature, so a pending row older than the expiry age can
never decode into a usable decision: strategy envelopes are only valid for
120 seconds. Expiry is two-phase and auditable: the row is first marked
'expired' (never deleted outright), and the existing terminal delete removes
it after the terminal retention window. Decoded events, quotes and the paper
ledger are never touched. 'decode_error' rows are never expired: they are
evidence of a decoder bug and need operator review.

Rows whose retry attempts are already exhausted (max_decode_attempts,
provider_not_configured, decode_error quarantine aside) still expire once
older than the expiry age: exhaustion leaves decode_status 'pending', the
retry claim never reclaims them, and without expiry they would accumulate
forever. An already-exhausted row keeps its original exhaustion reason so
the audit trail still shows why it stopped retrying.

Standalone use (collector stopped, e.g. during maintenance):
``python -m collector.raw_retention`` runs one bounded expire+delete cycle
with the same env-validated settings as the loop and prints row counts.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys

import asyncpg

LOG = logging.getLogger("pumppilot.raw_retention")

TERMINAL_DECODE_STATUSES = (
    "decoded",
    "no_matching_instruction",
    "expired",
)
# Statuses that can still be retried. 'decode_error' is deliberately absent:
# it means the decoder itself failed and needs an operator, not expiry.
PENDING_EXPIRY_STATUSES = (
    "pending",
    "transaction_unavailable",
)
EXPIRED_DECODE_STATUS = "expired"
PENDING_EXPIRY_REASON = "pending_expired"
MIN_RETENTION_HOURS = 24
MAX_RETENTION_HOURS = 24 * 14
DEFAULT_RETENTION_HOURS = 48
DEFAULT_BATCH_SIZE = 500
MAX_BATCH_SIZE = 5000
# A pending row older than this has outlived every retry window by orders of
# magnitude (retry claims only rows younger than 15 minutes). Expired rows
# receive a fresh last_decode_attempt_at timestamp and are retained for a
# full terminal-retention interval after expiry.
MIN_PENDING_EXPIRY_HOURS = 24
MAX_PENDING_EXPIRY_HOURS = 24 * 14
DEFAULT_PENDING_EXPIRY_HOURS = 48
DEFAULT_PENDING_EXPIRY_BATCH_SIZE = 250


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


def pending_expiry_settings_from_env(
    environ: dict[str, str] | None = None,
) -> tuple[int, int]:
    """Return (expiry_seconds, batch_size) for orphaned pending rows.

    Invalid values fail closed, exactly like the terminal retention settings.
    """
    env = os.environ if environ is None else environ
    try:
        hours = int(env.get(
            "COLLECTOR_PENDING_EXPIRY_HOURS", str(DEFAULT_PENDING_EXPIRY_HOURS),
        ))
        batch = int(env.get(
            "COLLECTOR_PENDING_EXPIRY_BATCH", str(DEFAULT_PENDING_EXPIRY_BATCH_SIZE),
        ))
    except ValueError as exc:
        raise RuntimeError("pending_expiry_configuration_invalid") from exc
    if not MIN_PENDING_EXPIRY_HOURS <= hours <= MAX_PENDING_EXPIRY_HOURS:
        raise RuntimeError("pending_expiry_hours_out_of_range")
    if not 1 <= batch <= MAX_BATCH_SIZE:
        raise RuntimeError("pending_expiry_batch_out_of_range")
    return hours * 3600, batch


def terminal_status_list() -> list[str]:
    return list(TERMINAL_DECODE_STATUSES)


def pending_expiry_status_list() -> list[str]:
    return list(PENDING_EXPIRY_STATUSES)


async def expire_stale_pending_notifications(
    pool: asyncpg.Pool, *, expiry_seconds: int, batch_size: int,
) -> int:
    """Mark one bounded batch of orphaned pending rows as expired.

    Only rows older than the expiry age and still in a retryable status are
    touched, including rows whose attempts are already exhausted: exhaustion
    leaves decode_status 'pending' while the retry claim never reclaims the
    row, so excluding exhausted rows would leak them forever. An already
    exhausted row keeps its original exhaustion reason (e.g.
    'max_decode_attempts'); a fresh row is marked 'pending_expired'. The row
    is kept (status 'expired', retry_exhausted set) so the expiry is
    auditable; the terminal delete removes it after the retention window.
    Returns the number of rows expired.
    """
    if expiry_seconds < MIN_PENDING_EXPIRY_HOURS * 3600 or not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise RuntimeError("pending_expiry_arguments_rejected")
    async with pool.acquire() as conn:
        expired = await conn.fetch(
            """WITH doomed AS (
                 SELECT id FROM collector_raw_notifications
                 WHERE decode_status = ANY($1::text[])
                   AND received_at < now() - ($2::int * interval '1 second')
                 ORDER BY received_at
                 LIMIT $3
                 FOR UPDATE SKIP LOCKED
               )
               UPDATE collector_raw_notifications AS raw
               SET decode_status = $4,
                   retry_exhausted = TRUE,
                   retry_exhaustion_reason = CASE
                     WHEN raw.retry_exhausted THEN raw.retry_exhaustion_reason
                     ELSE $5 END,
                   last_decode_attempt_at = now()
               FROM doomed
               WHERE raw.id = doomed.id
                 AND raw.decode_status = ANY($1::text[])
               RETURNING raw.id""",
            pending_expiry_status_list(), expiry_seconds, batch_size,
            EXPIRED_DECODE_STATUS, PENDING_EXPIRY_REASON,
        )
    return len(expired)


async def delete_expired_terminal_notifications(
    pool: asyncpg.Pool, *, retention_seconds: int, batch_size: int,
) -> int:
    """Delete bounded terminal rows, preserving failed-transaction evidence.

    failed_transaction is intentionally excluded: it is needed to measure
    failed launches and non-sellable tokens. Archive it only under a separate,
    verified export/restore policy.
    """
    if retention_seconds < MIN_RETENTION_HOURS * 3600 or not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise RuntimeError("raw_retention_arguments_rejected")
    async with pool.acquire() as conn:
        deleted = await conn.fetch(
            """WITH doomed AS (
                 SELECT id FROM collector_raw_notifications
                 WHERE (
                     (decode_status = 'expired'
                      AND last_decode_attempt_at < now() - ($1::int * interval '1 second'))
                     OR
                     (decode_status IN ('decoded', 'no_matching_instruction')
                      AND received_at < now() - ($1::int * interval '1 second'))
                 )
                 ORDER BY received_at
                 LIMIT $2
                 FOR UPDATE SKIP LOCKED
               )
               DELETE FROM collector_raw_notifications AS raw
               USING doomed
               WHERE raw.id = doomed.id
                 AND raw.decode_status IN ('decoded', 'no_matching_instruction', 'expired')
               RETURNING raw.id""",
            retention_seconds, batch_size,
        )
    return len(deleted)


async def retention_loop(pool: asyncpg.Pool) -> None:
    retention_seconds, batch_size = retention_settings_from_env()
    expiry_seconds, expiry_batch_size = pending_expiry_settings_from_env()
    LOG.info(
        "raw_retention_started retention_hours=%s batch=%s statuses=%s "
        "pending_expiry_hours=%s expiry_batch=%s",
        retention_seconds // 3600, batch_size, ",".join(TERMINAL_DECODE_STATUSES),
        expiry_seconds // 3600, expiry_batch_size,
    )
    while True:
        try:
            expired = await expire_stale_pending_notifications(
                pool, expiry_seconds=expiry_seconds, batch_size=expiry_batch_size,
            )
            if expired:
                LOG.info("raw_retention_expired rows=%s", expired)
            deleted = await delete_expired_terminal_notifications(
                pool, retention_seconds=retention_seconds, batch_size=batch_size,
            )
            if deleted:
                LOG.info("raw_retention_deleted rows=%s", deleted)
            await asyncio.sleep(15 if (expired >= expiry_batch_size or deleted >= batch_size) else 60)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("raw_retention_cycle_failed error=%s", type(exc).__name__)
            await asyncio.sleep(60)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """CLI for one bounded retention cycle while the collector is stopped."""
    parser = argparse.ArgumentParser(
        description="Run one bounded raw-notification retention cycle "
        "(expire stale pending rows, then delete expired terminal rows).",
    )
    parser.add_argument(
        "--database-url", default=None,
        help="PostgreSQL DSN; defaults to the DATABASE_URL environment variable",
    )
    return parser.parse_args(argv)


async def run_retention_once(database_url: str) -> dict[str, int]:
    """Run a single bounded expire+delete cycle. Returns row counts."""
    retention_seconds, batch_size = retention_settings_from_env()
    expiry_seconds, expiry_batch_size = pending_expiry_settings_from_env()
    pool = await asyncpg.create_pool(
        database_url, min_size=1, max_size=2, command_timeout=60,
    )
    try:
        expired = await expire_stale_pending_notifications(
            pool, expiry_seconds=expiry_seconds, batch_size=expiry_batch_size,
        )
        deleted = await delete_expired_terminal_notifications(
            pool, retention_seconds=retention_seconds, batch_size=batch_size,
        )
    finally:
        await pool.close()
    LOG.info("raw_retention_once expired=%s deleted=%s", expired, deleted)
    return {"expired": expired, "deleted": deleted}


def main(argv: list[str] | None = None) -> int:
    """One-shot CLI entry point. Returns a process exit code."""
    args = parse_args(argv)
    database_url = (args.database_url or os.getenv("DATABASE_URL", "")).strip()
    if not database_url:
        print("DATABASE_URL is required (or pass --database-url)", file=sys.stderr)
        return 2
    try:
        result = asyncio.run(run_retention_once(database_url))
    except RuntimeError as exc:
        print(f"raw_retention_configuration_invalid: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
