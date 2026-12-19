"""Bound raw-notification growth so the collector can run unattended.

Incident that shaped this module (2026-12-16): ingestion wrote ~6.8M rows/day
(~4,700/min, ~2.1 KB/row) while outflow was structurally capped below inflow,
so ``collector_raw_notifications`` regrew from ~0.5 GB to 50 GB in five days
and filled the VPS disk, killing Postgres, the collector, the API and both
paper runtimes. Three separate leaks combined:

1. ``failed_transaction`` rows (39% of inflow, ~2.7M/day) were excluded from
   retention forever to preserve failed-launch evidence. Unbounded evidence
   is a disk outage on a timer, so failed rows now get their own bounded
   retention window (48 h by default, never less). Aggregates that must
   outlive the window belong in derived tables, not in raw payloads.
2. Expiry and delete each ran a single batch per cycle with a fixed sleep, so
   throughput was ``batch / (query_time + sleep)`` with no catch-up: any slow
   batch on a bloated table collapsed outflow. Cycles now repeat batches
   until caught up or a bounded time budget is spent, then sleep briefly
   while behind and longer once caught up.
3. Residence time was 48 h pending + 48 h expired. Retry claims only rows
   younger than 15 minutes and strategy envelopes live 120 seconds, so
   pending rows now expire after 24 h by default and expired rows are deleted
   after a short audit window (6 h by default).

Queries run per status (``decode_status = $1``) so the
``(decode_status, received_at)`` index (migration 083) serves each batch
directly; the previous ``ANY(...)``/``OR`` shapes could not use the partial
pending index under generic plans and scanned oldest-first filtering status.
The backlog probe learned the same lesson separately on 2026-12-16: its
``ANY(...)`` shape scanned the received-at index filtering status and timed
out past 60 s per cycle after the cleanup, so it now probes per status too
(see ``_probe_old_rows``).

Every retention query carries its own explicit timeout
(``QUERY_TIMEOUT_SECONDS``). The loop shares the worker pool, whose
``command_timeout=10`` suits hot ingest/decode statements but killed every
retention cycle in production on 2026-12-16: a 1,000-row batch on the
4.6M-row table under ingest+decode contention takes longer than 10 s, so
the cycle aborted whole and nothing expired or deleted. asyncpg lets a
per-query ``timeout`` override the pool default, which keeps the hot paths
on their short budget while retention batches get room to finish; the
timeout stays bounded so a wedged query still fails the cycle, and the
failure log names the operation that timed out.

Expiry also prunes the row's raw_payload/raw_transaction to the audit stub
(see collector/raw_payload_policy.py): an expired row is terminal, nothing
reads its payload back, and shrinking it before the delete makes the delete
and the vacuum that follows cheaper on the same disk evidence reads need.

Retention paces itself against that disk (2026-12-16 IO incident: iowait
30-41%, PAPER evidence reads timing out while retention deleted ~15k
rows/min, 3.2x the ~4,700/min inflow, at ~85% duty cycle). Rounds now pause
for as long as they ran (50% duty inside a cycle) and the loop sleeps 15 s
between behind cycles instead of 5 s, capping sustained outflow near
7.5k rows/min at the measured batch cost — still ~1.6x inflow, so the
backlog drains and steady state keeps up, while half the disk bandwidth
stays available for ingestion and evidence. If batch cost falls (stubbed
payloads, fewer indexes), the same duty cap lets outflow rise on its own.

'decode_error' rows are still never expired or deleted: they are evidence of
a decoder bug and need operator review. Their volume is bounded by decoder
correctness, not by this module; the backlog probe logs old-row counts every
cycle so growth is visible before it is fatal. Decoded events, quotes and the
paper ledger are never touched.

Standalone use (collector stopped, e.g. during maintenance):
``python -m collector.raw_retention`` runs one bounded adaptive cycle with
the same env-validated settings as the loop and prints row counts.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import shutil
import sys
import time
from dataclasses import dataclass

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
# Terminal statuses deleted by received_at age under the shared retention
# window. 'failed_transaction' has its own window (see below); 'expired' is
# deleted by time since expiry so the audit trail survives a short window.
RECEIVED_AT_DELETE_STATUSES = (
    "decoded",
    "no_matching_instruction",
)
FAILED_DECODE_STATUS = "failed_transaction"
EXPIRED_DECODE_STATUS = "expired"
PENDING_EXPIRY_REASON = "pending_expired"
MIN_RETENTION_HOURS = 24
MAX_RETENTION_HOURS = 24 * 14
DEFAULT_RETENTION_HOURS = 48
DEFAULT_BATCH_SIZE = 1000
MAX_BATCH_SIZE = 5000
# A pending row older than this has outlived every retry window by orders of
# magnitude (retry claims only rows younger than 15 minutes).
MIN_PENDING_EXPIRY_HOURS = 6
MAX_PENDING_EXPIRY_HOURS = 24 * 14
DEFAULT_PENDING_EXPIRY_HOURS = 24
DEFAULT_PENDING_EXPIRY_BATCH_SIZE = 1000
# Failed-transaction evidence is bounded like everything else; the floor
# stays at 48 h so a full two days of failed launches remain measurable.
MIN_FAILED_RETENTION_HOURS = 48
MAX_FAILED_RETENTION_HOURS = 24 * 14
DEFAULT_FAILED_RETENTION_HOURS = 48
# Expired rows only need a short audit window after expiry.
MIN_EXPIRED_RETENTION_HOURS = 1
MAX_EXPIRED_RETENTION_HOURS = 24 * 14
DEFAULT_EXPIRED_RETENTION_HOURS = 6
# One retention cycle may spend at most this long repeating batches before
# yielding; ingestion is never blocked because batches use SKIP LOCKED and
# each batch is its own short transaction.
MIN_CYCLE_BUDGET_SECONDS = 5
MAX_CYCLE_BUDGET_SECONDS = 300
DEFAULT_CYCLE_BUDGET_SECONDS = 30
# Backlog probe counts are capped so the probe itself stays cheap on a huge
# table; hitting the cap means "at least this many old rows".
# 2026-12-19: cap 100k made the probe itself a multi-second index+heap
# scan every cycle (old_expired hit the cap routinely); 1k still proves
# "far behind" and costs a fraction of one delete batch.
BACKLOG_PROBE_CAP = 1_000
BACKLOG_WARNING_ROWS = 2_500
DISK_WARNING_FREE_GIB = 10.0
DISK_ERROR_FREE_GIB = 5.0
# Per-query timeout for retention statements, overriding the shared worker
# pool's command_timeout=10 (see module docstring). 60 s matches the
# standalone CLI pool below; an unloaded batch measured ~1 s on the VPS, so
# this is contention headroom, not an expectation. Bounded on purpose: a
# wedged query fails its cycle within a minute instead of hanging the loop.
QUERY_TIMEOUT_SECONDS = 60
# IO pacing (see module docstring): pause between rounds for
# ROUND_PAUSE_RATIO x the round's own duration, and sleep longer between
# behind cycles. Duty cycle, not rows/min, is the capped quantity, so
# outflow scales with how cheap batches become.
ROUND_PAUSE_RATIO = 1.0
BEHIND_CYCLE_SLEEP_SECONDS = 15
CAUGHT_UP_CYCLE_SLEEP_SECONDS = 60


class RetentionQueryError(RuntimeError):
    """A retention statement failed; ``operation`` names which one.

    The loop logs the operation so a timeout says whether expiry, a delete
    status or the backlog probe is the one losing to contention, instead of
    a bare exception type.
    """

    def __init__(self, operation: str) -> None:
        super().__init__(f"raw_retention_query_failed operation={operation}")
        self.operation = operation


@dataclass(frozen=True)
class RetentionPolicy:
    retention_seconds: int
    batch_size: int
    expiry_seconds: int
    expiry_batch_size: int
    failed_retention_seconds: int
    expired_retention_seconds: int
    cycle_budget_seconds: int


def _env_int(env: dict[str, str], name: str, default: int, error: str) -> int:
    try:
        return int(env.get(name, str(default)))
    except ValueError as exc:
        raise RuntimeError(error) from exc


def retention_settings_from_env(environ: dict[str, str] | None = None) -> tuple[int, int]:
    """Return (retention_seconds, batch_size). Invalid values fail closed."""
    env = os.environ if environ is None else environ
    hours = _env_int(
        env, "COLLECTOR_RAW_RETENTION_HOURS", DEFAULT_RETENTION_HOURS,
        "raw_retention_configuration_invalid",
    )
    batch = _env_int(
        env, "COLLECTOR_RAW_RETENTION_BATCH", DEFAULT_BATCH_SIZE,
        "raw_retention_configuration_invalid",
    )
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
    hours = _env_int(
        env, "COLLECTOR_PENDING_EXPIRY_HOURS", DEFAULT_PENDING_EXPIRY_HOURS,
        "pending_expiry_configuration_invalid",
    )
    batch = _env_int(
        env, "COLLECTOR_PENDING_EXPIRY_BATCH", DEFAULT_PENDING_EXPIRY_BATCH_SIZE,
        "pending_expiry_configuration_invalid",
    )
    if not MIN_PENDING_EXPIRY_HOURS <= hours <= MAX_PENDING_EXPIRY_HOURS:
        raise RuntimeError("pending_expiry_hours_out_of_range")
    if not 1 <= batch <= MAX_BATCH_SIZE:
        raise RuntimeError("pending_expiry_batch_out_of_range")
    return hours * 3600, batch


def _window_seconds_from_env(
    env: dict[str, str], name: str, *, default_hours: int,
    min_hours: int, max_hours: int, error_prefix: str,
) -> int:
    hours = _env_int(env, name, default_hours, f"{error_prefix}_configuration_invalid")
    if not min_hours <= hours <= max_hours:
        raise RuntimeError(f"{error_prefix}_hours_out_of_range")
    return hours * 3600


def retention_policy_from_env(
    environ: dict[str, str] | None = None,
) -> RetentionPolicy:
    """Bundle every retention knob; any invalid value fails closed."""
    env = os.environ if environ is None else environ
    retention_seconds, batch_size = retention_settings_from_env(env)
    expiry_seconds, expiry_batch_size = pending_expiry_settings_from_env(env)
    failed_seconds = _window_seconds_from_env(
        env, "COLLECTOR_FAILED_RETENTION_HOURS",
        default_hours=DEFAULT_FAILED_RETENTION_HOURS,
        min_hours=MIN_FAILED_RETENTION_HOURS,
        max_hours=MAX_FAILED_RETENTION_HOURS,
        error_prefix="failed_retention",
    )
    expired_seconds = _window_seconds_from_env(
        env, "COLLECTOR_EXPIRED_RETENTION_HOURS",
        default_hours=DEFAULT_EXPIRED_RETENTION_HOURS,
        min_hours=MIN_EXPIRED_RETENTION_HOURS,
        max_hours=MAX_EXPIRED_RETENTION_HOURS,
        error_prefix="expired_retention",
    )
    budget = _env_int(
        env, "COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS",
        DEFAULT_CYCLE_BUDGET_SECONDS, "raw_retention_configuration_invalid",
    )
    if not MIN_CYCLE_BUDGET_SECONDS <= budget <= MAX_CYCLE_BUDGET_SECONDS:
        raise RuntimeError("raw_retention_cycle_budget_out_of_range")
    return RetentionPolicy(
        retention_seconds=retention_seconds,
        batch_size=batch_size,
        expiry_seconds=expiry_seconds,
        expiry_batch_size=expiry_batch_size,
        failed_retention_seconds=failed_seconds,
        expired_retention_seconds=expired_seconds,
        cycle_budget_seconds=budget,
    )


def terminal_status_list() -> list[str]:
    return list(TERMINAL_DECODE_STATUSES)


def pending_expiry_status_list() -> list[str]:
    return list(PENDING_EXPIRY_STATUSES)


async def _fetch_batch(
    conn: asyncpg.Connection, operation: str, sql: str, *args: object,
) -> list:
    """Run one retention statement with the retention query timeout.

    The explicit timeout overrides the shared pool's command_timeout; any
    failure is re-raised as RetentionQueryError naming the operation.
    Cancellation is never wrapped.
    """
    try:
        return await conn.fetch(sql, *args, timeout=QUERY_TIMEOUT_SECONDS)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        raise RetentionQueryError(operation) from exc


async def _expire_status_batch(
    conn: asyncpg.Connection, *, status: str, expiry_seconds: int, batch_size: int,
) -> int:
    rows = await _fetch_batch(
        conn, f"expire:{status}",
        """WITH doomed AS (
             SELECT id FROM collector_raw_notifications
             WHERE decode_status = $1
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
               last_decode_attempt_at = now(),
               raw_payload = CASE
                 WHEN raw.raw_payload ? '_pruned' THEN raw.raw_payload
                 ELSE jsonb_build_object(
                   '_pruned', TRUE,
                   'prune_reason', 'terminal_expired',
                   'original_bytes', pg_column_size(raw.raw_payload),
                   'payload_md5', md5(raw.raw_payload::text))
               END,
               raw_transaction = NULL
           FROM doomed
           WHERE raw.id = doomed.id
             AND raw.decode_status = $1
           RETURNING raw.id""",
        status, expiry_seconds, batch_size,
        EXPIRED_DECODE_STATUS, PENDING_EXPIRY_REASON,
    )
    return len(rows)


async def _expire_round(
    pool: asyncpg.Pool, *, expiry_seconds: int, batch_size: int,
) -> tuple[int, bool]:
    """Expire one batch per retryable status. Returns (rows, saturated)."""
    total = 0
    saturated = False
    async with pool.acquire() as conn:
        for status in PENDING_EXPIRY_STATUSES:
            expired = await _expire_status_batch(
                conn, status=status,
                expiry_seconds=expiry_seconds, batch_size=batch_size,
            )
            total += expired
            saturated = saturated or expired >= batch_size
    return total, saturated


async def expire_stale_pending_notifications(
    pool: asyncpg.Pool, *, expiry_seconds: int, batch_size: int,
) -> int:
    """Mark one bounded batch per retryable status of orphaned rows expired.

    Only rows older than the expiry age are touched, including rows whose
    attempts are already exhausted: exhaustion leaves decode_status 'pending'
    while the retry claim never reclaims the row, so excluding exhausted
    rows would leak them forever. An already exhausted row keeps its
    original exhaustion reason (e.g. 'max_decode_attempts'); a fresh row is
    marked 'pending_expired'. The row is kept (status 'expired',
    retry_exhausted set) so the expiry is auditable; the terminal delete
    removes it after the expired-retention window.
    """
    if expiry_seconds < MIN_PENDING_EXPIRY_HOURS * 3600 or not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise RuntimeError("pending_expiry_arguments_rejected")
    total, _saturated = await _expire_round(
        pool, expiry_seconds=expiry_seconds, batch_size=batch_size,
    )
    return total


async def _delete_status_batch(
    conn: asyncpg.Connection, *, status: str, window_seconds: int,
    batch_size: int, by_expiry_time: bool = False,
) -> int:
    age_column = "last_decode_attempt_at" if by_expiry_time else "received_at"
    rows = await _fetch_batch(
        conn, f"delete:{status}",
        f"""WITH doomed AS (
             SELECT id FROM collector_raw_notifications
             WHERE decode_status = $1
               AND {age_column} < now() - ($2::int * interval '1 second')
             ORDER BY {age_column}
             LIMIT $3
             FOR UPDATE SKIP LOCKED
           )
           DELETE FROM collector_raw_notifications AS raw
           USING doomed
           WHERE raw.id = doomed.id
             AND raw.decode_status = $1
           RETURNING raw.id""",
        status, window_seconds, batch_size,
    )
    return len(rows)


async def _delete_round(
    pool: asyncpg.Pool, *, policy: RetentionPolicy,
) -> tuple[int, bool]:
    """Delete one batch per terminal status. Returns (rows, saturated)."""
    plan = [
        (status, policy.retention_seconds, False)
        for status in RECEIVED_AT_DELETE_STATUSES
    ]
    plan.append((FAILED_DECODE_STATUS, policy.failed_retention_seconds, False))
    plan.append((EXPIRED_DECODE_STATUS, policy.expired_retention_seconds, True))
    total = 0
    saturated = False
    async with pool.acquire() as conn:
        for status, window_seconds, by_expiry_time in plan:
            deleted = await _delete_status_batch(
                conn, status=status, window_seconds=window_seconds,
                batch_size=policy.batch_size, by_expiry_time=by_expiry_time,
            )
            total += deleted
            saturated = saturated or deleted >= policy.batch_size
    return total, saturated


async def delete_expired_terminal_notifications(
    pool: asyncpg.Pool, *, retention_seconds: int, batch_size: int,
    failed_retention_seconds: int | None = None,
    expired_retention_seconds: int | None = None,
) -> int:
    """Delete one bounded batch per terminal status past its window.

    'failed_transaction' rows are deleted after the failed-retention window
    (48 h floor): preserving them forever filled the disk on 2026-12-16.
    'decode_error' rows are never deleted here; they need operator review.
    """
    failed_seconds = (
        DEFAULT_FAILED_RETENTION_HOURS * 3600
        if failed_retention_seconds is None else failed_retention_seconds
    )
    expired_seconds = (
        DEFAULT_EXPIRED_RETENTION_HOURS * 3600
        if expired_retention_seconds is None else expired_retention_seconds
    )
    if (
        retention_seconds < MIN_RETENTION_HOURS * 3600
        or failed_seconds < MIN_FAILED_RETENTION_HOURS * 3600
        or expired_seconds < MIN_EXPIRED_RETENTION_HOURS * 3600
        or not 1 <= batch_size <= MAX_BATCH_SIZE
    ):
        raise RuntimeError("raw_retention_arguments_rejected")
    policy = RetentionPolicy(
        retention_seconds=retention_seconds,
        batch_size=batch_size,
        expiry_seconds=DEFAULT_PENDING_EXPIRY_HOURS * 3600,
        expiry_batch_size=batch_size,
        failed_retention_seconds=failed_seconds,
        expired_retention_seconds=expired_seconds,
        cycle_budget_seconds=DEFAULT_CYCLE_BUDGET_SECONDS,
    )
    total, _saturated = await _delete_round(pool, policy=policy)
    return total


async def retention_cycle(
    pool: asyncpg.Pool, policy: RetentionPolicy, *,
    clock=time.monotonic, sleep=asyncio.sleep,
) -> dict[str, int | bool]:
    """Repeat expire+delete rounds until caught up or the budget is spent.

    A round is saturated when any status returned a full batch, meaning more
    old rows are waiting. While saturated the cycle keeps working within the
    time budget, pausing between rounds for ROUND_PAUSE_RATIO x the round's
    duration so retention holds at most ~50% of disk bandwidth (see module
    docstring); the pause counts against the cycle budget. Each batch is its
    own short SKIP LOCKED transaction, so ingestion is never blocked behind
    retention.
    """
    started = clock()
    expired_total = 0
    deleted_total = 0
    rounds = 0
    behind = False
    while True:
        rounds += 1
        round_started = clock()
        expired, expire_saturated = await _expire_round(
            pool, expiry_seconds=policy.expiry_seconds,
            batch_size=policy.expiry_batch_size,
        )
        deleted, delete_saturated = await _delete_round(pool, policy=policy)
        expired_total += expired
        deleted_total += deleted
        behind = expire_saturated or delete_saturated
        if not behind:
            break
        if clock() - started >= policy.cycle_budget_seconds:
            break
        await sleep(max(0.0, (clock() - round_started) * ROUND_PAUSE_RATIO))
        if clock() - started >= policy.cycle_budget_seconds:
            break
    return {
        "expired": expired_total,
        "deleted": deleted_total,
        "rounds": rounds,
        "behind": behind,
    }


async def _probe_old_rows(
    conn: asyncpg.Connection, *, name: str, statuses: tuple[str, ...],
    window_seconds: int, cap: int, age_column: str = "received_at",
) -> int:
    """Capped count of old rows across ``statuses``, probed per status.

    Each status is probed with an equality predicate
    (``decode_status = $1 AND <age_column> < cutoff``) so the
    ``(decode_status, received_at)`` index (migration 083) serves the probe
    directly. The previous ``decode_status = ANY(...)`` shape did not: on
    2026-12-16, after the disk-incident cleanup left few old terminal rows
    among millions of pre-cutoff rows, EXPLAIN on the VPS showed the
    planner scanning ``idx_collector_raw_received_at`` oldest-first and
    filtering status with heap fetches, and the probe timed out past 60 s
    every cycle even though expiry/delete batches completed. Per-status
    equality keeps each probe inside one index range; counts sum under the
    same global cap and probing stops as soon as the cap is reached, so a
    return of ``cap + 1`` still means "at least that many".
    """
    total = 0
    for status in statuses:
        remaining = cap + 1 - total
        if remaining <= 0:
            break
        try:
            value = await conn.fetchval(
                f"""SELECT count(*) FROM (
                     SELECT 1 FROM collector_raw_notifications
                     WHERE decode_status = $1
                       AND {age_column} < now() - ($2::int * interval '1 second')
                     LIMIT $3
                   ) AS capped""",
                status, window_seconds, remaining,
                timeout=QUERY_TIMEOUT_SECONDS,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise RetentionQueryError(f"backlog:{name}") from exc
        total += int(value or 0)
    return min(total, cap + 1)


async def count_old_backlog(
    pool: asyncpg.Pool, policy: RetentionPolicy, *, cap: int = BACKLOG_PROBE_CAP,
) -> dict[str, int]:
    """Bounded count of rows already past their expiry/retention window.

    Each count stops at ``cap + 1`` rows so the probe stays cheap on a huge
    table; a value of ``cap + 1`` means "at least that many". Probes run
    per status with equality predicates (see ``_probe_old_rows``) so the
    migration-083 index serves them instead of an oldest-first scan.
    """
    probes = (
        ("old_pending", PENDING_EXPIRY_STATUSES, policy.expiry_seconds,
         "received_at"),
        ("old_terminal",
         (*RECEIVED_AT_DELETE_STATUSES, FAILED_DECODE_STATUS),
         min(policy.retention_seconds, policy.failed_retention_seconds),
         "received_at"),
        ("old_expired", (EXPIRED_DECODE_STATUS,),
         policy.expired_retention_seconds, "last_decode_attempt_at"),
    )
    counts: dict[str, int] = {}
    async with pool.acquire() as conn:
        for name, statuses, window_seconds, age_column in probes:
            counts[name] = await _probe_old_rows(
                conn, name=name, statuses=statuses,
                window_seconds=window_seconds, cap=cap,
                age_column=age_column,
            )
    return counts


def disk_free_gib(path: str = "/") -> float | None:
    """Free GiB on the filesystem holding ``path``; None if unmeasurable.

    In the Compose deployment the collector container shares the host disk
    with the PostgreSQL volume, so this is an early-warning signal for the
    exact failure of 2026-12-16. It only logs; degrading ingestion on low
    disk is a separate, deliberate policy decision (see
    docs/DATA_RETENTION.md).
    """
    try:
        return shutil.disk_usage(path).free / (1024 ** 3)
    except OSError:
        return None


async def retention_loop(pool: asyncpg.Pool) -> None:
    policy = retention_policy_from_env()
    LOG.info(
        "raw_retention_started retention_hours=%s batch=%s "
        "pending_expiry_hours=%s expiry_batch=%s failed_retention_hours=%s "
        "expired_retention_hours=%s cycle_budget_seconds=%s",
        policy.retention_seconds // 3600, policy.batch_size,
        policy.expiry_seconds // 3600, policy.expiry_batch_size,
        policy.failed_retention_seconds // 3600,
        policy.expired_retention_seconds // 3600,
        policy.cycle_budget_seconds,
    )
    while True:
        try:
            result = await retention_cycle(pool, policy)
            backlog = await count_old_backlog(pool, policy)
            free_gib = disk_free_gib()
            LOG.info(
                "raw_retention_cycle expired=%s deleted=%s rounds=%s behind=%s "
                "old_pending=%s old_terminal=%s old_expired=%s disk_free_gib=%s",
                result["expired"], result["deleted"], result["rounds"],
                result["behind"], backlog["old_pending"],
                backlog["old_terminal"], backlog["old_expired"],
                None if free_gib is None else round(free_gib, 2),
            )
            backlog_total = sum(backlog.values())
            if backlog_total > BACKLOG_WARNING_ROWS:
                LOG.warning(
                    "raw_retention_backlog_growing old_rows_capped=%s cap=%s "
                    "behind=%s; retention is not keeping up with ingestion",
                    backlog_total, BACKLOG_PROBE_CAP, result["behind"],
                )
            if free_gib is not None and free_gib < DISK_ERROR_FREE_GIB:
                LOG.error(
                    "raw_retention_disk_critical free_gib=%.2f; the database "
                    "volume shares this disk in the Compose deployment",
                    free_gib,
                )
            elif free_gib is not None and free_gib < DISK_WARNING_FREE_GIB:
                LOG.warning("raw_retention_disk_low free_gib=%.2f", free_gib)
            await asyncio.sleep(
                BEHIND_CYCLE_SLEEP_SECONDS if result["behind"]
                else CAUGHT_UP_CYCLE_SLEEP_SECONDS
            )
        except asyncio.CancelledError:
            raise
        except RetentionQueryError as exc:
            cause = exc.__cause__
            LOG.warning(
                "raw_retention_cycle_failed operation=%s error=%s",
                exc.operation,
                type(cause).__name__ if cause is not None else "unknown",
            )
            await asyncio.sleep(60)
        except Exception as exc:
            LOG.warning("raw_retention_cycle_failed error=%s", type(exc).__name__)
            await asyncio.sleep(60)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """CLI for one bounded retention cycle while the collector is stopped."""
    parser = argparse.ArgumentParser(
        description="Run one bounded adaptive raw-notification retention "
        "cycle (expire stale pending rows, then delete terminal rows past "
        "their windows, repeating batches within the cycle time budget).",
    )
    parser.add_argument(
        "--database-url", default=None,
        help="PostgreSQL DSN; defaults to the DATABASE_URL environment variable",
    )
    return parser.parse_args(argv)


async def run_retention_once(database_url: str) -> dict[str, int]:
    """Run a single bounded adaptive cycle. Returns row counts."""
    policy = retention_policy_from_env()
    pool = await asyncpg.create_pool(
        database_url, min_size=1, max_size=2,
        command_timeout=QUERY_TIMEOUT_SECONDS,
    )
    try:
        result = await retention_cycle(pool, policy)
    finally:
        await pool.close()
    LOG.info(
        "raw_retention_once expired=%s deleted=%s rounds=%s behind=%s",
        result["expired"], result["deleted"], result["rounds"], result["behind"],
    )
    return {"expired": int(result["expired"]), "deleted": int(result["deleted"])}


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
