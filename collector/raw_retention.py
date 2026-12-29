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
   after a short audit window (6 h by default). Since 2026-12-29 the pending
   default is 6 h (see DEFAULT_PENDING_EXPIRY_HOURS) and rows referenced by
   an incomplete coverage pair are exempt from pending expiry: the pair
   claim is age-exempt by design, so expiring its rows would make launch
   coverage uncompletable.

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
correctness, not by this module; the backlog probe counts old ones every
cycle (``old_decode_error``, count only, never an expiry/delete source) so
growth is visible before it is fatal. Decoded events, quotes and the
paper ledger are never touched.

Scheduling is per operation (one expire/delete op per status): the first
round of a cycle runs every op, following rounds re-run only the ops that
returned a full batch (saturated), so a single backed-up status no longer
re-probes every other status each round. An op that fails inside a cycle is
isolated: it is recorded, skipped for the rest of the cycle and counts as
behind, while the remaining ops still run — one timing-out status must not
starve the others. The cycle result and log carry per-op rows, rounds,
work_ms and errors so the operator can see which status owns the backlog
and what it costs. Windows, statuses and evidence handling are unchanged.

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
# Never expired or deleted (decoder-bug evidence); the backlog probe only
# counts old rows of this status so growth stays visible.
DECODE_ERROR_STATUS = "decode_error"
PENDING_EXPIRY_REASON = "pending_expired"
MIN_RETENTION_HOURS = 24
MAX_RETENTION_HOURS = 24 * 14
DEFAULT_RETENTION_HOURS = 48
DEFAULT_BATCH_SIZE = 1000
MAX_BATCH_SIZE = 5000
# A pending row older than this has outlived every retry window by orders of
# magnitude (retry claims only rows younger than 15 minutes).
# 2026-12-29 (latency block, objective 4): the default drops 24 h -> 6 h,
# the module floor. Measured that morning: 1.22M pending rows (11 GB table,
# ~9 GB of indexes) while no claim phase reaches a pending row older than
# 3,600 s (M3 window; general/hot-sibling 900 s, fresh-create <=900 s) --
# the only age-exempt consumer is the coverage-pair claim, and its rows
# are exempted from expiry below while their coverage is incomplete
# (32,313 such rows older than 6 h at measurement). 6 h remains 24x the
# general claim window and 6x the M3 window.
MIN_PENDING_EXPIRY_HOURS = 6
MAX_PENDING_EXPIRY_HOURS = 24 * 14
DEFAULT_PENDING_EXPIRY_HOURS = 6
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


# The candidate scan in _expire_status_batch locks a window wider
# than the batch so the coverage-pair filter can drop exempt rows
# without under-filling every batch.
EXPIRE_CANDIDATE_WINDOW_FACTOR = 4


async def _expire_status_batch(
    conn: asyncpg.Connection, *, status: str, expiry_seconds: int, batch_size: int,
) -> int:
    """Expire one batch of a retryable status in three bounded steps.

    One transaction: (1) lock the oldest candidate ids with the
    long-proven statement shape, (2) drop the ids referenced by an
    incomplete coverage pair, (3) update the survivors by id.

    Why not one statement: the single-statement shape (CTE + pair
    anti-join + UPDATE, first shipped 2026-12-29 in #810) measured
    42-59 s per 1,000-row batch in production and timed out at the
    60 s retention timeout. Inside the UPDATE the planner
    materializes the pairs-join-coverage set and rescans it per
    candidate instead of probing idx_mint_slot_pairs_signature_program
    (the standalone SELECT with the same anti-join plans fine at
    ~0.8 s; the LockRows/UPDATE context flips the plan). Split this
    way every step stays on an index: pkey/partial-index scan for
    candidates, one signature-index probe per candidate id for the
    filter, pkey update for the survivors.

    The exemption itself (2026-12-29): the coverage-pair claim is
    the one age-exempt consumer of pending rows; a row still
    referenced by an incomplete coverage slot must never expire
    under it, or that slot's launch coverage can never complete.
    """
    async with conn.transaction():
        candidates = await _fetch_batch(
            conn, f"expire:{status}",
            """SELECT id FROM collector_raw_notifications
               WHERE decode_status = $1
                 AND received_at < now() - ($2::int * interval '1 second')
               ORDER BY received_at
               LIMIT $3
               FOR UPDATE SKIP LOCKED""",
            status, expiry_seconds,
            batch_size * EXPIRE_CANDIDATE_WINDOW_FACTOR,
        )
        if not candidates:
            return 0
        candidate_ids = [row["id"] for row in candidates]
        kept = await _fetch_batch(
            conn, f"expire-filter:{status}",
            """SELECT cand.id FROM collector_raw_notifications cand
               WHERE cand.id = ANY($1::bigint[])
                 AND NOT EXISTS (
                   SELECT 1
                   FROM collector_mint_slot_pairs pair
                   JOIN collector_mint_slot_coverage cov
                     ON cov.mint = pair.mint AND cov.slot = pair.slot
                    AND cov.complete = FALSE
                   WHERE pair.signature = cand.signature
                     AND pair.program_id = cand.program_id
                 )
               ORDER BY cand.received_at
               LIMIT $2""",
            candidate_ids, batch_size,
        )
        if not kept:
            return 0
        kept_ids = [row["id"] for row in kept]
        rows = await _fetch_batch(
            conn, f"expire-apply:{status}",
            """UPDATE collector_raw_notifications AS raw
               SET decode_status = $3,
                   retry_exhausted = TRUE,
                   retry_exhaustion_reason = CASE
                     WHEN raw.retry_exhausted THEN raw.retry_exhaustion_reason
                     ELSE $4 END,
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
               WHERE raw.id = ANY($1::bigint[])
                 AND raw.decode_status = $2
               RETURNING raw.id""",
            kept_ids, status,
            EXPIRED_DECODE_STATUS, PENDING_EXPIRY_REASON,
        )
    return len(rows)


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
    removes it after the expired-retention window. Rows referenced by an
    incomplete coverage pair are exempt (see _expire_status_batch): the
    coverage-pair claim is age-exempt, so its rows must outlive the age
    cutoff until their slot's coverage completes.
    """
    if expiry_seconds < MIN_PENDING_EXPIRY_HOURS * 3600 or not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise RuntimeError("pending_expiry_arguments_rejected")
    ops = _expire_ops(expiry_seconds, batch_size)
    stats = _new_op_stats(ops)
    await _run_ops_once(pool, ops, stats, isolate_errors=False)
    return sum(entry.rows for entry in stats.values())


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
    ops = _delete_ops(policy)
    stats = _new_op_stats(ops)
    await _run_ops_once(pool, ops, stats, isolate_errors=False)
    return sum(entry.rows for entry in stats.values())


@dataclass(frozen=True)
class _RetentionOp:
    """One bounded batch: expire or delete a single status past its window."""

    kind: str  # "expire" or "delete"
    status: str
    window_seconds: int
    batch_size: int
    by_expiry_time: bool = False

    @property
    def name(self) -> str:
        return f"{self.kind}:{self.status}"


@dataclass
class _OpStats:
    rows: int = 0
    rounds: int = 0
    work_ms: float = 0.0
    saturated: bool = False
    errors: int = 0
    last_error: str | None = None


def _expire_ops(expiry_seconds: int, batch_size: int) -> tuple[_RetentionOp, ...]:
    return tuple(
        _RetentionOp("expire", status, expiry_seconds, batch_size)
        for status in PENDING_EXPIRY_STATUSES
    )


def _delete_ops(policy: RetentionPolicy) -> tuple[_RetentionOp, ...]:
    ops = [
        _RetentionOp("delete", status, policy.retention_seconds,
                     policy.batch_size)
        for status in RECEIVED_AT_DELETE_STATUSES
    ]
    ops.append(_RetentionOp(
        "delete", FAILED_DECODE_STATUS, policy.failed_retention_seconds,
        policy.batch_size,
    ))
    ops.append(_RetentionOp(
        "delete", EXPIRED_DECODE_STATUS, policy.expired_retention_seconds,
        policy.batch_size, by_expiry_time=True,
    ))
    return tuple(ops)


def _all_ops(policy: RetentionPolicy) -> tuple[_RetentionOp, ...]:
    # Expire before delete, as before: rows expired this cycle become
    # eligible for the expired-status delete only after their audit window.
    return (
        *_expire_ops(policy.expiry_seconds, policy.expiry_batch_size),
        *_delete_ops(policy),
    )


def _new_op_stats(
    ops: tuple[_RetentionOp, ...],
) -> dict[str, _OpStats]:
    return {op.name: _OpStats() for op in ops}


async def _run_op(conn: asyncpg.Connection, op: _RetentionOp) -> int:
    if op.kind == "expire":
        return await _expire_status_batch(
            conn, status=op.status, expiry_seconds=op.window_seconds,
            batch_size=op.batch_size,
        )
    return await _delete_status_batch(
        conn, status=op.status, window_seconds=op.window_seconds,
        batch_size=op.batch_size, by_expiry_time=op.by_expiry_time,
    )


async def _run_ops_once(
    pool: asyncpg.Pool, ops: tuple[_RetentionOp, ...],
    stats: dict[str, _OpStats], *, isolate_errors: bool,
    work_clock=time.monotonic,
) -> tuple[_RetentionOp, ...]:
    """Run one batch per op; return the ops that came back saturated.

    With ``isolate_errors`` a failing op is recorded in its stats and
    skipped instead of aborting the round, so the remaining statuses
    still drain; without it (the one-shot helpers) the first
    RetentionQueryError propagates, naming the operation as before.
    """
    saturated: list[_RetentionOp] = []
    async with pool.acquire() as conn:
        for op in ops:
            entry = stats[op.name]
            entry.rounds += 1
            started = work_clock()
            try:
                rows = await _run_op(conn, op)
            except RetentionQueryError as exc:
                entry.work_ms += (work_clock() - started) * 1000.0
                entry.errors += 1
                cause = exc.__cause__
                entry.last_error = (
                    type(cause).__name__ if cause is not None else "unknown"
                )
                entry.saturated = False
                if not isolate_errors:
                    raise
                LOG.warning(
                    "raw_retention_op_failed operation=%s error=%s; "
                    "isolated for this cycle, other ops continue",
                    op.name, entry.last_error,
                )
                continue
            entry.work_ms += (work_clock() - started) * 1000.0
            entry.rows += rows
            entry.saturated = rows >= op.batch_size
            if entry.saturated:
                saturated.append(op)
    return tuple(saturated)


def _op_stats_snapshot(
    stats: dict[str, _OpStats],
) -> dict[str, dict[str, int | float | bool | str | None]]:
    return {
        name: {
            "rows": entry.rows,
            "rounds": entry.rounds,
            "work_ms": round(entry.work_ms, 1),
            "saturated": entry.saturated,
            "errors": entry.errors,
            "last_error": entry.last_error,
        }
        for name, entry in stats.items()
    }


def format_op_stats(ops: dict) -> str:
    """Compact per-op breakdown for the cycle log line."""
    return ";".join(
        f"{name}:rows={entry['rows']},rounds={entry['rounds']},"
        f"work_ms={entry['work_ms']},saturated={entry['saturated']},"
        f"errors={entry['errors']}"
        for name, entry in ops.items()
    )


async def retention_cycle(
    pool: asyncpg.Pool, policy: RetentionPolicy, *,
    clock=time.monotonic, sleep=asyncio.sleep, work_clock=time.monotonic,
) -> dict[str, object]:
    """Repeat rounds until caught up or the budget is spent.

    The first round runs every op (expire then delete, one batch per
    status); following rounds re-run only the ops that returned a full
    batch, so a single backed-up status no longer re-probes every other
    status each round. While any op is saturated the cycle keeps working
    within the time budget, pausing between rounds for ROUND_PAUSE_RATIO
    x the round's duration so retention holds at most ~50% of disk
    bandwidth (see module docstring); the pause counts against the cycle
    budget. A failing op is isolated (recorded, skipped for the rest of
    the cycle) and counts as behind so the loop retries it on the behind
    cadence, while the other ops keep draining. Each batch is its own
    short SKIP LOCKED transaction, so ingestion is never blocked behind
    retention. The result carries per-op rows/rounds/work_ms/errors.
    """
    started = clock()
    ops = _all_ops(policy)
    stats = _new_op_stats(ops)
    rounds = 0
    behind = False
    while True:
        rounds += 1
        round_started = clock()
        saturated = await _run_ops_once(
            pool, ops, stats, isolate_errors=True, work_clock=work_clock,
        )
        behind = bool(saturated) or any(
            entry.errors for entry in stats.values()
        )
        if not saturated:
            break
        if clock() - started >= policy.cycle_budget_seconds:
            break
        await sleep(max(0.0, (clock() - round_started) * ROUND_PAUSE_RATIO))
        if clock() - started >= policy.cycle_budget_seconds:
            break
        # Only saturated ops are rescheduled; drained and failed ops wait
        # for the next cycle.
        ops = saturated
    snapshot = _op_stats_snapshot(stats)
    return {
        "expired": sum(
            entry.rows for name, entry in stats.items()
            if name.startswith("expire:")
        ),
        "deleted": sum(
            entry.rows for name, entry in stats.items()
            if name.startswith("delete:")
        ),
        "rounds": rounds,
        "behind": behind,
        "errors": sum(entry.errors for entry in stats.values()),
        "work_ms": round(sum(entry.work_ms for entry in stats.values()), 1),
        "ops": snapshot,
    }


async def _probe_old_rows(
    conn: asyncpg.Connection, *, name: str,
    status_windows: tuple[tuple[str, int], ...],
    cap: int, age_column: str = "received_at",
) -> int:
    """Capped count of old rows across ``status_windows``, probed per status.

    Each status is counted past its own window: sharing the shortest
    window across statuses (the old ``old_terminal`` shape) overcounted
    statuses with a longer window whenever the windows diverged.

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
    for status, window_seconds in status_windows:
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
    # old_decode_error is count-only visibility: decode_error rows are
    # decoder-bug evidence, never expired or deleted by this module. The
    # terminal retention window is only the "old" reference age.
    probes = (
        ("old_pending",
         tuple((status, policy.expiry_seconds)
               for status in PENDING_EXPIRY_STATUSES),
         "received_at"),
        ("old_terminal",
         (*((status, policy.retention_seconds)
            for status in RECEIVED_AT_DELETE_STATUSES),
          (FAILED_DECODE_STATUS, policy.failed_retention_seconds)),
         "received_at"),
        ("old_expired",
         ((EXPIRED_DECODE_STATUS, policy.expired_retention_seconds),),
         "last_decode_attempt_at"),
        ("old_decode_error",
         ((DECODE_ERROR_STATUS, policy.retention_seconds),),
         "received_at"),
    )
    counts: dict[str, int] = {}
    async with pool.acquire() as conn:
        for name, status_windows, age_column in probes:
            counts[name] = await _probe_old_rows(
                conn, name=name, status_windows=status_windows,
                cap=cap, age_column=age_column,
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
                "errors=%s work_ms=%s old_pending=%s old_terminal=%s "
                "old_expired=%s old_decode_error=%s disk_free_gib=%s ops=%s",
                result["expired"], result["deleted"], result["rounds"],
                result["behind"], result["errors"], result["work_ms"],
                backlog["old_pending"], backlog["old_terminal"],
                backlog["old_expired"], backlog["old_decode_error"],
                None if free_gib is None else round(free_gib, 2),
                format_op_stats(result["ops"]),
            )
            # old_decode_error is operator-review evidence retention cannot
            # drain; counting it here would blame retention for its growth.
            backlog_total = sum(
                value for name, value in backlog.items()
                if name != "old_decode_error"
            )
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
        "raw_retention_once expired=%s deleted=%s rounds=%s behind=%s "
        "errors=%s work_ms=%s ops=%s",
        result["expired"], result["deleted"], result["rounds"],
        result["behind"], result["errors"], result["work_ms"],
        format_op_stats(result["ops"]),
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
