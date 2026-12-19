"""Bound derived-table growth so the collector can run unattended.

Incident that shaped this module (2026-12-19): the monitor raised a
critical disk alert at 86.4% (13.9 GB free) and the disk kept falling to
90% while a pre-deploy ``pg_dump`` ran for 1 h 45 min. The dump was only
the trigger. The structural cause is that every derived table written by
ingestion/observation had *no* retention at all -- ``n_tup_del = 0`` on
all of them -- while their combined inflow measured that evening was
~4.5 GB/day:

============================  ==========  ============  ==================
table                         size        inflow/min    live window needed
============================  ==========  ============  ==================
paper_strategy_observations   8.3 GB      ~390          shadow labels 72 h
collector_market_snapshots    6.8 GB      ~560          <= 1 h evidence
collector_ohlcv_candles       4.0 GB      ~40           72 h labels + exit
collector_transfer_obs.       1.8 GB      ~145          funding graph days
paper_strategy_shadow_outcomes 1.3 GB     ~145          quality 48 h
============================  ==========  ============  ==================

Raw notifications already have bounded retention
(``collector.raw_retention``); this loop applies the same discipline to
the derived tables: per-table age windows with floors that protect the
live consumers above, bounded ``SKIP LOCKED`` batches, rounds repeated
within a time budget while saturated, and a pause equal to the round's
own duration so retention holds at most ~50% of disk bandwidth (the
2026-12-16 IO lesson). Each batch is its own short transaction, so
ingestion is never blocked behind retention.

Deliberately not touched: the PAPER ledger (accounts, positions, fills,
decisions), live controls, decoded events/sources (dual-provider
evidence), quotes, wallet-graph evidence/links and token launches.
Those are either bounded by trades, are the evidence the strategy
authorizes on, or need their own reviewed policy. Their growth is an
order of magnitude below the tables above; if that changes, extend
``DERIVED_TABLES`` with a window justified by a live consumer, not by
disk pressure alone.

Age indexes: snapshots (087) and observations (120) already had them;
migrations 125-127 add the missing ones for shadow outcomes, OHLCV
candles and transfer observations so every delete batch is an index
range, never a scan. Transfer observations age by ``received_at`` (when
we saw them), not ``observed_at`` (on-chain event time, which can be
years old for hydrated history).
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass

import asyncpg

LOG = logging.getLogger("pumppilot.derived_retention")

QUERY_TIMEOUT_SECONDS = 60
ROUND_PAUSE_RATIO = 1.0
BEHIND_CYCLE_SLEEP_SECONDS = 60
CAUGHT_UP_CYCLE_SLEEP_SECONDS = 300
DEFAULT_BATCH_SIZE = 1000
MAX_BATCH_SIZE = 5000
DEFAULT_CYCLE_BUDGET_SECONDS = 60
MIN_CYCLE_BUDGET_SECONDS = 5
MAX_CYCLE_BUDGET_SECONDS = 300
MAX_WINDOW_HOURS = 24 * 30


@dataclass(frozen=True)
class DerivedTable:
    """One retention-bound table. All fields are static, reviewed SQL."""

    name: str
    env_var: str
    default_hours: int
    min_hours: int
    age_column: str
    age_is_epoch_ms: bool
    key_columns: tuple[str, ...]


DERIVED_TABLES = (
    DerivedTable(
        name="collector_market_snapshots",
        env_var="COLLECTOR_SNAPSHOT_RETENTION_HOURS",
        default_hours=48,
        min_hours=24,
        age_column="observed_at",
        age_is_epoch_ms=False,
        key_columns=("snapshot_id",),
    ),
    DerivedTable(
        name="paper_strategy_observations",
        env_var="COLLECTOR_OBSERVATION_RETENTION_HOURS",
        default_hours=72,
        # Shadow labeling reads observations up to 72 h back
        # (collector/shadow_outcomes.py); never prune inside that window.
        min_hours=72,
        age_column="observed_at_ms",
        age_is_epoch_ms=True,
        key_columns=("account_id", "observation_id"),
    ),
    DerivedTable(
        name="paper_strategy_shadow_outcomes",
        env_var="COLLECTOR_SHADOW_RETENTION_HOURS",
        default_hours=24 * 7,
        min_hours=72,
        age_column="observed_at_ms",
        age_is_epoch_ms=True,
        key_columns=("account_id", "observation_id", "horizon_seconds"),
    ),
    DerivedTable(
        name="collector_ohlcv_candles",
        env_var="COLLECTOR_OHLCV_RETENTION_HOURS",
        default_hours=24 * 14,
        # 72 h shadow labeling plus the exit-candle horizon after it.
        min_hours=96,
        age_column="candle_opened_at",
        age_is_epoch_ms=False,
        key_columns=("pair_address", "timeframe_seconds", "candle_opened_at"),
    ),
    DerivedTable(
        name="collector_transfer_observations",
        env_var="COLLECTOR_TRANSFER_RETENTION_HOURS",
        default_hours=24 * 7,
        min_hours=48,
        age_column="received_at",
        age_is_epoch_ms=False,
        key_columns=("signature", "event_index", "program_id", "provider_id"),
    ),
)


@dataclass(frozen=True)
class DerivedRetentionPolicy:
    windows_hours: dict[str, int]
    batch_size: int
    cycle_budget_seconds: int


def _env_int(env: dict[str, str], name: str, default: int) -> int:
    try:
        return int(env.get(name, str(default)))
    except ValueError as exc:
        raise RuntimeError("derived_retention_configuration_invalid") from exc


def derived_retention_policy_from_env(
    environ: dict[str, str] | None = None,
) -> DerivedRetentionPolicy:
    """Bundle every derived-retention knob; invalid values fail closed."""
    env = os.environ if environ is None else environ
    windows: dict[str, int] = {}
    for table in DERIVED_TABLES:
        hours = _env_int(env, table.env_var, table.default_hours)
        if not table.min_hours <= hours <= MAX_WINDOW_HOURS:
            raise RuntimeError(
                f"derived_retention_hours_out_of_range:{table.name}"
            )
        windows[table.name] = hours
    batch = _env_int(
        env, "COLLECTOR_DERIVED_RETENTION_BATCH", DEFAULT_BATCH_SIZE
    )
    if not 1 <= batch <= MAX_BATCH_SIZE:
        raise RuntimeError("derived_retention_batch_out_of_range")
    budget = _env_int(
        env,
        "COLLECTOR_DERIVED_RETENTION_CYCLE_BUDGET_SECONDS",
        DEFAULT_CYCLE_BUDGET_SECONDS,
    )
    if not MIN_CYCLE_BUDGET_SECONDS <= budget <= MAX_CYCLE_BUDGET_SECONDS:
        raise RuntimeError("derived_retention_cycle_budget_out_of_range")
    return DerivedRetentionPolicy(
        windows_hours=windows,
        batch_size=batch,
        cycle_budget_seconds=budget,
    )


def delete_batch_sql(table: DerivedTable) -> str:
    """Oldest-first bounded delete for one table (static identifiers only)."""
    if table.age_is_epoch_ms:
        cutoff = (
            f"{table.age_column} < "
            "(EXTRACT(EPOCH FROM now()) * 1000)::bigint - ($1::bigint * 3600000)"
        )
    else:
        cutoff = f"{table.age_column} < now() - ($1::int * interval '1 hour')"
    keys = ", ".join(table.key_columns)
    join = " AND ".join(
        f"target.{column} = doomed.{column}" for column in table.key_columns
    )
    return f"""WITH doomed AS (
             SELECT {keys} FROM {table.name}
             WHERE {cutoff}
             ORDER BY {table.age_column}
             LIMIT $2
             FOR UPDATE SKIP LOCKED
           )
           DELETE FROM {table.name} AS target
           USING doomed
           WHERE {join}
           RETURNING target.{table.key_columns[0]}"""


async def _delete_round(
    pool: asyncpg.Pool, policy: DerivedRetentionPolicy
) -> tuple[dict[str, int], bool]:
    """Delete one batch per table. Returns (deleted per table, saturated)."""
    deleted: dict[str, int] = {}
    saturated = False
    async with pool.acquire() as conn:
        for table in DERIVED_TABLES:
            try:
                rows = await conn.fetch(
                    delete_batch_sql(table),
                    policy.windows_hours[table.name],
                    policy.batch_size,
                    timeout=QUERY_TIMEOUT_SECONDS,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise RuntimeError(
                    f"derived_retention_query_failed table={table.name}"
                ) from exc
            deleted[table.name] = len(rows)
            saturated = saturated or len(rows) >= policy.batch_size
    return deleted, saturated


async def derived_retention_cycle(
    pool: asyncpg.Pool,
    policy: DerivedRetentionPolicy,
    *,
    clock=time.monotonic,
    sleep=asyncio.sleep,
) -> dict[str, object]:
    """Repeat delete rounds until caught up or the budget is spent."""
    started = clock()
    totals: dict[str, int] = {table.name: 0 for table in DERIVED_TABLES}
    rounds = 0
    behind = False
    while True:
        rounds += 1
        round_started = clock()
        deleted, saturated = await _delete_round(pool, policy)
        for name, count in deleted.items():
            totals[name] += count
        behind = saturated
        if not behind:
            break
        if clock() - started >= policy.cycle_budget_seconds:
            break
        await sleep(max(0.0, (clock() - round_started) * ROUND_PAUSE_RATIO))
        if clock() - started >= policy.cycle_budget_seconds:
            break
    return {"deleted": totals, "rounds": rounds, "behind": behind}


async def derived_retention_loop(pool: asyncpg.Pool) -> None:
    policy = derived_retention_policy_from_env()
    LOG.info(
        "derived_retention_started windows_hours=%s batch=%s "
        "cycle_budget_seconds=%s",
        policy.windows_hours,
        policy.batch_size,
        policy.cycle_budget_seconds,
    )
    while True:
        try:
            result = await derived_retention_cycle(pool, policy)
            LOG.info(
                "derived_retention_cycle deleted=%s rounds=%s behind=%s",
                result["deleted"],
                result["rounds"],
                result["behind"],
            )
            await asyncio.sleep(
                BEHIND_CYCLE_SLEEP_SECONDS
                if result["behind"]
                else CAUGHT_UP_CYCLE_SLEEP_SECONDS
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("derived_retention_cycle_failed")
            await asyncio.sleep(BEHIND_CYCLE_SLEEP_SECONDS)
