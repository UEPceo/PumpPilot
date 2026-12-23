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
evidence), wallet-graph evidence/links and token launches. Those are
either bounded by trades, are the evidence the strategy authorizes
on, or need their own reviewed policy.

Batch 5 (2026-12-23) bounds three more growers in the same bounded
batches, each at a fixed floor window no env value can shorten:
terminal localnet intents at 30 d (pruned before observations, whose
reference guard they otherwise block for the whole 30 d), the three
quote tables at 30 d (live consumers read <=120 s; the calibration
counter reads newest-first capped at its requirement), and
acceptance events at the
existing 7 d -- replacing acceptance.py's probabilistic unbounded
DELETE on the insert path, which could delete an arbitrary backlog
inside a quote-serving request. PumpSwap quotes are append-only by
trigger; migration 147 lets that trigger pass DELETEs of rows older
than 30 d and nothing else.

Age indexes: snapshots (087) and observations (120) already had them;
migrations 125-127 add the missing ones for shadow outcomes, OHLCV
candles and transfer observations so every delete batch is an index
range, never a scan. Transfer observations age by ``received_at`` (when
we saw them), not ``observed_at`` (on-chain event time, which can be
years old for hydrated history).

Foreign keys (2026-12-20, the first night this loop ran): the windows
above were chosen per live consumer without checking the FK graph, and
the first delete batch timed out at 60 s and aborted every cycle, so
nothing was ever pruned. Shadow outcomes reference snapshots, candles
and observations; the candidate queue references snapshots. None of
those FK columns had an index, so each deleted snapshot cost a
sequential scan of the 2.2 M-row shadow table for the FK check, and
even indexed, a 48 h snapshot window inside a 7 d shadow window would
have failed on FK violations. Migrations 128-132 add the FK indexes
and 133-134 make the nullable provenance pointers (entry/exit
snapshot and candle, candidate latest snapshot) ``ON DELETE SET
NULL``: the label values live on the shadow row itself, and a pointer
to a pruned snapshot carries no evidence. Observations cannot use
that escape -- the shadow FK is its primary key -- so the shadow
window is capped at the observation window (default 72 h; the quality
consumer reads 48 h) and shadow rows are pruned first each round; a
``NOT EXISTS`` guard still skips observations referenced by shadow or
localnet intents. One table failing a round no longer aborts the
others: the error is recorded per table and the cycle reports it.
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
    # Static NOT EXISTS clauses (referencing the candidate row as
    # ``candidate``) for rows another table still points at through a
    # non-nullable FK; such rows are skipped until the referrer is
    # pruned. Nullable provenance FKs use ON DELETE SET NULL instead
    # (migrations 133-134) and need no guard.
    reference_guards: tuple[str, ...] = ()
    # Static extra predicate on the candidate row (e.g. terminal
    # status only); rows outside it are never retention candidates.
    extra_predicate: str = ""


# Order matters: shadow outcomes reference observations, snapshots and
# candles, so they are pruned first each round to release the
# observation guard below as early as possible.
DERIVED_TABLES = (
    DerivedTable(
        # Terminal localnet intents first (batch 5): they reference
        # observations through a non-nullable FK, so an unpruned
        # intent blocks its observation's pruning for the full
        # window; deleting the intent in the same round releases
        # the observation guard below. Only terminal rows
        # (completed/failed/expired) with a completion timestamp
        # age out at 30 d; queued/claimed and timestamp-less rows
        # are never deleted (fail-closed). The window is a floor:
        # env cannot shorten it below 30 d.
        name="paper_localnet_candidate_intents",
        env_var="COLLECTOR_LOCALNET_INTENT_RETENTION_HOURS",
        default_hours=24 * 30,
        min_hours=24 * 30,
        age_column="completed_at",
        age_is_epoch_ms=False,
        key_columns=("intent_id",),
        extra_predicate=(
            "candidate.status IN ('completed','failed','expired') "
            "AND candidate.completed_at IS NOT NULL"
        ),
    ),
    DerivedTable(
        name="paper_strategy_shadow_outcomes",
        env_var="COLLECTOR_SHADOW_RETENTION_HOURS",
        # Capped at the observation window by policy validation: the
        # shadow FK to observations is its primary key, so shadow rows
        # kept longer than observations would block their pruning.
        # The quality consumer reads 48 h (collector/strategy_quality.py).
        default_hours=72,
        min_hours=72,
        age_column="observed_at_ms",
        age_is_epoch_ms=True,
        key_columns=("account_id", "observation_id", "horizon_seconds"),
    ),
    DerivedTable(
        name="collector_market_snapshots",
        env_var="COLLECTOR_SNAPSHOT_RETENTION_HOURS",
        default_hours=48,
        min_hours=24,
        age_column="observed_at",
        age_is_epoch_ms=False,
        key_columns=("snapshot_id",),
        # Shadow entry/exit FKs are ON DELETE SET NULL (133), but the
        # label_source check requires them NOT NULL for dexscreener
        # rows, so SET NULL raises CheckViolation and the whole batch
        # rolls back (seen in production 2026-12-20). Skip snapshots
        # a shadow row still references; they are released when the
        # shadow row itself is pruned. Candidate-queue SET NULL has
        # no such check and needs no guard.
        reference_guards=(
            "NOT EXISTS (SELECT 1 FROM paper_strategy_shadow_outcomes ref "
            "WHERE ref.entry_snapshot_id = candidate.snapshot_id)",
            "NOT EXISTS (SELECT 1 FROM paper_strategy_shadow_outcomes ref "
            "WHERE ref.exit_snapshot_id = candidate.snapshot_id)",
        ),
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
        reference_guards=(
            "NOT EXISTS (SELECT 1 FROM paper_strategy_shadow_outcomes ref "
            "WHERE ref.account_id = candidate.account_id "
            "AND ref.observation_id = candidate.observation_id)",
            "NOT EXISTS (SELECT 1 FROM paper_localnet_candidate_intents ref "
            "WHERE ref.account_id = candidate.account_id "
            "AND ref.observation_id = candidate.observation_id)",
        ),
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
        # The shadow label_source check requires both candle timestamps
        # and timeframe_seconds for GeckoTerminal labels. Composite
        # ON DELETE SET NULL (133) would null all three FK columns and
        # violate that check, rolling back the whole candle batch.
        # Keep referenced candles until their shadow outcome is pruned.
        reference_guards=(
            "NOT EXISTS (SELECT 1 FROM paper_strategy_shadow_outcomes ref "
            "WHERE ref.pair_address = candidate.pair_address "
            "AND ref.candle_timeframe_seconds = candidate.timeframe_seconds "
            "AND ref.entry_candle_opened_at = candidate.candle_opened_at)",
            "NOT EXISTS (SELECT 1 FROM paper_strategy_shadow_outcomes ref "
            "WHERE ref.pair_address = candidate.pair_address "
            "AND ref.candle_timeframe_seconds = candidate.timeframe_seconds "
            "AND ref.exit_candle_opened_at = candidate.candle_opened_at)",
        ),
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
    # Quotes at a fixed 30 d floor (batch 5), bounded batches like
    # every table here. One shared env knob; it cannot shorten the
    # window. PumpSwap deletes pass its append-only trigger only
    # past 30 d (migration 147).
    DerivedTable(
        name="pumpfun_curve_quotes",
        env_var="COLLECTOR_QUOTE_RETENTION_HOURS",
        default_hours=24 * 30,
        min_hours=24 * 30,
        age_column="observed_at",
        age_is_epoch_ms=False,
        key_columns=("quote_id",),
    ),
    DerivedTable(
        name="collector_jupiter_route_quotes",
        env_var="COLLECTOR_QUOTE_RETENTION_HOURS",
        default_hours=24 * 30,
        min_hours=24 * 30,
        age_column="observed_at",
        age_is_epoch_ms=False,
        key_columns=("quote_id",),
    ),
    DerivedTable(
        name="pumpfun_pumpswap_quotes",
        env_var="COLLECTOR_QUOTE_RETENTION_HOURS",
        default_hours=24 * 30,
        min_hours=24 * 30,
        age_column="observed_at",
        age_is_epoch_ms=False,
        key_columns=("quote_id",),
    ),
    DerivedTable(
        # Acceptance instrumentation at its existing 7 d window,
        # pruned here in bounded batches instead of the former
        # probabilistic unbounded DELETE inside record_acceptance_
        # event (batch 5).
        name="collector_acceptance_events",
        env_var="COLLECTOR_ACCEPTANCE_RETENTION_HOURS",
        default_hours=24 * 7,
        min_hours=24 * 7,
        age_column="recorded_at",
        age_is_epoch_ms=False,
        key_columns=("id",),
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
    if (
        windows["paper_strategy_shadow_outcomes"]
        > windows["paper_strategy_observations"]
    ):
        # Shadow rows reference observations through their primary key;
        # a longer shadow window would block observation pruning behind
        # the reference guard instead of bounding either table. Clamp
        # instead of failing: a stale COLLECTOR_SHADOW_RETENTION_HOURS
        # in deployment/.env (the pre-2026-12-20 default was 168, and
        # the deploy script does not rewrite .env) must not crash-loop
        # this task and disable all derived pruning again.
        LOG.warning(
            "derived_retention_shadow_window_clamped shadow_hours=%s "
            "observation_hours=%s",
            windows["paper_strategy_shadow_outcomes"],
            windows["paper_strategy_observations"],
        )
        windows["paper_strategy_shadow_outcomes"] = windows[
            "paper_strategy_observations"
        ]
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
            f"candidate.{table.age_column} < "
            "(EXTRACT(EPOCH FROM now()) * 1000)::bigint - ($1::bigint * 3600000)"
        )
    else:
        cutoff = (
            f"candidate.{table.age_column} < "
            "now() - ($1::int * interval '1 hour')"
        )
    guards = "".join(
        f"\n               AND {guard}" for guard in table.reference_guards
    )
    if table.extra_predicate:
        guards += f"\n               AND {table.extra_predicate}"
    keys = ", ".join(
        f"candidate.{column}" for column in table.key_columns
    )
    join = " AND ".join(
        f"target.{column} = doomed.{column}" for column in table.key_columns
    )
    return f"""WITH doomed AS (
             SELECT {keys} FROM {table.name} AS candidate
             WHERE {cutoff}{guards}
             ORDER BY candidate.{table.age_column}
             LIMIT $2
             FOR UPDATE SKIP LOCKED
           )
           DELETE FROM {table.name} AS target
           USING doomed
           WHERE {join}
           RETURNING target.{table.key_columns[0]}"""


async def _delete_round(
    pool: asyncpg.Pool, policy: DerivedRetentionPolicy
) -> tuple[dict[str, int], bool, dict[str, str]]:
    """Delete one batch per table.

    Returns (deleted per table, saturated, errors per table). A table
    that fails (timeout, FK surprise) is recorded and skipped for this
    round instead of aborting the round: on 2026-12-20 the snapshot
    batch timed out first every cycle and no derived table was pruned
    at all. The failed table counts as behind so the loop retries on
    the behind cadence and the cycle log names it.
    """
    deleted: dict[str, int] = {}
    errors: dict[str, str] = {}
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
                errors[table.name] = type(exc).__name__
                deleted[table.name] = 0
                saturated = True
                continue
            deleted[table.name] = len(rows)
            saturated = saturated or len(rows) >= policy.batch_size
    return deleted, saturated, errors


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
    errors: dict[str, str] = {}
    rounds = 0
    behind = False
    while True:
        rounds += 1
        round_started = clock()
        deleted, saturated, round_errors = await _delete_round(pool, policy)
        for name, count in deleted.items():
            totals[name] += count
        errors.update(round_errors)
        behind = saturated
        if not behind:
            break
        if clock() - started >= policy.cycle_budget_seconds:
            break
        await sleep(max(0.0, (clock() - round_started) * ROUND_PAUSE_RATIO))
        if clock() - started >= policy.cycle_budget_seconds:
            break
    return {
        "deleted": totals,
        "rounds": rounds,
        "behind": behind,
        "errors": errors,
    }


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
                "derived_retention_cycle deleted=%s rounds=%s behind=%s "
                "errors=%s",
                result["deleted"],
                result["rounds"],
                result["behind"],
                result["errors"],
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
