"""Graduated-token shadow queue (M3, entry-discovery analysis system).

Measurement only. The curve funnel's measured failure mode is
simultaneity at birth: the modal curve candidate is missing four
evidence pieces at once, two of them structural in the first minutes
of life (no DEX pair yet, no candle history possible). Graduated
PumpSwap tokens already pass in front of the collector's sensors
(~915 mints/day in ``collector_market_snapshots``, ~524 of them with
hourly volume >= $10k on 2026-12-27), but they are never turned into
candidates, so their conversion under the same gates cannot be
measured from inside. M3 measures it, in shadow, for the 7-day
window the operator authorized on 2026-12-27:

* The universe is the PumpSwap mints whose latest market snapshot
  (<= 30 min old) reports ``volume_h1_usd`` at or above the floor.
  Everything is read from rows already in PostgreSQL: no provider
  calls, no new quotas. A gate whose evidence would require a new
  call simply reads as missing, exactly as it does for curve
  candidates whose producers have not supplied it.
* Each selected mint's evidence row is built with the SAME SQL
  aggregates candidate discovery uses (dual-provider reconciled
  flow, contiguous candle suffix on the sticky pair, wallet graph,
  launch metadata, launch checkpoint risk/sell-quote) and judged by
  the UNMODIFIED discovery router, ``assess_candidate``. The verdict
  (candidate_state, missing_evidence, preselection_score,
  engine_handoff) and the raw per-gate values are persisted to
  ``paper_graduated_shadow_observations`` (migration 161) with the
  inseparable label ``cohort_source='graduated_shadow'`` and
  ``shadow_authorizes=false`` pinned by a database CHECK.

There is no route from this module to authorization: it never
writes ``paper_candidate_queue``, decisions, intents, positions or
edge outcomes, and nothing reads its table on an authorization
path. ``engine_handoff=true`` on a shadow row means only "this
mint's preselection evidence was complete at this instant" -- the
M1 daily report's "profundas sombra". The measurement window is the
``paper_graduated_shadow_mode`` singleton: seeded enabled at
migration time with a 7-day window; the loop disables the row
itself when the window elapses, and the
``COLLECTOR_GRADUATED_SHADOW_ENABLED`` env switch (default on) is
the operator kill switch.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from collector.candidate_discovery import (
    EXCLUDED_QUOTE_MINTS, assess_candidate)
from collector.gecko_ohlcv import (
    contiguous_candle_suffix_sql, sticky_best_pair_sql)
from collector import hourly_profile
from collector.provider_pair import configured_provider_ids

LOG = logging.getLogger("pumppilot.graduated_shadow")

SHADOW_COHORT_SOURCE = "graduated_shadow"
SHADOW_MARKET_VENUE = "pumpswap"

# Universe floor from the terrain dossier (2026-12-27): of the ~915
# PumpSwap mints seen per day, ~524 carry hourly volume >= $10k.
# Below the floor the flow pieces are structurally absent and the
# evaluation would measure the floor, not the terrain.
MIN_VOLUME_H1_USD = Decimal("10000")
UNIVERSE_SNAPSHOT_MAX_AGE_MINUTES = 30
# A shadow verdict is a sample of a 5-minute flow window: re-judging
# the same mint every cycle would mostly re-measure the same window.
# 45 minutes spaces samples across distinct flow/candle windows
# while still following an intraday momentum episode.
REEVALUATION_MINUTES = 45
CYCLE_LIMIT = 40
CYCLE_INTERVAL_SECONDS = 300.0
FETCH_TIMEOUT_SECONDS = 60


def graduated_shadow_enabled(environ: dict | None = None) -> bool:
    """Env master switch; default on (the measurement is authorized).

    Anything but an explicit false value keeps it on, mirroring the
    fail-open-for-telemetry convention of the other shadow loops:
    the DB mode row is the durable control, this switch only stops
    the loop from being registered at all.
    """
    raw = (environ or os.environ).get("COLLECTOR_GRADUATED_SHADOW_ENABLED")
    if raw is None:
        return True
    return raw.strip().lower() not in {"false", "0", "no", "off"}


def _bounded_float(raw: str | None, default: float,
                   low: float, high: float, name: str) -> float:
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError:
        raise RuntimeError(name)
    if not low <= value <= high:
        raise RuntimeError(name)
    return value


def _bounded_int(raw: str | None, default: int,
                 low: int, high: int, name: str) -> int:
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise RuntimeError(name)
    if not low <= value <= high:
        raise RuntimeError(name)
    return value


def cycle_interval_seconds(environ: dict | None = None) -> float:
    env = environ or os.environ
    return _bounded_float(
        env.get("COLLECTOR_GRADUATED_SHADOW_INTERVAL_SECONDS"),
        CYCLE_INTERVAL_SECONDS, 60.0, 1800.0,
        "collector_graduated_shadow_interval_seconds_invalid")


def cycle_limit(environ: dict | None = None) -> int:
    env = environ or os.environ
    return _bounded_int(
        env.get("COLLECTOR_GRADUATED_SHADOW_CYCLE_LIMIT"),
        CYCLE_LIMIT, 1, 200,
        "collector_graduated_shadow_cycle_limit_invalid")


def reevaluation_minutes(environ: dict | None = None) -> int:
    env = environ or os.environ
    return _bounded_int(
        env.get("COLLECTOR_GRADUATED_SHADOW_REEVALUATION_MINUTES"),
        REEVALUATION_MINUTES, 5, 24 * 60,
        "collector_graduated_shadow_reevaluation_minutes_invalid")


def effective_cycle_limit(environ: dict | None = None, *, now=None) -> int:
    """Cycle limit under the hourly intensity profile.

    The env-configured base is scaled WITH the CET multiplier and
    kept inside the same [1, 200] range the base validates against,
    so peak hours judge more graduated mints per 300 s cycle and
    trough hours fewer -- same daily total, better placed.
    """
    env = environ or os.environ
    return hourly_profile.scaled_work(
        cycle_limit(env), minimum=1, maximum=200,
        now=now, environ=env)


def effective_reevaluation_minutes(environ: dict | None = None,
                                   *, now=None) -> int:
    """Re-evaluation spacing under the hourly intensity profile.

    Scales AGAINST the multiplier inside the base's own [5, 1440]
    range: peak hours re-judge a mint sooner (momentum episodes are
    followed while they are live), trough hours later.
    """
    env = environ or os.environ
    return int(round(hourly_profile.scaled_due_seconds(
        reevaluation_minutes(env), minimum=5, maximum=24 * 60,
        now=now, environ=env)))


def min_volume_h1_usd(environ: dict | None = None) -> Decimal:
    env = environ or os.environ
    raw = env.get("COLLECTOR_GRADUATED_SHADOW_MIN_VOLUME_H1_USD")
    if raw is None or raw == "":
        return MIN_VOLUME_H1_USD
    try:
        value = Decimal(raw)
    except Exception:
        raise RuntimeError(
            "collector_graduated_shadow_min_volume_h1_usd_invalid")
    if not value.is_finite() or value < 0:
        raise RuntimeError(
            "collector_graduated_shadow_min_volume_h1_usd_invalid")
    return value


def shadow_window_open(mode: dict | None, *,
                       now: datetime | None = None) -> bool:
    """True while the authorized measurement window is running.

    ``mode`` is the paper_graduated_shadow_mode singleton as a dict
    (enabled, window_started_at, window_days). A missing row, a
    disabled row, or an elapsed window all read closed; the loop
    latches the elapsed case into the row so the state is durable
    and auditable, not recomputed forever.
    """
    if not mode or not mode.get("enabled"):
        return False
    started = mode.get("window_started_at")
    if started is None:
        return False
    days = mode.get("window_days") or 7
    current = now or datetime.now(timezone.utc)
    return current < started + timedelta(days=int(days))


def shadow_window_elapsed(mode: dict | None, *,
                          now: datetime | None = None) -> bool:
    """Enabled once, window over: the loop self-disables on this."""
    if not mode or not mode.get("enabled"):
        return False
    started = mode.get("window_started_at")
    if started is None:
        return True
    days = mode.get("window_days") or 7
    current = now or datetime.now(timezone.utc)
    return current >= started + timedelta(days=int(days))


# The evidence build mirrors candidate discovery's fetch SQL piece
# for piece (same CTE aggregates, same sticky-pair candle suffix,
# same dual-provider flow proof, same launch/checkpoint laterals);
# only the `selected` universe differs: PumpSwap snapshot mints at
# or above the flow floor, rotated by least-recent shadow verdict.
# Batch 60: within the due set, selection prefers mints that can
# actually be judged complete -- a complete launch record first,
# then the freshest universe snapshot. The measured universe is
# mostly unjudgeable on those two pieces alone (launch partial for
# ~80% of graduated mints, whose creates predate dual decode
# coverage; snapshot age a phase lottery against the 75 s gate), so
# least-recent-first rotation spent most cycles re-measuring the
# tracking gap instead of the terrain's conversion. The preference
# only orders the same bounded picks; every due mint still rotates
# in, and each persisted row remains a full honest evaluation.
# $1 = min volume_h1_usd, $2 = excluded quote mints,
# $3 = reevaluation minutes, $4 = cycle limit, $5 = provider ids.
EVIDENCE_SQL = f"""
    WITH latest_snapshots AS MATERIALIZED (
             SELECT DISTINCT ON (token_mint)
                    token_mint,pair_address,volume_h1_usd,observed_at
             FROM collector_market_snapshots
             WHERE dex_id='pumpswap' AND target_is_base=TRUE
               AND observed_at >= now()-($6::int*interval '1 minute')
             ORDER BY token_mint,observed_at DESC,snapshot_id DESC
           ),
           universe AS MATERIALIZED (
             SELECT token_mint,pair_address,volume_h1_usd,observed_at
             FROM latest_snapshots
             WHERE volume_h1_usd >= $1
               AND token_mint <> ALL($2::text[])
           ),
           selected AS MATERIALIZED (
             SELECT u.token_mint AS mint,u.pair_address,
                    u.volume_h1_usd,
                    (SELECT max(o.observed_at)
                     FROM paper_graduated_shadow_observations o
                     WHERE o.mint=u.token_mint) AS last_eval_at
             FROM universe u
             LEFT JOIN token_launches t ON t.mint=u.token_mint
             WHERE NOT EXISTS (
               SELECT 1 FROM paper_graduated_shadow_observations o
               WHERE o.mint=u.token_mint
                 AND o.observed_at >= now()-($3::int*interval '1 minute'))
             ORDER BY (t.completeness='complete') DESC,
                      u.observed_at DESC,
                      last_eval_at ASC NULLS FIRST,
                      u.volume_h1_usd DESC,u.token_mint ASC
             LIMIT $4
           ),
           recent_flow_events AS MATERIALIZED (
             SELECT e.mint,e.signature,e.event_index,e.program_id,
                    e.actor_wallet,e.relation,e.slot
             FROM selected r
             JOIN collector_decoded_events e ON e.mint=r.mint
             WHERE e.relation IN ('bought','sold')
               AND COALESCE(e.observed_at,e.received_at) >= now()-interval '5 minutes'
               AND COALESCE(e.observed_at,e.received_at) <= now()
           ),
           flow AS (
             SELECT e.mint AS token_mint,
                    count(DISTINCT (e.signature,e.event_index,e.program_id)) AS event_count,
                    count(DISTINCT e.actor_wallet) FILTER (WHERE e.relation='bought') AS buyers,
                    count(DISTINCT e.actor_wallet) FILTER (WHERE e.relation='sold') AS sellers
             FROM recent_flow_events e
             JOIN collector_event_balance_deltas d
               ON d.signature=e.signature AND d.event_index=e.event_index
              AND d.program_id=e.program_id AND d.mint=e.mint
              AND d.actor_wallet=e.actor_wallet AND d.relation=e.relation
              AND d.direction_consistent=TRUE
              AND d.balance_status IN ('complete','quote_delta_missing')
              AND ((e.relation='bought' AND d.token_delta_raw>0)
                   OR (e.relation='sold' AND d.token_delta_raw<0))
             WHERE (SELECT count(DISTINCT s.provider_id)
                    FROM collector_decoded_event_sources s
                    WHERE s.signature=e.signature AND s.event_index=e.event_index
                      AND s.program_id=e.program_id
                      AND s.provider_id=ANY($5::text[]) AND s.slot=e.slot
                      AND s.mint=e.mint AND s.actor_wallet=e.actor_wallet
                      AND s.relation=e.relation) = 2
             GROUP BY e.mint
           ),
           candles AS (
             SELECT r.mint AS token_mint,
                    {contiguous_candle_suffix_sql('r.mint', 's.pair_address')}
                      AS candle_count
             FROM selected r
             LEFT JOIN LATERAL ({sticky_best_pair_sql('r.mint')})
               s ON TRUE
           ),
           graph AS (
             SELECT r.mint,
                    COUNT(DISTINCT g.id) AS edge_count,
                    COUNT(DISTINCT CASE WHEN g.from_entity_id=r.mint
                                        THEN g.to_entity_id ELSE g.from_entity_id END) AS connected_wallets,
                    COALESCE(SUM(g.event_count),0) AS event_count,
                    COUNT(DISTINCT g.relation) AS relation_types,
                    MAX(g.last_seen_at) AS latest_event_at,
                    CASE WHEN EXISTS (
                      SELECT 1 FROM wallet_graph_evidence e
                      JOIN wallet_graph_edges ge ON ge.id=e.edge_id
                       AND (ge.from_entity_id=r.mint OR ge.to_entity_id=r.mint)
                      JOIN collector_decoded_events de
                        ON de.signature=e.signature AND de.event_index=e.event_index
                        AND (e.program_id IS NULL OR de.program_id=e.program_id)
                      JOIN collector_decoded_event_sources s
                        ON s.signature=de.signature AND s.event_index=de.event_index
                       AND s.program_id=de.program_id AND s.provider_id=ANY($5::text[])
                       AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                       AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                      GROUP BY de.program_id
                      HAVING COUNT(DISTINCT s.provider_id)=2
                    ) THEN 1 ELSE 0 END AS evidence_count
             FROM selected r
             JOIN (
               SELECT r2.mint,g.id,g.from_entity_id,g.to_entity_id,
                      g.event_count,g.relation,g.last_seen_at
               FROM selected r2
               JOIN wallet_graph_edges g ON g.from_entity_id=r2.mint
               UNION ALL
               SELECT r2.mint,g.id,g.from_entity_id,g.to_entity_id,
                      g.event_count,g.relation,g.last_seen_at
               FROM selected r2
               JOIN wallet_graph_edges g ON g.to_entity_id=r2.mint
                AND g.from_entity_id<>r2.mint
             ) g ON g.mint=r.mint
             GROUP BY r.mint
           )
           SELECT r.mint,r.pair_address,r.volume_h1_usd::text AS universe_volume_h1_usd,
                  m.snapshot_id,m.price_usd::text,m.liquidity_usd::text,
                  CASE WHEN m.observed_at IS NULL THEN NULL
                       ELSE (EXTRACT(EPOCH FROM (now()-m.observed_at))*1000)::BIGINT END AS market_data_age_ms,
                  COALESCE(f.event_count,0) AS dual_provider_flow_events,
                  COALESCE(f.buyers,0) AS unique_buyers_5m,
                  COALESCE(f.sellers,0) AS unique_sellers_5m,
                  COALESCE(c.candle_count,0) AS candles_1m_count,
                  COALESCE(g.edge_count,0) AS graph_edge_count,
                  COALESCE(g.connected_wallets,0) AS graph_connected_wallets,
                  COALESCE(g.event_count,0) AS graph_event_count,
                  COALESCE(g.relation_types,0) AS graph_relation_types,
                  COALESCE(g.evidence_count,0) AS graph_evidence_count,
                  CASE WHEN g.latest_event_at IS NULL THEN NULL
                       ELSE (EXTRACT(EPOCH FROM (now()-g.latest_event_at))*1000)::BIGINT END AS graph_latest_event_age_ms,
                  COALESCE(t.completeness,'partial') AS launch_completeness,
                  COALESCE(k.completeness,'partial') AS checkpoint_completeness,
                  k.sell_quote_available,k.sell_quote_age_ms,
                  k.sell_depth_to_position_ratio,k.sell_price_impact_pct,
                  k.creator_sold_supply_pct,k.related_wallet_sold_supply_pct,
                  k.top1_holder_pct,k.top5_holder_pct,k.top10_holder_pct
           FROM selected r
           LEFT JOIN LATERAL (
             SELECT snapshot_id,price_usd,liquidity_usd,observed_at
             FROM collector_market_snapshots m0
             WHERE m0.token_mint=r.mint AND m0.target_is_base=TRUE
             ORDER BY m0.observed_at DESC,m0.snapshot_id DESC LIMIT 1
           ) m ON TRUE
           LEFT JOIN flow f ON f.token_mint=r.mint
           LEFT JOIN candles c ON c.token_mint=r.mint
           LEFT JOIN graph g ON g.mint=r.mint
           LEFT JOIN token_launches t ON t.mint=r.mint
           LEFT JOIN LATERAL (
             SELECT completeness,sell_quote_available,sell_quote_age_ms,
                    sell_depth_to_position_ratio,sell_price_impact_pct,
                    creator_sold_supply_pct,related_wallet_sold_supply_pct,
                    top1_holder_pct,top5_holder_pct,top10_holder_pct
             FROM launch_checkpoints k0
             WHERE k0.mint=r.mint
             ORDER BY k0.captured_at DESC,k0.checkpoint_name DESC LIMIT 1
           ) k ON TRUE
           ORDER BY r.volume_h1_usd DESC,r.mint ASC"""

INSERT_SQL = """INSERT INTO paper_graduated_shadow_observations
                   (cohort_source,shadow_authorizes,mint,pair_address,
                    market_venue,candidate_state,engine_handoff,
                    preselection_score,missing_evidence,
                    market_data_age_ms,dual_provider_flow_events,
                    unique_buyers_5m,unique_sellers_5m,candles_1m_count,
                    graph_edge_count,graph_evidence_count,
                    launch_completeness,volume_h1_usd,liquidity_usd,
                    evidence)
                VALUES ('graduated_shadow',FALSE,$1,$2,'pumpswap',$3,$4,
                        $5,$6::jsonb,$7,$8,$9,$10,$11,$12,$13,$14,
                        $15::numeric,$16::numeric,$17::jsonb)"""

MODE_SQL = """SELECT enabled,window_started_at,window_days,disabled_at,
                     disabled_reason
              FROM paper_graduated_shadow_mode WHERE id=1"""

DISABLE_ELAPSED_SQL = """UPDATE paper_graduated_shadow_mode
                         SET enabled=FALSE,disabled_at=now(),
                             disabled_reason='measurement_window_elapsed',
                             updated_at=now()
                         WHERE id=1 AND enabled=TRUE"""


def _json_safe(value: Any) -> Any:
    """Convert an asyncpg evidence row value to a JSON-safe value."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def evidence_payload(row: dict) -> dict:
    """The full evidence row as persisted, honestly typed as shadow."""
    payload = {key: _json_safe(value) for key, value in row.items()}
    payload["source"] = "collector_graduated_shadow"
    payload["cohort_source"] = SHADOW_COHORT_SOURCE
    payload["shadow_authorizes"] = False
    return payload


def shadow_insert_args(rows: list[dict]) -> list[tuple]:
    """Judge each evidence row with the unmodified discovery router."""
    args = []
    for source in rows:
        row = dict(source)
        readiness = assess_candidate(row)
        args.append((
            row["mint"],
            row.get("pair_address"),
            readiness["candidate_state"],
            # assess_candidate hands a candidate to the engine iff it
            # is neither blocked nor missing mandatory evidence, and
            # says so with exactly this state (the queue's router
            # contract); on a shadow row it is recorded as "would
            # have reached deep evaluation", never as an input.
            readiness["candidate_state"] == "awaiting_engine_input",
            readiness["preselection_score"],
            json.dumps(readiness["missing_evidence"]),
            row.get("market_data_age_ms"),
            int(row.get("dual_provider_flow_events") or 0),
            int(row.get("unique_buyers_5m") or 0),
            int(row.get("unique_sellers_5m") or 0),
            int(row.get("candles_1m_count") or 0),
            int(row.get("graph_edge_count") or 0),
            int(row.get("graph_evidence_count") or 0),
            row.get("launch_completeness") or "partial",
            row.get("universe_volume_h1_usd"),
            row.get("liquidity_usd"),
            json.dumps(evidence_payload(row)),
        ))
    return args


async def _read_mode(conn) -> dict | None:
    row = await conn.fetchrow(MODE_SQL)
    return dict(row) if row is not None else None


async def run_graduated_shadow_cycle(pool, *, environ: dict | None = None) -> int:
    """One shadow cycle: judge up to `cycle_limit` graduated mints.

    Returns the number of shadow observations persisted (0 while the
    window is closed). A closed window that has merely elapsed is
    latched into the mode row once, so the end of the measurement is
    durable in the same place its start is recorded.
    """
    env = environ or os.environ
    provider_ids = configured_provider_ids()
    async with pool.acquire() as conn:
        mode = await _read_mode(conn)
        if not shadow_window_open(mode):
            if shadow_window_elapsed(mode):
                await conn.execute(DISABLE_ELAPSED_SQL)
                LOG.info("graduated_shadow_window_elapsed lane_disabled=true")
            return 0
        eff_limit = effective_cycle_limit(env)
        eff_reeval = effective_reevaluation_minutes(env)
        rows = await conn.fetch(
            EVIDENCE_SQL,
            min_volume_h1_usd(env),
            list(EXCLUDED_QUOTE_MINTS),
            eff_reeval,
            eff_limit,
            list(provider_ids),
            UNIVERSE_SNAPSHOT_MAX_AGE_MINUTES,
            timeout=FETCH_TIMEOUT_SECONDS,
        )
    args = shadow_insert_args([dict(row) for row in rows])
    if args:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(INSERT_SQL, args)
    handoffs = sum(1 for arg in args if arg[3])
    blocked = sum(1 for arg in args if arg[2] == "blocked")
    LOG.info(
        "graduated_shadow_cycle evaluated=%s engine_handoff=%s blocked=%s "
        "hourly_profile_version=%s multiplier=%.2f limit=%s "
        "reevaluation_minutes=%s",
        len(args), handoffs, blocked, hourly_profile.PROFILE_VERSION,
        hourly_profile.current_multiplier(environ=env),
        eff_limit, eff_reeval)
    return len(args)


async def graduated_shadow_loop(pool) -> None:
    """Periodic shadow evaluation using the collector's shared pool.

    Failure-isolated like the other analysis loops: a failed cycle
    logs and retries on the next interval; it can never take down
    intake, decode or discovery with it.
    """
    interval = cycle_interval_seconds()
    while True:
        try:
            await run_graduated_shadow_cycle(pool)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "graduated_shadow_cycle_failed error=%s",
                type(exc).__name__)
        await asyncio.sleep(interval)
