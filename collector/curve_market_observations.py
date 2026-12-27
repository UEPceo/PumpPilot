"""Curve-derived market observations for no-pair candidate mints (batch 55).

Hot mints whose DexScreener poll state is 'empty' are tokens still on
the Pump bonding curve: no AMM pair exists, so the DexScreener
producer can never write a snapshot for them and their
``token_snapshot`` evidence component stays missing/stale. This
module derives an equivalent, honestly-typed observation from the
Pump TradeEvent stream the collector already ingests (persisted
bounded to candidate-queue mints by ``pump_trade_events``): every
TradeEvent carries the post-trade curve reserves, so the latest
event of a mint yields its spot price (virtual reserve ratio), its
real quote reserves and, aggregated over the event window, its
5m/1h traded SOL volume and buy/sell counts.

The observation is the curve state *as of the last trade*: with no
recent trades it ages and the strategy freshness gate rejects it,
exactly like a stale DEX snapshot. No freshness is manufactured and
no RPC calls are made here; everything comes from rows already in
PostgreSQL. Rows live in ``collector_curve_market_observations``
(migration 156), never in ``collector_market_snapshots``: that table
feeds OHLCV/replay consumers that assume DEX pairs.

Batch 57 adds a second derivation from the curve-quote producer's
rows (``pumpfun_curve_quotes``): a dual-quorum poll of the bonding
curve account sustains the same reserve state as of the poll, for
queued mints whose trades were never persisted. Its provenance is
typed separately (``pump_curve_quote_poll`` /
``last_curve_quote_poll``) and trade-only fields stay NULL
(migration 158): the row always describes the freshest curve state
known, under the provenance of the source that observed it.
"""
from __future__ import annotations

import asyncio
import logging
import os
from decimal import Decimal
from typing import Any

from solders.pubkey import Pubkey

from .pump_trade_events import PUMP_PROGRAM_ID, SOL_QUOTE_MINTS

LOG = logging.getLogger("pumppilot.curve_market_observations")

CURVE_OBSERVATION_SOURCE = "pump_curve_trade_event_stream"
CURVE_MARKET_VENUE = "pump_bonding_curve"
CURVE_LIQUIDITY_SEMANTICS = (
    "bonding_curve_real_quote_reserves_not_executable_depth")
CURVE_PRICE_SEMANTICS = "curve_virtual_reserve_spot"
CURVE_STATE_AS_OF = "last_trade_event"

# Batch 57: second derivation source. The TradeEvent derivation
# above only reaches queued mints whose curve trades were decoded
# AND persisted while the mint sat in the candidate queue (83 of
# 2,383 queue mints in 2 h on 2026-12-27; the decode backlog is
# ~1.5M rows), yet the curve-quote producer already polls the
# bonding-curve account of queued mints with dual-provider quorum:
# 63 queue mints held a fresh quorum quote and no observation.
# A quote sustains the same reserve state (price, liquidity) as of
# its poll, but it is not a trade: volumes and buy/sell counts stay
# NULL (migration 158) and the row carries its own typed
# provenance so no consumer can mistake it for trade state.
CURVE_QUOTE_OBSERVATION_SOURCE = "pump_curve_quote_poll"
CURVE_QUOTE_STATE_AS_OF = "last_curve_quote_poll"

# A derivation only matters while the observation can still be
# fresh (strategy source-lag budget is 75 s and the component budget
# 120 s); events older than this window can never produce a usable
# component, so the derivation scan stays bounded to it plus slack
# for the authority join.
DERIVATION_EVENT_LOOKBACK = "2 hours"
DERIVATION_INTERVAL_SECONDS = 15.0

_QUEUE_STATES = ("awaiting_engine_input", "awaiting_evidence")

# One row per (signature,event_index): the same event persisted by
# two providers is one trade, never two. DISTINCT ON collapses the
# provider-attributed duplicates deterministically before any
# aggregation, so volumes/counts are never double-counted.
_CANDIDATES_SQL = """
WITH queue AS (
  SELECT mint FROM paper_candidate_queue
  WHERE candidate_state = ANY($1::text[])
),
deduped AS (
  SELECT DISTINCT ON (e.signature, e.event_index)
         e.mint, e.signature, e.event_index, e.slot, e.event_timestamp,
         e.sol_amount, e.is_buy, e.virtual_sol_reserves,
         e.virtual_token_reserves, e.real_sol_reserves,
         e.real_token_reserves
  FROM collector_pump_trade_events e
  JOIN queue q ON q.mint = e.mint
  WHERE e.received_at >= now() - interval '2 hours'
    AND (e.quote_mint IS NULL OR e.quote_mint = ANY($2::text[]))
  ORDER BY e.signature, e.event_index, e.provider_id
),
latest AS (
  SELECT DISTINCT ON (d.mint) d.mint, d.signature, d.slot,
         d.event_timestamp, d.virtual_sol_reserves,
         d.virtual_token_reserves, d.real_sol_reserves,
         d.real_token_reserves
  FROM deduped d
  ORDER BY d.mint, d.event_timestamp DESC, d.slot DESC, d.event_index DESC
),
agg AS (
  SELECT d.mint,
         COALESCE(SUM(d.sol_amount) FILTER (
           WHERE d.event_timestamp > l.event_timestamp - 300), 0) AS volume_5m_raw,
         COALESCE(SUM(d.sol_amount) FILTER (
           WHERE d.event_timestamp > l.event_timestamp - 3600), 0) AS volume_1h_raw,
         COUNT(*) FILTER (
           WHERE d.event_timestamp > l.event_timestamp - 300 AND d.is_buy) AS buys_5m,
         COUNT(*) FILTER (
           WHERE d.event_timestamp > l.event_timestamp - 300 AND NOT d.is_buy) AS sells_5m,
         COUNT(*) FILTER (
           WHERE d.event_timestamp > l.event_timestamp - 3600) AS event_count_1h
  FROM deduped d
  JOIN latest l ON l.mint = d.mint
  WHERE d.event_timestamp > l.event_timestamp - 3600
    AND d.event_timestamp <= l.event_timestamp
  GROUP BY d.mint
),
authority AS (
  SELECT DISTINCT ON (a.mint) a.mint, a.decimals
  FROM collector_mint_authority_observations a
  JOIN queue q ON q.mint = a.mint
  WHERE a.observed_at <= now()
    AND a.observed_at >= now() - interval '24 hours'
  ORDER BY a.mint, a.observed_at DESC
)
SELECT l.mint, l.signature, l.slot, l.event_timestamp,
       l.virtual_sol_reserves, l.virtual_token_reserves,
       l.real_sol_reserves, l.real_token_reserves,
       a.decimals, agg.volume_5m_raw, agg.volume_1h_raw,
       agg.buys_5m, agg.sells_5m, agg.event_count_1h
FROM latest l
JOIN agg ON agg.mint = l.mint
JOIN authority a ON a.mint = l.mint
LEFT JOIN collector_curve_market_observations o ON o.mint = l.mint
WHERE o.mint IS NULL
   OR o.last_event_at < to_timestamp(l.event_timestamp)
"""

_UPSERT_SQL = """
INSERT INTO collector_curve_market_observations
  (mint, curve_address, source, market_venue, liquidity_semantics,
   price_semantics, state_as_of, virtual_sol_reserves_raw,
   virtual_token_reserves_raw, real_sol_reserves_raw,
   real_token_reserves_raw, token_decimals, price_sol, liquidity_sol,
   volume_5m_sol, volume_1h_sol, buys_5m, sells_5m, event_count_1h,
   last_event_at, last_slot, last_signature, derived_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,
       $19,to_timestamp($20),$21,$22,now())
ON CONFLICT(mint) DO UPDATE SET
  curve_address=EXCLUDED.curve_address,
  source=EXCLUDED.source,
  market_venue=EXCLUDED.market_venue,
  liquidity_semantics=EXCLUDED.liquidity_semantics,
  price_semantics=EXCLUDED.price_semantics,
  state_as_of=EXCLUDED.state_as_of,
  virtual_sol_reserves_raw=EXCLUDED.virtual_sol_reserves_raw,
  virtual_token_reserves_raw=EXCLUDED.virtual_token_reserves_raw,
  real_sol_reserves_raw=EXCLUDED.real_sol_reserves_raw,
  real_token_reserves_raw=EXCLUDED.real_token_reserves_raw,
  token_decimals=EXCLUDED.token_decimals,
  price_sol=EXCLUDED.price_sol,
  liquidity_sol=EXCLUDED.liquidity_sol,
  volume_5m_sol=EXCLUDED.volume_5m_sol,
  volume_1h_sol=EXCLUDED.volume_1h_sol,
  buys_5m=EXCLUDED.buys_5m,
  sells_5m=EXCLUDED.sells_5m,
  event_count_1h=EXCLUDED.event_count_1h,
  last_event_at=EXCLUDED.last_event_at,
  last_slot=EXCLUDED.last_slot,
  last_signature=EXCLUDED.last_signature,
  derived_at=EXCLUDED.derived_at
WHERE collector_curve_market_observations.last_event_at
      < EXCLUDED.last_event_at
"""

# Batch 57: latest dual-quorum curve quote per queued mint. Only
# quotes on a still-open curve (curve_complete=FALSE) describe the
# bonding-curve venue; a completed curve has graduated and its
# market state belongs to the PumpSwap/DEX path. The quote's own
# observed_at is the state's as-of; the shared upsert's monotonic
# guard lets whichever derivation (trade or quote) holds the
# fresher state own the row, each under its own provenance.
_QUOTE_CANDIDATES_SQL = """
WITH queue AS (
  SELECT mint FROM paper_candidate_queue
  WHERE candidate_state = ANY($1::text[])
),
latest_quote AS (
  SELECT DISTINCT ON (q.mint) q.mint, q.curve_address, q.slot,
         q.observed_at, q.virtual_quote_reserves,
         q.virtual_token_reserves, q.real_quote_reserves,
         q.real_token_reserves
  FROM pumpfun_curve_quotes q
  JOIN queue ON queue.mint = q.mint
  WHERE q.provider_quorum = TRUE
    AND q.curve_complete = FALSE
    AND q.observed_at >= now() - interval '2 hours'
    AND q.observed_at <= now()
  ORDER BY q.mint, q.observed_at DESC, q.quote_id DESC
),
authority AS (
  SELECT DISTINCT ON (a.mint) a.mint, a.decimals
  FROM collector_mint_authority_observations a
  JOIN queue q ON q.mint = a.mint
  WHERE a.observed_at <= now()
    AND a.observed_at >= now() - interval '24 hours'
  ORDER BY a.mint, a.observed_at DESC
)
SELECT l.mint, l.curve_address, l.slot, l.observed_at,
       l.virtual_quote_reserves, l.virtual_token_reserves,
       l.real_quote_reserves, l.real_token_reserves, a.decimals
FROM latest_quote l
JOIN authority a ON a.mint = l.mint
LEFT JOIN collector_curve_market_observations o ON o.mint = l.mint
WHERE o.mint IS NULL
   OR o.last_event_at < l.observed_at
"""


def derive_bonding_curve_address(mint: str) -> str:
    """Bonding-curve PDA for a mint (same derivation as the curve
    quote producer in pumpfun_curve_quotes.derive_bonding_curve)."""
    mint_key = Pubkey.from_string(mint)
    program = Pubkey.from_string(PUMP_PROGRAM_ID)
    address, _bump = Pubkey.find_program_address(
        [b"bonding-curve", bytes(mint_key)], program)
    return str(address)


def curve_price_sol(virtual_sol_reserves_raw: Any,
                    virtual_token_reserves_raw: Any,
                    token_decimals: Any) -> Decimal | None:
    """Spot price in SOL per token from virtual reserves.

    Returns None when the inputs cannot sustain an honest price
    (zero token reserves or out-of-range decimals): the observation
    is skipped upstream rather than carrying a fabricated price.
    """
    try:
        virtual_sol = Decimal(str(virtual_sol_reserves_raw))
        virtual_token = Decimal(str(virtual_token_reserves_raw))
        decimals = int(token_decimals)
    except (ArithmeticError, ValueError, TypeError):
        return None
    if virtual_token <= 0 or virtual_sol < 0 or not 0 <= decimals <= 18:
        return None
    price = (virtual_sol / Decimal(10) ** 9) / (
        virtual_token / Decimal(10) ** decimals)
    return price if price.is_finite() and price >= 0 else None


def _observation_values(row: Any) -> tuple | None:
    """Map one candidate row to upsert parameters, or None to skip."""
    price = curve_price_sol(
        row["virtual_sol_reserves"], row["virtual_token_reserves"],
        row["decimals"])
    if price is None:
        return None
    lamports = Decimal(10) ** 9
    return (
        row["mint"],
        derive_bonding_curve_address(row["mint"]),
        CURVE_OBSERVATION_SOURCE,
        CURVE_MARKET_VENUE,
        CURVE_LIQUIDITY_SEMANTICS,
        CURVE_PRICE_SEMANTICS,
        CURVE_STATE_AS_OF,
        row["virtual_sol_reserves"],
        row["virtual_token_reserves"],
        row["real_sol_reserves"],
        row["real_token_reserves"],
        int(row["decimals"]),
        price,
        Decimal(str(row["real_sol_reserves"])) / lamports,
        Decimal(str(row["volume_5m_raw"])) / lamports,
        Decimal(str(row["volume_1h_raw"])) / lamports,
        int(row["buys_5m"]),
        int(row["sells_5m"]),
        int(row["event_count_1h"]),
        int(row["event_timestamp"]),
        int(row["slot"]),
        row["signature"],
    )


async def derive_curve_market_observations(pool: Any) -> int:
    """Upsert observations for queued mints with a newer last trade.

    Returns the number of observations written. Mints whose latest
    authority observation is unavailable, or whose reserves cannot
    sustain a price, are skipped (no observation), never filled.
    """
    sol_quote_mints = [m for m in SOL_QUOTE_MINTS if m]
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            _CANDIDATES_SQL, list(_QUEUE_STATES), sol_quote_mints)
        written = 0
        async with conn.transaction():
            for row in rows:
                values = _observation_values(row)
                if values is None:
                    continue
                status = await conn.execute(_UPSERT_SQL, *values)
                written += status.endswith(" 1")
    if written:
        LOG.info("curve_market_observations_derived count=%s", written)
    return written


def _quote_observation_values(row: Any) -> tuple | None:
    """Map one latest-quote row to upsert parameters, or None.

    Trade-only fields (volumes, buy/sell counts, event count,
    signature) stay None: a quote poll observes curve state, not
    trades, and unknown must not be written as zero.
    """
    price = curve_price_sol(
        row["virtual_quote_reserves"], row["virtual_token_reserves"],
        row["decimals"])
    if price is None:
        return None
    lamports = Decimal(10) ** 9
    return (
        row["mint"],
        row["curve_address"],
        CURVE_QUOTE_OBSERVATION_SOURCE,
        CURVE_MARKET_VENUE,
        CURVE_LIQUIDITY_SEMANTICS,
        CURVE_PRICE_SEMANTICS,
        CURVE_QUOTE_STATE_AS_OF,
        row["virtual_quote_reserves"],
        row["virtual_token_reserves"],
        row["real_quote_reserves"],
        row["real_token_reserves"],
        int(row["decimals"]),
        price,
        Decimal(str(row["real_quote_reserves"])) / lamports,
        None,
        None,
        None,
        None,
        None,
        int(row["observed_at"].timestamp()),
        int(row["slot"]),
        None,
    )


async def derive_curve_observations_from_quotes(pool: Any) -> int:
    """Upsert observations from latest dual-quorum curve quotes.

    Returns the number of observations written. Same contract as
    the trade derivation: mints without a usable authority
    observation or a sustainable price are skipped, never filled.
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(_QUOTE_CANDIDATES_SQL, list(_QUEUE_STATES))
        written = 0
        async with conn.transaction():
            for row in rows:
                values = _quote_observation_values(row)
                if values is None:
                    continue
                status = await conn.execute(_UPSERT_SQL, *values)
                written += status.endswith(" 1")
    if written:
        LOG.info("curve_quote_observations_derived count=%s", written)
    return written


def derivation_interval_seconds() -> float:
    raw = os.getenv(
        "COLLECTOR_CURVE_OBSERVATION_INTERVAL_SECONDS", "").strip()
    if not raw:
        return DERIVATION_INTERVAL_SECONDS
    try:
        value = float(raw)
    except ValueError:
        raise RuntimeError(
            "collector_curve_observation_interval_seconds_invalid")
    if not 5.0 <= value <= 300.0:
        raise RuntimeError(
            "collector_curve_observation_interval_seconds_invalid")
    return value


async def curve_market_observation_loop(pool: Any) -> None:
    """Periodic derivation using the collector's shared DB pool.

    Batch 57: the trade and quote derivations run independently
    inside the cycle -- either source failing must not starve the
    other, the same stage-isolation rule discovery follows.
    """
    interval = derivation_interval_seconds()
    while True:
        for derive in (derive_curve_market_observations,
                       derive_curve_observations_from_quotes):
            try:
                await derive(pool)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                LOG.warning(
                    "curve_market_observation_failed source=%s error=%s",
                    derive.__name__, type(exc).__name__)
        await asyncio.sleep(interval)
