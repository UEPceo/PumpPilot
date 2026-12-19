"""Counterfactual labels for evaluated candidates, isolated from realized paper fills.

Labels use same-pair DEX price snapshots only. They are not OHLCV, executable
quotes, net PnL, or inputs to the realized-trade learner.
"""
from __future__ import annotations

import json
import logging
import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

HORIZONS_SECONDS = (300, 900, 3600)
ENTRY_LOOKAHEAD_SECONDS = 120
ENDPOINT_GRACE_SECONDS = 120
# The database enforces max_gap_seconds <= 120 for every label source.
# Keep DEX snapshot paths within that same bound before attempting persistence.
MAX_DEX_SNAPSHOT_GAP_SECONDS = 120
MAX_OHLCV_GAP_SECONDS = 120
MIN_SAMPLES = 3
# Labels mature within 1h; observations older than this with a missing
# label have no recoverable price path. Bounding the scan keeps the
# labeler off the full observation history (DB load, 2026-12-19).
LABEL_WINDOW_MS = 72 * 3600 * 1000
LOG = logging.getLogger("pumppilot.shadow_outcomes")


def _json_object(value: Any) -> dict:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return {}
    return value if isinstance(value, dict) else {}


def _decimal(value: Any) -> Decimal | None:
    try:
        result = Decimal(str(value))
    except Exception:
        return None
    return result if result.is_finite() and result > 0 else None


def _max_gap_seconds(horizon_seconds: int) -> int:
    return MAX_DEX_SNAPSHOT_GAP_SECONDS


def build_shadow_label(observation: dict, snapshots: list[dict], horizon_seconds: int) -> dict | None:
    """Build a label only when the same pair has a sufficiently dense, mature path."""
    if horizon_seconds not in HORIZONS_SECONDS:
        raise ValueError("unsupported_shadow_horizon")
    if not snapshots:
        return None
    observed_at = datetime.fromtimestamp(observation["observed_at_ms"] / 1000, tz=timezone.utc)
    entry = next((
        row for row in snapshots
        if observed_at <= row["observed_at"] <= observed_at + timedelta(seconds=ENTRY_LOOKAHEAD_SECONDS)
    ), None)
    if entry is None:
        return None
    entry_price = _decimal(entry["price_usd"])
    if entry_price is None:
        return None
    target = entry["observed_at"] + timedelta(seconds=horizon_seconds)
    deadline = target + timedelta(seconds=ENDPOINT_GRACE_SECONDS)
    path = [
        row for row in snapshots
        if entry["observed_at"] <= row["observed_at"] <= deadline
        and _decimal(row["price_usd"]) is not None
    ]
    endpoints = [row for row in path if target <= row["observed_at"] <= deadline]
    if not endpoints:
        return None
    exit_row = endpoints[0]
    exit_price = _decimal(exit_row["price_usd"])
    if exit_price is None:
        return None
    # Include the endpoint only; later snapshots cannot leak into this horizon.
    path = [row for row in path if row["observed_at"] <= exit_row["observed_at"]]
    if len(path) < MIN_SAMPLES:
        return None
    gaps = [
        (b["observed_at"] - a["observed_at"]).total_seconds()
        for a, b in zip(path, path[1:])
    ]
    max_gap = math.ceil(max(gaps, default=0.0))
    if max_gap > _max_gap_seconds(horizon_seconds):
        return None
    prices = [_decimal(row["price_usd"]) for row in path]
    if any(price is None for price in prices):
        return None
    max_price, min_price = max(prices), min(prices)
    shadow_return = exit_price / entry_price - Decimal(1)
    favorable = max(Decimal(0), max_price / entry_price - Decimal(1))
    adverse = min(Decimal(0), min_price / entry_price - Decimal(1))
    return {
        "entry_snapshot_id": int(entry["snapshot_id"]),
        "exit_snapshot_id": int(exit_row["snapshot_id"]),
        "pair_address": entry["pair_address"],
        "entry_price_usd": str(entry_price),
        "exit_price_usd": str(exit_price),
        "max_price_usd": str(max_price),
        "min_price_usd": str(min_price),
        "sample_count": len(path),
        "max_gap_seconds": max_gap,
        "shadow_return_fraction": str(shadow_return),
        "max_favorable_excursion_fraction": str(favorable),
        "max_adverse_excursion_fraction": str(adverse),
        "indicator_features": _json_object(observation.get("evidence")).get("indicator_intelligence"),
        "decision_action": observation["action"],
        "decision_score": int(observation["score"]),
    }


async def label_matured_observations(pool, *, limit: int = 50) -> int:
    """Persist matured 5m/15m/60m labels; duplicate runs are idempotent."""
    if not 1 <= limit <= 1000:
        raise ValueError("shadow_label_limit_out_of_range")
    inserted = 0
    entry_missing = 0
    label_attempts = 0
    label_missing = 0
    now = datetime.now(timezone.utc)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984210)
            observations = await conn.fetch(
                """WITH recent AS MATERIALIZED (
                     -- Bounded newest-first scan (2026-12-19): the previous
                     -- shape hash-sorted ~1M rows over 3 days and was
                     -- cancelled at the 10 s pool timeout every cycle,
                     -- burning cores and producing zero labels. The
                     -- observed_at_ms index serves this window; evidence
                     -- (TOAST) is only fetched for the selected batch.
                     SELECT o.account_id,o.observation_id,o.mint,o.action,o.score,
                            o.observed_at_ms
                     FROM paper_strategy_observations o
                     WHERE o.observed_at_ms >= $1::bigint - 259200000
                       AND o.observed_at_ms <= $1::bigint - 420000
                     ORDER BY o.observed_at_ms DESC
                     LIMIT 5000
                   ), candidates AS MATERIALIZED (
                     SELECT o.account_id,o.observation_id,o.mint,o.action,o.score,
                            o.observed_at_ms
                     FROM recent o
                     WHERE EXISTS (
                       SELECT 1
                       FROM unnest(ARRAY[300,900,3600]::int[]) h(seconds)
                       WHERE o.observed_at_ms <= $1-(h.seconds+120)::bigint*1000
                         AND NOT EXISTS (
                           SELECT 1 FROM paper_strategy_shadow_outcomes x
                           WHERE x.account_id=o.account_id
                             AND x.observation_id=o.observation_id
                             AND x.horizon_seconds=h.seconds
                         )
                     )
                     -- Rotate the bounded batch on every invocation. This prevents
                     -- observations with missing market paths from pinning the queue.
                     ORDER BY hashtextextended(
                       o.account_id::text || ':' || o.observation_id::text, $2::bigint
                     ), o.observed_at_ms ASC
                     LIMIT $3
                   )
                   SELECT c.*, o2.evidence,
                          ARRAY(
                            SELECT h.seconds
                            FROM unnest(ARRAY[300,900,3600]::int[]) h(seconds)
                            WHERE c.observed_at_ms <= $1-(h.seconds+120)::bigint*1000
                              AND NOT EXISTS (
                                SELECT 1 FROM paper_strategy_shadow_outcomes x
                                WHERE x.account_id=c.account_id
                                  AND x.observation_id=c.observation_id
                                  AND x.horizon_seconds=h.seconds
                              )
                            ORDER BY h.seconds
                          ) AS missing_horizons,
                          e.snapshot_id AS entry_snapshot_id,
                          e.pair_address,
                          e.observed_at AS entry_at
                   FROM candidates c
                   JOIN paper_strategy_observations o2
                     ON o2.account_id=c.account_id
                    AND o2.observation_id=c.observation_id
                   LEFT JOIN LATERAL (
                     SELECT snapshot_id,pair_address,observed_at
                     FROM collector_market_snapshots s
                     WHERE s.token_mint=c.mint AND s.target_is_base=TRUE
                       AND s.price_usd>0 AND s.liquidity_usd>0
                       AND s.observed_at >= to_timestamp(c.observed_at_ms/1000.0)
                       AND s.observed_at <= to_timestamp(c.observed_at_ms/1000.0)
                           + interval '120 seconds'
                     ORDER BY s.observed_at ASC,s.liquidity_usd DESC
                     LIMIT 1
                   ) e ON TRUE
                   ORDER BY c.observed_at_ms ASC""",
                int(now.timestamp() * 1000),
                int(now.timestamp() * 1000),
                limit,
            )
            for observation in observations:
                observed_at = datetime.fromtimestamp(
                    observation["observed_at_ms"] / 1000, tz=timezone.utc
                )
                if observation["entry_snapshot_id"] is None:
                    entry_missing += len(observation["missing_horizons"])
                    continue
                rows = await conn.fetch(
                    """SELECT snapshot_id,pair_address,price_usd,observed_at
                       FROM collector_market_snapshots
                       WHERE token_mint=$1 AND pair_address=$2 AND target_is_base=TRUE
                         AND price_usd>0 AND liquidity_usd>0
                         AND observed_at >= $3
                         AND observed_at <= $3 + interval '3720 seconds'
                       ORDER BY observed_at ASC,snapshot_id ASC""",
                    observation["mint"], observation["pair_address"], observation["entry_at"],
                )
                snapshot_path = [dict(row) for row in rows]
                for horizon in observation["missing_horizons"]:
                    if horizon not in HORIZONS_SECONDS:
                        continue
                    label_attempts += 1
                    label = build_shadow_label(dict(observation), snapshot_path, horizon)
                    if label is None:
                        label_missing += 1
                        continue
                    await conn.execute(
                        """INSERT INTO paper_strategy_shadow_outcomes
                           (account_id,observation_id,mint,pair_address,horizon_seconds,
                            observed_at_ms,entry_snapshot_id,exit_snapshot_id,
                            entry_price_usd,exit_price_usd,max_price_usd,min_price_usd,
                            sample_count,max_gap_seconds,shadow_return_fraction,
                            max_favorable_excursion_fraction,max_adverse_excursion_fraction,
                            indicator_features,decision_action,decision_score)
                           VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,
                                  $15,$16,$17,$18::jsonb,$19,$20)
                           ON CONFLICT(account_id,observation_id,horizon_seconds) DO NOTHING""",
                        observation["account_id"], observation["observation_id"],
                        observation["mint"], label["pair_address"], horizon,
                        observation["observed_at_ms"], label["entry_snapshot_id"],
                        label["exit_snapshot_id"], label["entry_price_usd"],
                        label["exit_price_usd"], label["max_price_usd"], label["min_price_usd"],
                        label["sample_count"], label["max_gap_seconds"],
                        label["shadow_return_fraction"], label["max_favorable_excursion_fraction"],
                        label["max_adverse_excursion_fraction"],
                        json.dumps(label["indicator_features"]) if label["indicator_features"] is not None else None,
                        label["decision_action"], label["decision_score"],
                    )
                    inserted += 1
    LOG.info(
        "shadow_labeler observations=%d entry_missing_horizons=%d label_attempts=%d "
        "labels_rejected_for_sparse_or_invalid_path=%d inserted=%d",
        len(observations), entry_missing, label_attempts, label_missing, inserted,
    )
    return inserted



def build_shadow_ohlcv_label(observation: dict, candles: list[dict], horizon_seconds: int) -> dict | None:
    """Build a counterfactual label from verified same-pair 1m OHLCV candles."""
    if horizon_seconds not in HORIZONS_SECONDS:
        raise ValueError("unsupported_shadow_horizon")
    observed_at = datetime.fromtimestamp(observation["observed_at_ms"] / 1000, tz=timezone.utc)
    entry = next((
        row for row in candles
        if observed_at <= row["candle_opened_at"] <= observed_at + timedelta(seconds=ENTRY_LOOKAHEAD_SECONDS)
    ), None)
    if entry is None:
        return None
    entry_price = _decimal(entry["open_usd"])
    if entry_price is None:
        return None
    target = entry["candle_opened_at"] + timedelta(seconds=horizon_seconds)
    deadline = target + timedelta(seconds=ENDPOINT_GRACE_SECONDS)
    endpoints = [row for row in candles if target <= row["candle_opened_at"] <= deadline]
    if not endpoints:
        return None
    exit_row = endpoints[0]
    # Use the opening price at the first candle boundary at/after the target.
    # Using that candle's close/high/low would leak up to one extra minute beyond
    # the requested horizon into the exit price and excursion statistics.
    exit_price = _decimal(exit_row["open_usd"])
    if exit_price is None:
        return None
    path = [
        row for row in candles
        if entry["candle_opened_at"] <= row["candle_opened_at"] < exit_row["candle_opened_at"]
    ]
    if len(path) + 1 < MIN_SAMPLES:
        return None
    timestamps = [row["candle_opened_at"] for row in path] + [exit_row["candle_opened_at"]]
    gaps = [(b - a).total_seconds() for a, b in zip(timestamps, timestamps[1:])]
    max_gap = math.ceil(max(gaps, default=0.0))
    if max_gap > MAX_OHLCV_GAP_SECONDS:
        return None
    highs = [_decimal(row["high_usd"]) for row in path] + [exit_price]
    lows = [_decimal(row["low_usd"]) for row in path] + [exit_price]
    if any(value is None for value in highs + lows):
        return None
    max_price, min_price = max(highs), min(lows)
    shadow_return = exit_price / entry_price - Decimal(1)
    favorable = max(Decimal(0), max_price / entry_price - Decimal(1))
    adverse = min(Decimal(0), min_price / entry_price - Decimal(1))
    return {
        "pair_address": entry["pair_address"],
        "entry_candle_opened_at": entry["candle_opened_at"],
        "exit_candle_opened_at": exit_row["candle_opened_at"],
        "candle_timeframe_seconds": 60,
        "entry_price_usd": str(entry_price),
        "exit_price_usd": str(exit_price),
        "max_price_usd": str(max_price),
        "min_price_usd": str(min_price),
        "sample_count": len(timestamps),
        "max_gap_seconds": max_gap,
        "shadow_return_fraction": str(shadow_return),
        "max_favorable_excursion_fraction": str(favorable),
        "max_adverse_excursion_fraction": str(adverse),
        "indicator_features": _json_object(observation.get("evidence")).get("indicator_intelligence"),
        "decision_action": observation["action"],
        "decision_score": int(observation["score"]),
        "label_source": "geckoterminal_1m_ohlcv_same_pair_path",
    }


async def label_matured_ohlcv_observations(pool, *, limit: int = 50) -> int:
    """Fallback labels from 1m GeckoTerminal candles; kept distinct from DEX snapshots."""
    if not 1 <= limit <= 1000:
        raise ValueError("shadow_label_limit_out_of_range")
    inserted = 0
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984210)
            observations = await conn.fetch(
                """WITH recent AS MATERIALIZED (
                     -- Bounded newest-first scan (2026-12-19): the previous
                     -- shape hash-sorted ~1M rows over 3 days and was
                     -- cancelled at the 10 s pool timeout every cycle,
                     -- burning cores and producing zero labels. The
                     -- observed_at_ms index serves this window; evidence
                     -- (TOAST) is only fetched for the selected batch.
                     SELECT o.account_id,o.observation_id,o.mint,o.action,o.score,
                            o.observed_at_ms
                     FROM paper_strategy_observations o
                     WHERE o.observed_at_ms >= $1::bigint - 259200000
                       AND o.observed_at_ms <= $1::bigint - 420000
                     ORDER BY o.observed_at_ms DESC
                     LIMIT 5000
                   ), candidates AS MATERIALIZED (
                     SELECT o.account_id,o.observation_id,o.mint,o.action,o.score,
                            o.observed_at_ms
                     FROM recent o
                     WHERE EXISTS (
                       SELECT 1
                       FROM unnest(ARRAY[300,900,3600]::int[]) h(seconds)
                       WHERE o.observed_at_ms <= $1-(h.seconds+120)::bigint*1000
                         AND NOT EXISTS (
                           SELECT 1 FROM paper_strategy_shadow_outcomes x
                           WHERE x.account_id=o.account_id
                             AND x.observation_id=o.observation_id
                             AND x.horizon_seconds=h.seconds
                         )
                     )
                     ORDER BY hashtextextended(
                       o.account_id::text || ':' || o.observation_id::text, $2::bigint
                     ), o.observed_at_ms ASC
                     LIMIT $3
                   )
                   SELECT c.*, o2.evidence,
                          ARRAY(
                            SELECT h.seconds
                            FROM unnest(ARRAY[300,900,3600]::int[]) h(seconds)
                            WHERE c.observed_at_ms <= $1-(h.seconds+120)::bigint*1000
                              AND NOT EXISTS (
                                SELECT 1 FROM paper_strategy_shadow_outcomes x
                                WHERE x.account_id=c.account_id
                                  AND x.observation_id=c.observation_id
                                  AND x.horizon_seconds=h.seconds
                              )
                            ORDER BY h.seconds
                          ) AS missing_horizons,
                          e.pair_address,
                          e.candle_opened_at AS entry_at
                   FROM candidates c
                   JOIN paper_strategy_observations o2
                     ON o2.account_id=c.account_id
                    AND o2.observation_id=c.observation_id
                   LEFT JOIN LATERAL (
                     SELECT pair_address,candle_opened_at
                     FROM collector_ohlcv_candles candle
                     WHERE candle.token_mint=c.mint AND candle.timeframe_seconds=60
                       AND candle.candle_opened_at >= to_timestamp(c.observed_at_ms/1000.0)
                       AND candle.candle_opened_at <= to_timestamp(c.observed_at_ms/1000.0)
                           + interval '120 seconds'
                     ORDER BY candle.candle_opened_at ASC
                     LIMIT 1
                   ) e ON TRUE
                   ORDER BY c.observed_at_ms ASC""",
                now_ms, now_ms, limit,
            )
            for observation in observations:
                if observation["entry_at"] is None:
                    continue
                candles = await conn.fetch(
                    """SELECT pair_address,candle_opened_at,open_usd,high_usd,low_usd,close_usd
                       FROM collector_ohlcv_candles
                       WHERE token_mint=$1 AND pair_address=$2 AND timeframe_seconds=60
                         AND candle_opened_at BETWEEN $3 AND $3+interval '3720 seconds'
                       ORDER BY candle_opened_at ASC""",
                    observation["mint"], observation["pair_address"], observation["entry_at"],
                )
                path = [dict(row) for row in candles]
                for horizon in observation["missing_horizons"]:
                    label = build_shadow_ohlcv_label(dict(observation), path, horizon)
                    if label is None:
                        continue
                    await conn.execute(
                        """INSERT INTO paper_strategy_shadow_outcomes
                           (account_id,observation_id,mint,pair_address,horizon_seconds,
                            observed_at_ms,entry_snapshot_id,exit_snapshot_id,
                            entry_candle_opened_at,exit_candle_opened_at,candle_timeframe_seconds,
                            entry_price_usd,exit_price_usd,max_price_usd,min_price_usd,
                            sample_count,max_gap_seconds,shadow_return_fraction,
                            max_favorable_excursion_fraction,max_adverse_excursion_fraction,
                            indicator_features,decision_action,decision_score,label_source)
                           VALUES($1,$2,$3,$4,$5,$6,NULL,NULL,$7,$8,$9,$10,$11,$12,$13,
                                  $14,$15,$16,$17,$18,$19::jsonb,$20,$21,$22)
                           ON CONFLICT(account_id,observation_id,horizon_seconds) DO NOTHING""",
                        observation["account_id"], observation["observation_id"], observation["mint"],
                        label["pair_address"], horizon, observation["observed_at_ms"],
                        label["entry_candle_opened_at"], label["exit_candle_opened_at"],
                        label["candle_timeframe_seconds"], label["entry_price_usd"],
                        label["exit_price_usd"], label["max_price_usd"], label["min_price_usd"],
                        label["sample_count"], label["max_gap_seconds"], label["shadow_return_fraction"],
                        label["max_favorable_excursion_fraction"], label["max_adverse_excursion_fraction"],
                        json.dumps(label["indicator_features"]) if label["indicator_features"] is not None else None,
                        label["decision_action"], label["decision_score"], label["label_source"],
                    )
                    inserted += 1
    LOG.info("shadow_ohlcv_labeler observations=%d inserted=%d", len(observations), inserted)
    return inserted

