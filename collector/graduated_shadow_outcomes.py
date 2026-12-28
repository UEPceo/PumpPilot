"""Shadow outcome tracking for graduated-token shadow entries (M3).

Measurement only, one level further than migration 161: the M3
queue records which graduated evaluations reach ``engine_handoff``
(the "entradas en sombra" the operator's 100-entry milestone
counts). This module follows those entries forward and labels what
would have happened next, so the milestone arrives with a quality
exam, not just a count (operator decision 2026-12-28).

The labelling discipline is the curve shadow's
(``collector/shadow_outcomes.py``), unchanged:

* entry = first same-mint DEX snapshot within 120 s after the
  shadow evaluation (``target_is_base``, positive price and
  liquidity); the entry snapshot's pair becomes the label's pair;
* per horizon (300/900/3600 s): exit = first snapshot of that pair
  at/after entry+horizon, within a 120 s endpoint grace; the path
  is the pair's snapshots from entry to exit inclusive, needs
  >= 3 samples and no gap over 120 s; later snapshots never leak
  into a horizon;
* gross return, max favourable and max adverse excursion are the
  raw price-path quantities, exactly as the curve labels define
  them.

What this module adds, per the task design:

* a hypothetical NET return per horizon: gross minus the repo's
  own flat cost model -- the 2.06% round-trip haircut plus the
  0.5% exit-slippage haircut that ``build_bucket_prior.py``
  applies before anything is allowed to call a shadow return
  "net" (constants pinned below and unit-tested against that
  module). Flat by design: the repo has no per-venue executable
  cost evidence for graduated tokens, and inventing one would
  fabricate precision the label does not have;
* three shadow exit rules evaluated on the same path (see
  ``_exit_rule_results``): time exit at the horizon, a fixed
  +30%/-20% target/stop, and a 20% trailing stop. Deliberately
  wide, conservative parameters: snapshot paths are sparse
  (tens of seconds between samples) and cannot see intra-sample
  moves, so exits trigger only at observed samples, at the
  sample's own price -- never at the trigger price.

Labels persist to ``paper_graduated_shadow_outcomes`` (migration
162) with the inseparable M3 labels (``cohort_source=
'graduated_shadow'``, ``shadow_authorizes=false`` pinned by
CHECK). A net return here is a price-path label minus a flat
haircut: it is NOT PnL, NOT an executable outcome, and nothing
reads this table on an authorization path, in the realized-trade
learner, or in the educational prior's pool -- that pool is the
curve population; the graduated population stays separate unless
a future design says otherwise.

The labeler deliberately does NOT consult the
``paper_graduated_shadow_mode`` window: entries recorded in the
window's last hour mature up to an hour later, and their labels
are part of the measurement. The loop only ever reads handoff
rows that already exist; with none pending it is one bounded
query per cycle. Retroactive by construction: the scan covers
the last 72 h (the curve labeler's window), which includes every
entry recorded since the M3 deployment.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from collector.shadow_outcomes import (
    ENDPOINT_GRACE_SECONDS, ENTRY_LOOKAHEAD_SECONDS, HORIZONS_SECONDS,
    MAX_DEX_SNAPSHOT_GAP_SECONDS, MIN_SAMPLES)

LOG = logging.getLogger("pumppilot.graduated_shadow_outcomes")

SHADOW_COHORT_SOURCE = "graduated_shadow"
LABEL_SOURCE = "dex_snapshot_same_pair_path"

# The repo's flat cost model for shadow returns, identical to
# build_bucket_prior.py (ROUND_TRIP_HAIRCUT / EXIT_SLIPPAGE_HAIRCUT;
# a unit test pins the equality so the two cannot drift apart).
ROUND_TRIP_HAIRCUT = Decimal("0.0206")
EXIT_SLIPPAGE_HAIRCUT = Decimal("0.005")
TOTAL_COST_HAIRCUT = ROUND_TRIP_HAIRCUT + EXIT_SLIPPAGE_HAIRCUT

# Shadow exit-rule parameters. Wide on purpose (see module
# docstring): with sparse snapshot paths, tight parameters would
# mostly measure sampling density, not the rule.
TARGET_STOP_TAKE_PROFIT = Decimal("0.30")
TARGET_STOP_STOP_LOSS = Decimal("-0.20")
TRAILING_STOP_FRACTION = Decimal("0.20")

# Labels mature within 1h; handoff entries older than this with a
# missing label have no recoverable price path. The bound also
# keeps the scan off the full observation history (same 72 h
# window the curve labeler uses).
LABEL_WINDOW = timedelta(hours=72)
CYCLE_INTERVAL_SECONDS = 300.0
CYCLE_LIMIT = 25
FETCH_TIMEOUT_SECONDS = 60

# Distinct from the curve labeler's advisory lock (731984210):
# the two labelers serialize on their own tables, not each other.
ADVISORY_LOCK_ID = 731984211


def graduated_shadow_outcomes_enabled(environ: dict | None = None) -> bool:
    """Env master switch for the outcomes loop; default on.

    Mirrors graduated_shadow_enabled: anything but an explicit
    false value keeps it on; the durable control is the data
    itself (no handoff rows, no labels).
    """
    raw = (environ or os.environ).get(
        "COLLECTOR_GRADUATED_SHADOW_OUTCOMES_ENABLED")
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
        env.get("COLLECTOR_GRADUATED_SHADOW_OUTCOMES_INTERVAL_SECONDS"),
        CYCLE_INTERVAL_SECONDS, 60.0, 1800.0,
        "collector_graduated_shadow_outcomes_interval_seconds_invalid")


def cycle_limit(environ: dict | None = None) -> int:
    env = environ or os.environ
    return _bounded_int(
        env.get("COLLECTOR_GRADUATED_SHADOW_OUTCOMES_CYCLE_LIMIT"),
        CYCLE_LIMIT, 1, 200,
        "collector_graduated_shadow_outcomes_cycle_limit_invalid")


def _decimal(value: Any) -> Decimal | None:
    try:
        result = Decimal(str(value))
    except Exception:
        return None
    return result if result.is_finite() and result > 0 else None


def _net(gross: Decimal) -> Decimal:
    """Hypothetical net of a gross fraction under the flat haircut."""
    return gross - TOTAL_COST_HAIRCUT


def _rule_result(entry_price: Decimal, exit_price: Decimal,
                 exit_at: datetime, entry_at: datetime,
                 reason: str) -> dict:
    gross = exit_price / entry_price - Decimal(1)
    return {
        "exit_price_usd": str(exit_price),
        "exit_offset_seconds": int((exit_at - entry_at).total_seconds()),
        "exit_reason": reason,
        "gross_return_fraction": str(gross),
        "net_return_fraction": str(_net(gross)),
    }


def _exit_rule_results(entry_price: Decimal, entry_at: datetime,
                       path: list[dict], exit_row: dict) -> dict:
    """Evaluate the shadow exit rules on one horizon's price path.

    ``path`` is the entry..exit sample list (entry first, horizon
    endpoint last) as ``{observed_at, price (Decimal)}`` dicts.
    Every rule exits at an observed sample at that sample's price;
    a rule that never triggers falls back to the horizon endpoint
    (reason ``time``), which makes ``time`` the base label itself.
    """
    exit_price = exit_row["price"]
    results = {
        "time": _rule_result(
            entry_price, exit_price, exit_row["observed_at"],
            entry_at, "time"),
    }
    # Fixed target/stop: first sample (after the entry sample)
    # whose return crosses either band wins; bands cannot both
    # cross at one sample.
    target_stop = results["time"]
    for sample in path[1:]:
        change = sample["price"] / entry_price - Decimal(1)
        if change >= TARGET_STOP_TAKE_PROFIT:
            target_stop = _rule_result(
                entry_price, sample["price"], sample["observed_at"],
                entry_at, "target")
            break
        if change <= TARGET_STOP_STOP_LOSS:
            target_stop = _rule_result(
                entry_price, sample["price"], sample["observed_at"],
                entry_at, "stop")
            break
    results["target_stop"] = target_stop
    # Trailing stop: exit at the first sample at or below
    # (1 - trail) x the running maximum price up to that sample.
    trailing = results["time"]
    running_max = entry_price
    for sample in path[1:]:
        if sample["price"] > running_max:
            running_max = sample["price"]
        if sample["price"] <= running_max * (Decimal(1) - TRAILING_STOP_FRACTION):
            trailing = _rule_result(
                entry_price, sample["price"], sample["observed_at"],
                entry_at, "trailing")
            break
    results["trailing"] = trailing
    return results


def build_graduated_shadow_label(observation: dict, snapshots: list[dict],
                                 horizon_seconds: int) -> dict | None:
    """Build one horizon label for a graduated shadow entry.

    ``observation`` is the M3 handoff row (``shadow_id``, ``mint``,
    ``observed_at``); ``snapshots`` are the mint's DEX snapshots
    (``snapshot_id``, ``pair_address``, ``price_usd``,
    ``observed_at``) from the observation time forward, any order.
    Same discipline as the curve labeler: returns None when the
    pair's path is missing, immature or too sparse to label
    honestly.
    """
    if horizon_seconds not in HORIZONS_SECONDS:
        raise ValueError("unsupported_shadow_horizon")
    if not snapshots:
        return None
    observed_at = observation["observed_at"]
    ordered = sorted(snapshots, key=lambda row: row["observed_at"])
    entry = next((
        row for row in ordered
        if observed_at <= row["observed_at"]
        <= observed_at + timedelta(seconds=ENTRY_LOOKAHEAD_SECONDS)
        and _decimal(row["price_usd"]) is not None
    ), None)
    if entry is None:
        return None
    entry_price = _decimal(entry["price_usd"])
    if entry_price is None:
        return None
    pair = entry["pair_address"]
    target = entry["observed_at"] + timedelta(seconds=horizon_seconds)
    deadline = target + timedelta(seconds=ENDPOINT_GRACE_SECONDS)
    path_rows = [
        row for row in ordered
        if row["pair_address"] == pair
        and entry["observed_at"] <= row["observed_at"] <= deadline
        and _decimal(row["price_usd"]) is not None
    ]
    endpoints = [row for row in path_rows
                 if target <= row["observed_at"] <= deadline]
    if not endpoints:
        return None
    exit_row = endpoints[0]
    exit_price = _decimal(exit_row["price_usd"])
    if exit_price is None:
        return None
    # Include the endpoint only; later snapshots cannot leak into
    # this horizon.
    path_rows = [row for row in path_rows
                 if row["observed_at"] <= exit_row["observed_at"]]
    if len(path_rows) < MIN_SAMPLES:
        return None
    gaps = [
        (b["observed_at"] - a["observed_at"]).total_seconds()
        for a, b in zip(path_rows, path_rows[1:])
    ]
    max_gap = math.ceil(max(gaps, default=0.0))
    if max_gap > MAX_DEX_SNAPSHOT_GAP_SECONDS:
        return None
    path = [{"observed_at": row["observed_at"],
             "price": _decimal(row["price_usd"])} for row in path_rows]
    if any(sample["price"] is None for sample in path):
        return None
    prices = [sample["price"] for sample in path]
    max_price, min_price = max(prices), min(prices)
    gross = exit_price / entry_price - Decimal(1)
    favorable = max(Decimal(0), max_price / entry_price - Decimal(1))
    adverse = min(Decimal(0), min_price / entry_price - Decimal(1))
    exit_sample = {"observed_at": exit_row["observed_at"],
                   "price": exit_price}
    return {
        "shadow_id": int(observation["shadow_id"]),
        "mint": observation["mint"],
        "pair_address": pair,
        "horizon_seconds": horizon_seconds,
        "entry_observed_at": observed_at,
        "entry_snapshot_id": int(entry["snapshot_id"]),
        "exit_snapshot_id": int(exit_row["snapshot_id"]),
        "entry_price_usd": str(entry_price),
        "exit_price_usd": str(exit_price),
        "max_price_usd": str(max_price),
        "min_price_usd": str(min_price),
        "sample_count": len(path),
        "max_gap_seconds": max_gap,
        "shadow_return_fraction": str(gross),
        "net_return_fraction": str(_net(gross)),
        "cost_haircut_fraction": str(TOTAL_COST_HAIRCUT),
        "max_favorable_excursion_fraction": str(favorable),
        "max_adverse_excursion_fraction": str(adverse),
        "exit_rules": _exit_rule_results(
            entry_price, entry["observed_at"], path, exit_sample),
        "label_source": LABEL_SOURCE,
    }


CANDIDATES_SQL = """
    SELECT o.shadow_id, o.mint, o.observed_at,
           ARRAY(
             SELECT h.seconds
             FROM unnest(ARRAY[300,900,3600]::int[]) h(seconds)
             WHERE o.observed_at <= now() - ((h.seconds + 120) * interval '1 second')
               AND NOT EXISTS (
                 SELECT 1 FROM paper_graduated_shadow_outcomes x
                 WHERE x.shadow_id = o.shadow_id
                   AND x.horizon_seconds = h.seconds)
             ORDER BY h.seconds
           ) AS missing_horizons
    FROM paper_graduated_shadow_observations o
    WHERE o.engine_handoff = TRUE
      AND o.observed_at >= $1
      AND o.observed_at <= now() - interval '420 seconds'
      AND EXISTS (
        SELECT 1
        FROM unnest(ARRAY[300,900,3600]::int[]) h(seconds)
        WHERE o.observed_at <= now() - ((h.seconds + 120) * interval '1 second')
          AND NOT EXISTS (
            SELECT 1 FROM paper_graduated_shadow_outcomes x
            WHERE x.shadow_id = o.shadow_id
              AND x.horizon_seconds = h.seconds)
      )
    ORDER BY o.observed_at ASC
    LIMIT $2"""

PATH_SQL = """
    SELECT snapshot_id, pair_address, price_usd, observed_at
    FROM collector_market_snapshots
    WHERE token_mint = $1 AND target_is_base = TRUE
      AND price_usd > 0 AND liquidity_usd > 0
      AND observed_at >= $2
      AND observed_at <= $2 + interval '3840 seconds'
    ORDER BY observed_at ASC, liquidity_usd DESC, snapshot_id ASC"""

INSERT_SQL = """INSERT INTO paper_graduated_shadow_outcomes
                   (cohort_source, shadow_authorizes, shadow_id, mint,
                    pair_address, market_venue, horizon_seconds,
                    entry_observed_at, entry_snapshot_id, exit_snapshot_id,
                    entry_price_usd, exit_price_usd, max_price_usd,
                    min_price_usd, sample_count, max_gap_seconds,
                    shadow_return_fraction, net_return_fraction,
                    cost_haircut_fraction,
                    max_favorable_excursion_fraction,
                    max_adverse_excursion_fraction, exit_rules, label_source)
                VALUES ('graduated_shadow', FALSE, $1, $2, $3, 'pumpswap',
                        $4, $5, $6, $7, $8::numeric, $9::numeric,
                        $10::numeric, $11::numeric, $12, $13,
                        $14::numeric, $15::numeric, $16::numeric,
                        $17::numeric, $18::numeric, $19::jsonb, $20)
                ON CONFLICT (shadow_id, horizon_seconds) DO NOTHING"""


def label_insert_args(label: dict) -> tuple:
    return (
        label["shadow_id"],
        label["mint"],
        label["pair_address"],
        label["horizon_seconds"],
        label["entry_observed_at"],
        label["entry_snapshot_id"],
        label["exit_snapshot_id"],
        label["entry_price_usd"],
        label["exit_price_usd"],
        label["max_price_usd"],
        label["min_price_usd"],
        label["sample_count"],
        label["max_gap_seconds"],
        label["shadow_return_fraction"],
        label["net_return_fraction"],
        label["cost_haircut_fraction"],
        label["max_favorable_excursion_fraction"],
        label["max_adverse_excursion_fraction"],
        json.dumps(label["exit_rules"]),
        label["label_source"],
    )


async def label_matured_graduated_entries(pool, *,
                                          limit: int | None = None,
                                          now: datetime | None = None) -> int:
    """Persist matured 5m/15m/60m labels for M3 handoff entries.

    Idempotent (UNIQUE + ON CONFLICT DO NOTHING, plus the
    missing-horizon filter). The population is tiny next to the
    curve labeler's -- handoffs are tens per day, not thousands --
    so the scan is a plain oldest-first bounded pass over the
    last 72 h instead of the curve's hash rotation; an entry whose
    path stays unlabelable is retried until it leaves the window,
    exactly like the curve's.
    """
    effective_limit = cycle_limit() if limit is None else limit
    if not 1 <= effective_limit <= 1000:
        raise ValueError("graduated_shadow_label_limit_out_of_range")
    current = now or datetime.now(timezone.utc)
    inserted = 0
    entry_missing = 0
    label_attempts = 0
    label_missing = 0
    entries = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1)", ADVISORY_LOCK_ID)
            candidates = await conn.fetch(
                CANDIDATES_SQL, current - LABEL_WINDOW, effective_limit,
                timeout=FETCH_TIMEOUT_SECONDS)
            for candidate in candidates:
                missing = [int(h) for h in candidate["missing_horizons"]]
                if not missing:
                    continue
                entries += 1
                rows = await conn.fetch(
                    PATH_SQL, candidate["mint"], candidate["observed_at"],
                    timeout=FETCH_TIMEOUT_SECONDS)
                snapshots = [dict(row) for row in rows]
                observation = {
                    "shadow_id": candidate["shadow_id"],
                    "mint": candidate["mint"],
                    "observed_at": candidate["observed_at"],
                }
                built_any = False
                for horizon in missing:
                    if horizon not in HORIZONS_SECONDS:
                        continue
                    label_attempts += 1
                    label = build_graduated_shadow_label(
                        observation, snapshots, horizon)
                    if label is None:
                        label_missing += 1
                        continue
                    built_any = True
                    await conn.execute(
                        INSERT_SQL, *label_insert_args(label))
                    inserted += 1
                if not built_any:
                    entry_missing += 1
    LOG.info(
        "graduated_shadow_labeler candidates=%d entries_attempted=%d "
        "entries_unlabelable=%d label_attempts=%d "
        "labels_rejected_for_sparse_or_invalid_path=%d inserted=%d",
        len(candidates), entries, entry_missing, label_attempts,
        label_missing, inserted)
    return inserted


async def graduated_shadow_outcomes_loop(pool) -> None:
    """Periodic labelling of matured M3 entries, failure-isolated.

    Like the other analysis loops: a failed cycle logs and retries
    on the next interval; it can never take down intake, decode or
    discovery with it. It intentionally does not read the M3 mode
    row (see module docstring).
    """
    interval = cycle_interval_seconds()
    while True:
        try:
            await label_matured_graduated_entries(pool)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "graduated_shadow_outcomes_cycle_failed error=%s",
                type(exc).__name__)
        await asyncio.sleep(interval)
