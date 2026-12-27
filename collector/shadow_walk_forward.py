"""Walk-forward analysis of counterfactual shadow outcomes (step 1 of calibration).

Reads persisted ``paper_strategy_shadow_outcomes`` rows -- real strategy
decisions joined to the real subsequent same-pair price path -- and estimates
gross edge per bucket with expanding-window training and out-of-sample
evaluation. This is a research-only reporting tool:

* It never writes to the production gates, never sets
  ``expected_gross_edge_fraction`` (which stays ``None`` until a real closed
  cohort exists), never changes thresholds, and never touches LIVE, signing,
  broadcast, or Mainnet.
* Shadow rows are counterfactual price-path observations, not fills. They
  record no fees, slippage, MEV, sellability, or order-book depth. The only
  cost treatment here is a flat haircut using the repo's measured round-trip
  cost fraction (default 0.0206, the value asserted in
  ``test_strategy_evidence_fields.py``), optionally stressed at 1.5x. That
  haircut is not a per-trade realized cost.
* Buckets mirror the Rust ``NetEdgeLearner`` (``engine/src/edge_optimizer.rs``):
  a bucket is ``regime/setup`` from the observation evidence
  (``evidence->'adaptive_edge'``) when present, and falls back to
  ``decision_action`` plus a 20-point decision-score band when the evidence
  carries no regime/setup. A bucket is always scoped to one horizon: the
  bucket key is ``(horizon_seconds, bucket)``, so 5m, 15m and 60m rows of
  the same bucket are never averaged together. A bucket needs at least 30
  training samples (the learner's ``MIN_SAMPLES``), a positive mean net
  return after the flat cost haircut, and a positive HAC 95% lower bound
  on net return in its training window to be selected for out-of-sample
  evaluation -- the research mirror of the learner's ``AllowValidated``
  rule, which requires mean net > 0 and LCB95 HAC net > 0 on realized net
  returns. The learner's five-consecutive-losses Block has no shadow
  analogue (shadow rows are not a closed-trade sequence) and is not
  mirrored here.
* Learner and fallback buckets are never mixed in the report: every row
  carries ``bucket_source`` (``"learner"`` when regime/setup evidence
  exists, ``"fallback"`` otherwise), and per-fold and pooled metrics are
  broken down by source and by horizon (``by_horizon_and_source`` /
  ``selected_buckets_by_source`` / ``learner_buckets_by_horizon``).
  Fallback buckets are a reporting stand-in for rows the learner never
  bucketed; they are NOT learner buckets, and a positive fallback result
  says nothing about any ``regime/setup`` the learner tracks. The report
  also carries ``learner_coverage`` (top level and per fold) with an
  explicit warning when no row carries regime/setup evidence, so a
  vacuous learner section can never be mistaken for learner evidence.
* Folds mirror ``collector/strategy_research.py``: expanding window,
  timestamp-quantile boundaries ``(0.50, 0.65), (0.65, 0.80), (0.80, 1.00)``,
  selection on the training window only, test window strictly after it.
  At least 500 out-of-sample observations are required before any setup can
  be considered validated (see ``docs/ADAPTIVE_INDICATOR_INTELLIGENCE.md``);
  below that the report status is ``insufficient_data``.

What this does NOT prove: no fills exist, so this cannot establish realized
net edge, fill rates, executable size, or live profitability. A positive
out-of-sample gross edge here is evidence that the decision rule pointed at
favourable price paths, and is a precondition -- not a substitute -- for the
localnet acceptance (step 2) and the supervised 2-month PAPER calibration
cohort (step 3) that must precede any calibrated
``expected_gross_edge_fraction``.

Data access: the default source is Postgres via ``DATABASE_URL`` (read-only,
single bounded SELECT; run only when the VPS is idle -- never while the
expiry/maintenance sequence runs). ``--input-json`` runs the same analysis
offline against an export (JSON array or NDJSON) with no database access.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import os
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from collector.portfolio_allocation import _lcb95

HORIZONS_SECONDS = (300, 900, 3600)
DECISION_ACTIONS = ("Reject", "Watch", "EnterPaper", "EnterPaperResearch")
LABEL_SOURCES = (
    "dexscreener_same_pair_snapshot_path",
    "geckoterminal_1m_ohlcv_same_pair_path",
)
# Mirrors the Rust NetEdgeLearner MIN_SAMPLES (engine/src/edge_optimizer.rs).
MIN_BUCKET_SAMPLES = 30
# Minimum out-of-sample observations before any setup can be considered
# validated (docs/ADAPTIVE_INDICATOR_INTELLIGENCE.md).
MIN_OOS_OBSERVATIONS = 500
# Expanding-window folds, mirroring collector/strategy_research.py.
FOLD_FRACTIONS = ((0.50, 0.65), (0.65, 0.80), (0.80, 1.00))
# Measured round-trip cost fraction asserted in test_strategy_evidence_fields.
DEFAULT_ROUND_TRIP_COST_FRACTION = 0.0206
# Cost stress multiplier, mirroring collector/strategy_research.py.
COST_STRESS_MULTIPLIER = 1.5
# Plausibility bound mirroring the learner's accepted net-return range (-1, 10].
MAX_RETURN_FRACTION = 10.0
MAX_ROWS = 1_000_000

FETCH_SHADOW_ROWS_SQL = """SELECT s.account_id, s.observation_id, s.mint,
       s.horizon_seconds, s.observed_at_ms, s.decision_action, s.decision_score,
       s.shadow_return_fraction, s.max_favorable_excursion_fraction,
       s.max_adverse_excursion_fraction, s.sample_count, s.max_gap_seconds,
       s.label_source,
       CASE WHEN o.evidence->'adaptive_edge'->>'regime' ~ '^[0-9]+$'
            THEN (o.evidence->'adaptive_edge'->>'regime')::int END AS regime,
       CASE WHEN o.evidence->'adaptive_edge'->>'setup' ~ '^[0-9]+$'
            THEN (o.evidence->'adaptive_edge'->>'setup')::int END AS setup,
       o.stages_passed,
       o.calibration_mode
FROM paper_strategy_shadow_outcomes s
JOIN paper_strategy_observations o
  ON o.account_id = s.account_id AND o.observation_id = s.observation_id
WHERE ($1::uuid IS NULL OR s.account_id = $1)
  AND ($2::bigint IS NULL OR s.observed_at_ms >= $2)
  AND ($3::bigint IS NULL OR s.observed_at_ms < $3)
ORDER BY s.observed_at_ms ASC, s.observation_id ASC, s.horizon_seconds ASC
LIMIT $4"""

DOES_NOT_PROVE = (
    "No fills exist in shadow data: this cannot establish realized net edge, "
    "fill rates, executable size, slippage, fees beyond the flat cost haircut, "
    "MEV, sellability, or live profitability.",
    "Gross edge is a counterfactual price-path return from sampled DEX "
    "snapshots or 1m OHLCV candles, not an executable quote or net PnL.",
    "A positive out-of-sample gross edge does not set "
    "expected_gross_edge_fraction and does not open stage 5; only a closed "
    "PAPER cohort (calibration step 3) can do that.",
)


def score_band(score: int) -> str:
    """20-point decision-score band, e.g. 85 -> '80-99' (100 -> '100-100')."""
    low = min(score // 20 * 20, 100)
    high = min(low + 19, 100)
    return f"{low}-{high}"


def bucket_key(row: dict) -> str:
    """Learner-style bucket when regime/setup evidence exists, else action/score."""
    regime = row.get("regime")
    setup = row.get("setup")
    if isinstance(regime, int) and not isinstance(regime, bool) \
            and isinstance(setup, int) and not isinstance(setup, bool):
        return f"regime={regime}/setup={setup}"
    return f"action={row.get('decision_action')}/score_band={score_band(int(row['decision_score']))}"


def bucket_source(row: dict) -> str:
    """``"learner"`` when the row carries regime/setup evidence, else ``"fallback"``.

    Only ``"learner"`` buckets are buckets the Rust ``NetEdgeLearner`` tracks
    (``SetupKey { regime, setup }``). Fallback buckets group rows the learner
    never bucketed by decision action + score band; they must never be read
    as learner evidence.
    """
    regime = row.get("regime")
    setup = row.get("setup")
    if isinstance(regime, int) and not isinstance(regime, bool) \
            and isinstance(setup, int) and not isinstance(setup, bool):
        return "learner"
    return "fallback"


def _finite_float(value, *, minimum: float | None = None,
                 maximum: float | None = None) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(result):
        return None
    if minimum is not None and result < minimum:
        return None
    if maximum is not None and result > maximum:
        return None
    return result


def normalize_shadow_row(row: dict) -> tuple[dict | None, str | None]:
    """Validate one shadow row; reject (never clip or impute) invalid data.

    Returns ``(normalized_row, None)`` or ``(None, rejection_reason)``.
    """
    if not isinstance(row, dict):
        return None, "row_not_an_object"
    horizon = row.get("horizon_seconds")
    if horizon not in HORIZONS_SECONDS and str(horizon) not in ("300", "900", "3600"):
        return None, "unsupported_horizon"
    action = row.get("decision_action")
    if action not in DECISION_ACTIONS:
        return None, "unknown_decision_action"
    score = row.get("decision_score")
    if isinstance(score, bool) or not isinstance(score, int) or not 0 <= score <= 100:
        try:
            score = int(score)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return None, "invalid_decision_score"
        if not 0 <= score <= 100:
            return None, "invalid_decision_score"
    observed_at_ms = row.get("observed_at_ms")
    if isinstance(observed_at_ms, bool) or not isinstance(observed_at_ms, int) \
            or observed_at_ms <= 0:
        try:
            observed_at_ms = int(observed_at_ms)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return None, "invalid_observed_at_ms"
        if observed_at_ms <= 0:
            return None, "invalid_observed_at_ms"
    gross = _finite_float(row.get("shadow_return_fraction"),
                          minimum=-1.0, maximum=MAX_RETURN_FRACTION)
    if gross is None:
        return None, "invalid_shadow_return_fraction"
    mfe = _finite_float(row.get("max_favorable_excursion_fraction"), minimum=0.0)
    if mfe is None:
        return None, "invalid_max_favorable_excursion"
    mae = _finite_float(row.get("max_adverse_excursion_fraction"), maximum=0.0)
    if mae is None:
        return None, "invalid_max_adverse_excursion"
    sample_count = row.get("sample_count")
    if isinstance(sample_count, bool) or not isinstance(sample_count, int) \
            or sample_count < 3:
        return None, "insufficient_path_samples"
    max_gap = row.get("max_gap_seconds")
    if isinstance(max_gap, bool) or not isinstance(max_gap, int) \
            or not 0 <= max_gap <= 120:
        return None, "invalid_max_gap_seconds"
    label_source = row.get("label_source", LABEL_SOURCES[0])
    if label_source not in LABEL_SOURCES:
        return None, "unknown_label_source"
    account_id = row.get("account_id")
    observation_id = row.get("observation_id")
    mint = row.get("mint")
    if not isinstance(account_id, str) or not account_id \
            or not isinstance(observation_id, str) or not observation_id \
            or not isinstance(mint, str) or not mint:
        return None, "missing_identity_fields"
    regime = row.get("regime")
    setup = row.get("setup")
    for value in (regime, setup):
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            return None, "invalid_regime_or_setup"
    # Calibration cohort label (D1): rows whose decision passed stage 5 via
    # the calibration exemption. Old JSON exports predate the column and
    # carry no flag; they read as non-calibration rows, never as calibration.
    calibration_mode = row.get("calibration_mode", False)
    if not isinstance(calibration_mode, bool):
        return None, "invalid_calibration_mode"
    normalized = {
        "account_id": account_id,
        "observation_id": observation_id,
        "mint": mint,
        "horizon_seconds": int(horizon),
        "observed_at_ms": observed_at_ms,
        "decision_action": action,
        "decision_score": score,
        "bucket": bucket_key({
            "regime": regime, "setup": setup,
            "decision_action": action, "decision_score": score,
        }),
        "bucket_source": bucket_source({"regime": regime, "setup": setup}),
        "regime": regime,
        "setup": setup,
        "gross_return": gross,
        "max_favorable_excursion": mfe,
        "max_adverse_excursion": mae,
        "sample_count": sample_count,
        "max_gap_seconds": max_gap,
        "label_source": label_source,
        "stages_passed": row.get("stages_passed"),
        "calibration_mode": calibration_mode,
    }
    return normalized, None


def prepare_rows(rows: list[dict]) -> tuple[list[dict], dict]:
    """Normalize, deduplicate by (account, observation, horizon), sort by time."""
    counts = {"rows_seen": len(rows), "rows_loaded": 0,
              "duplicate_rows": 0, "rejected_rows": 0,
              "rejections": defaultdict(int)}
    seen: set[tuple[str, str, int]] = set()
    loaded: list[dict] = []
    for row in rows:
        normalized, reason = normalize_shadow_row(row)
        if normalized is None:
            counts["rejected_rows"] += 1
            counts["rejections"][reason] += 1
            continue
        key = (normalized["account_id"], normalized["observation_id"],
               normalized["horizon_seconds"])
        if key in seen:
            counts["duplicate_rows"] += 1
            continue
        seen.add(key)
        loaded.append(normalized)
    loaded.sort(key=lambda item: (item["observed_at_ms"], item["observation_id"],
                                  item["horizon_seconds"]))
    counts["rows_loaded"] = len(loaded)
    counts["rejections"] = dict(counts["rejections"])
    return loaded, counts


def dataset_digest(rows: list[dict]) -> str:
    """SHA-256 over canonical row fields, independent of input order."""
    fields = ("account_id", "observation_id", "mint", "horizon_seconds",
              "observed_at_ms", "decision_action", "decision_score",
              "shadow_return_fraction", "max_favorable_excursion_fraction",
              "max_adverse_excursion_fraction", "sample_count",
              "max_gap_seconds", "label_source")
    ordered = sorted(rows, key=lambda r: (str(r.get("account_id")),
                                          str(r.get("observation_id")),
                                          str(r.get("horizon_seconds"))))
    canonical = "\n".join(
        "|".join(str(row.get(field)) for field in fields) for row in ordered
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _profit_factor(values: list[float]) -> float | None:
    profits = sum(v for v in values if v > 0)
    losses = -sum(v for v in values if v < 0)
    if losses == 0:
        return float("inf") if profits > 0 else 0.0
    return profits / losses


def series_metrics(rows: list[dict], *, round_trip_cost_fraction: float,
                   cost_stress_multiplier: float) -> dict:
    """Gross/net summary of one return series; HAC LCB via the shared helper."""
    gross = [row["gross_return"] for row in rows]
    n = len(gross)
    if n == 0:
        return {"n": 0, "mean_gross_return": None, "lcb95_hac_gross": None,
                "win_rate": None, "profit_factor": None,
                "mean_max_favorable_excursion": None,
                "mean_max_adverse_excursion": None,
                "mean_net_return": None, "lcb95_hac_net": None,
                "mean_net_return_stressed": None, "lcb95_hac_net_stressed": None}
    net = [value - round_trip_cost_fraction for value in gross]
    net_stressed = [value - cost_stress_multiplier * round_trip_cost_fraction
                    for value in gross]
    return {
        "n": n,
        "mean_gross_return": sum(gross) / n,
        "lcb95_hac_gross": _lcb95(gross),
        "win_rate": sum(1 for value in gross if value > 0) / n,
        "profit_factor": _profit_factor(gross),
        "mean_max_favorable_excursion": (
            sum(row["max_favorable_excursion"] for row in rows) / n),
        "mean_max_adverse_excursion": (
            sum(row["max_adverse_excursion"] for row in rows) / n),
        "mean_net_return": sum(net) / n,
        "lcb95_hac_net": _lcb95(net),
        "mean_net_return_stressed": sum(net_stressed) / n,
        "lcb95_hac_net_stressed": _lcb95(net_stressed),
    }


def bucket_metrics(rows: list[dict], *, round_trip_cost_fraction: float,
                   cost_stress_multiplier: float) -> dict[str, dict]:
    grouped: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        grouped[row["bucket"]].append(row)
    return {
        bucket: series_metrics(bucket_rows,
                               round_trip_cost_fraction=round_trip_cost_fraction,
                               cost_stress_multiplier=cost_stress_multiplier)
        for bucket, bucket_rows in sorted(grouped.items())
    }


def bucket_metrics_by_source(rows: list[dict], *,
                             round_trip_cost_fraction: float,
                             cost_stress_multiplier: float) -> dict[str, dict[str, dict]]:
    """Per-bucket metrics split by bucket source (``"learner"`` / ``"fallback"``).

    Both keys are always present (empty dict when the source has no rows), so
    a reader can never mistake a fallback-only result for learner evidence.
    """
    result: dict[str, dict[str, dict]] = {"learner": {}, "fallback": {}}
    for source in ("learner", "fallback"):
        source_rows = [row for row in rows if row["bucket_source"] == source]
        if source_rows:
            result[source] = bucket_metrics(
                source_rows, round_trip_cost_fraction=round_trip_cost_fraction,
                cost_stress_multiplier=cost_stress_multiplier)
    return result


def rows_by_bucket_source(rows: list[dict]) -> dict[str, int]:
    """Row counts per bucket source; both keys always present."""
    counts = {"learner": 0, "fallback": 0}
    for row in rows:
        counts[row["bucket_source"]] += 1
    return counts


def bucket_metrics_by_horizon(rows: list[dict], *,
                              round_trip_cost_fraction: float,
                              cost_stress_multiplier: float) -> dict[int, dict[str, dict]]:
    """Per-bucket metrics split by horizon: the bucket key is ``(horizon, bucket)``.

    Horizons are never mixed inside one bucket: a bucket that is positive
    at 60m and negative at 5m is measured (and selected) independently at
    each horizon. Only horizons present in ``rows`` appear as keys.
    """
    grouped: dict[int, list[dict]] = defaultdict(list)
    for row in rows:
        grouped[row["horizon_seconds"]].append(row)
    return {
        horizon: bucket_metrics(
            horizon_rows, round_trip_cost_fraction=round_trip_cost_fraction,
            cost_stress_multiplier=cost_stress_multiplier)
        for horizon, horizon_rows in sorted(grouped.items())
    }


def bucket_metrics_by_horizon_and_source(
        rows: list[dict], *, round_trip_cost_fraction: float,
        cost_stress_multiplier: float) -> dict[int, dict[str, dict[str, dict]]]:
    """Per-bucket metrics split by horizon and by bucket source.

    Both source keys (``"learner"`` / ``"fallback"``) are always present
    under every horizon, so a reader can never mistake a fallback-only
    result for learner evidence at any horizon.
    """
    result: dict[int, dict[str, dict[str, dict]]] = {}
    for horizon in sorted({row["horizon_seconds"] for row in rows}):
        horizon_rows = [row for row in rows
                        if row["horizon_seconds"] == horizon]
        result[horizon] = bucket_metrics_by_source(
            horizon_rows, round_trip_cost_fraction=round_trip_cost_fraction,
            cost_stress_multiplier=cost_stress_multiplier)
    return result


LEARNER_COVERAGE_ZERO_WARNING = (
    "no_learner_rows: no row carries regime/setup evidence, so the learner "
    "section of this report is empty; fallback results say nothing about "
    "any regime/setup the learner tracks")


def learner_coverage(rows: list[dict]) -> dict:
    """How much of ``rows`` the learner actually bucketed.

    ``learner_fraction`` is the share of rows with ``bucket_source ==
    "learner"``. When it is 0 the report carries an explicit warning:
    a learner section built on zero rows is vacuous, and only the
    fallback reading (decision-rule signal, not learner evidence) applies.
    """
    total = len(rows)
    learner_rows = sum(1 for row in rows if row["bucket_source"] == "learner")
    return {
        "learner_rows": learner_rows,
        "total_rows": total,
        "learner_fraction": (learner_rows / total) if total else 0.0,
        "warning": LEARNER_COVERAGE_ZERO_WARNING if learner_rows == 0 else None,
    }


def select_buckets(train_metrics: dict[str, dict], *, min_bucket_samples: int) -> list[str]:
    """Research analogue of the learner's AllowValidated rule, on net edge.

    A bucket is selected only from its training window, only with at least
    ``min_bucket_samples`` training rows, a positive mean net return after
    the flat cost haircut, and a positive HAC 95% lower bound on net
    return -- mirroring ``NetEdgeLearner::assess`` (``AllowValidated``),
    which requires mean net > 0 and LCB95 HAC net > 0 on realized net
    returns. Selecting on gross edge would admit buckets the learner
    itself would reject once costs are applied. A constant training
    series yields no LCB and fails closed.
    """
    return [
        bucket for bucket, metrics in sorted(train_metrics.items())
        if metrics["n"] >= min_bucket_samples
        and metrics["mean_net_return"] is not None
        and metrics["mean_net_return"] > 0
        and metrics["lcb95_hac_net"] is not None
        and metrics["lcb95_hac_net"] > 0
    ]


def select_buckets_by_horizon(train_by_horizon: dict[int, dict[str, dict]],
                              *, min_bucket_samples: int) -> dict[int, list[str]]:
    """Per-horizon selection: the same bucket may be selected at one horizon only.

    Returns ``{horizon_seconds: [bucket, ...]}`` with a key for every
    horizon present in the training metrics. Selection is the net-edge
    rule of :func:`select_buckets`, applied independently per horizon.
    """
    return {
        horizon: select_buckets(metrics, min_bucket_samples=min_bucket_samples)
        for horizon, metrics in sorted(train_by_horizon.items())
    }


def _trailing_loss_streak(values: list[float]) -> int:
    streak = 0
    for value in reversed(values):
        if value < 0:
            streak += 1
        else:
            break
    return streak


def assess_with_prior(real_values: list[float],
                      pseudo_values: list[float]) -> dict:
    """Combined (prior + real) estimate: the Python mirror of the Rust
    shadow estimator (``engine/src/edge_prior.rs``), used to validate
    the prior mathematics offline against the design measurement.

    The combined series is ``pseudo_values ++ real_values`` assessed
    with the exact learner rules (five-loss cooldown first, then
    MIN_SAMPLES=30, then mean / HAC LCB signs). The result ALWAYS
    carries the provenance triple (``n_real``, ``kappa``,
    ``prior_mean``) and ``source="synthetic_prior"``: a combined
    estimate without its label does not exist. This function informs
    research only; the production authorization path
    (``NetEdgeLearner::assess`` / ``learner_edge_for``) never reads a
    prior, and nothing here writes to the ledger or the walk-forward
    graduation gate.

    Mirror caveat: the streak is computed from the visible series,
    while the Rust bucket assessment reads the learner's stored
    counter (which can also count losses already evicted from the
    200-sample window). On any series that fits the window the two
    agree exactly.
    """
    real = [float(value) for value in real_values]
    pseudo = [float(value) for value in pseudo_values]
    combined = pseudo + real
    n_real = len(real)
    kappa = len(pseudo)
    prior_mean = (sum(pseudo) / kappa) if kappa else None
    streak = (_trailing_loss_streak(real) if real
              else _trailing_loss_streak(pseudo))
    result = {
        "source": "synthetic_prior",
        "n_real": n_real,
        "kappa": kappa,
        "prior_mean": prior_mean,
        "sample_count": len(combined),
        "action": "ReduceResearchOnly",
        "mean_net_return": None,
        "lower_confidence_bound": None,
        "reason": "insufficient_closed_trade_sample",
    }
    if streak >= 5:
        result.update(action="Block", reason="five_consecutive_net_losses_cooldown")
        return result
    if len(combined) < MIN_BUCKET_SAMPLES:
        return result
    lcb = _lcb95(combined)
    if lcb is None:
        result.update(action="Block", reason="invalid_hac_edge_statistics")
        return result
    mean = sum(combined) / len(combined)
    result.update(mean_net_return=mean, lower_confidence_bound=lcb)
    if mean <= 0:
        result.update(action="Block", reason="negative_or_zero_mean_net_edge")
    elif lcb <= 0:
        result.update(reason="positive_mean_but_edge_not_statistically_clear")
    else:
        result.update(action="AllowValidated",
                      reason="positive_lower_bound_net_edge")
    return result


def run_walk_forward(rows: list[dict], *, folds=FOLD_FRACTIONS,
                     min_bucket_samples: int = MIN_BUCKET_SAMPLES,
                     round_trip_cost_fraction: float = DEFAULT_ROUND_TRIP_COST_FRACTION,
                     cost_stress_multiplier: float = COST_STRESS_MULTIPLIER) -> dict:
    """Expanding-window walk-forward over prepared (normalized, sorted) rows."""
    if not rows:
        return {"status": "insufficient_data",
                "reason": "no_shadow_rows",
                "calibration_status": "uncalibrated_no_closed_cohort",
                "expected_gross_edge_fraction": None,
                "learner_coverage": learner_coverage(rows),
                "folds": [], "pooled_out_of_sample": None,
                "does_not_prove": list(DOES_NOT_PROVE)}
    timestamps = sorted({row["observed_at_ms"] for row in rows})
    if len(timestamps) < 30:
        return {"status": "insufficient_data",
                "reason": "fewer_than_30_distinct_observation_timestamps",
                "calibration_status": "uncalibrated_no_closed_cohort",
                "expected_gross_edge_fraction": None,
                "learner_coverage": learner_coverage(rows),
                "distinct_timestamps": len(timestamps),
                "folds": [], "pooled_out_of_sample": None,
                "does_not_prove": list(DOES_NOT_PROVE)}
    dataset_start_ms = timestamps[0]
    dataset_end_ms = timestamps[-1]
    fold_reports: list[dict] = []
    pooled_oos_rows: list[dict] = []
    for fold_index, (train_fraction, test_fraction) in enumerate(folds, start=1):
        train_end = timestamps[min(len(timestamps) - 1,
                                   int((len(timestamps) - 1) * train_fraction))]
        test_end = timestamps[min(len(timestamps) - 1,
                                  int((len(timestamps) - 1) * test_fraction))]
        if test_end <= train_end:
            continue
        train_rows = [row for row in rows if row["observed_at_ms"] <= train_end]
        test_rows = [row for row in rows
                     if train_end < row["observed_at_ms"] <= test_end]
        # Metrics and selection are per (horizon, bucket): horizons are
        # never mixed inside one bucket.
        train_by_horizon = bucket_metrics_by_horizon(
            train_rows, round_trip_cost_fraction=round_trip_cost_fraction,
            cost_stress_multiplier=cost_stress_multiplier)
        train_by_horizon_and_source = bucket_metrics_by_horizon_and_source(
            train_rows, round_trip_cost_fraction=round_trip_cost_fraction,
            cost_stress_multiplier=cost_stress_multiplier)
        selected_by_horizon = select_buckets_by_horizon(
            train_by_horizon, min_bucket_samples=min_bucket_samples)
        # Flat union, kept for continuity: a bucket selected at any horizon
        # appears here, but selection itself is per horizon (above).
        selected = sorted({bucket for buckets in selected_by_horizon.values()
                           for bucket in buckets})
        selected_by_source = {
            source: sorted({bucket for horizon, buckets in selected_by_horizon.items()
                            for bucket in buckets
                            if bucket in train_by_horizon_and_source[horizon][source]})
            for source in ("learner", "fallback")
        }
        selected_test_rows = [row for row in test_rows
                             if row["bucket"] in selected_by_horizon.get(
                                 row["horizon_seconds"], [])]
        pooled_oos_rows.extend(selected_test_rows)
        # Counterfactual split of the test window: what the rule would have
        # entered vs what it rejected/watched (missed opportunity / false watch).
        entered = [row for row in test_rows
                   if row["decision_action"] in ("EnterPaper", "EnterPaperResearch")]
        not_entered = [row for row in test_rows
                       if row["decision_action"] in ("Reject", "Watch")]
        fold_reports.append({
            "fold": fold_index,
            "training_start_ms": dataset_start_ms,
            "training_end_ms": train_end,
            "test_start_ms_exclusive": train_end,
            "test_end_ms": test_end,
            "training_rows": len(train_rows),
            "test_rows": len(test_rows),
            "rows_by_bucket_source": {
                "training": rows_by_bucket_source(train_rows),
                "test": rows_by_bucket_source(test_rows),
            },
            "selected_buckets": selected,
            "selected_buckets_by_source": selected_by_source,
            "selected_buckets_by_horizon": selected_by_horizon,
            "training_metrics_by_horizon": train_by_horizon,
            "training_metrics_by_horizon_and_source": train_by_horizon_and_source,
            # Learner buckets only, per horizon: the only section that
            # speaks to the learner's SetupKey buckets at each horizon.
            "learner_buckets_by_horizon": {
                horizon: dict(by_source["learner"])
                for horizon, by_source in train_by_horizon_and_source.items()
            },
            "learner_coverage": {
                "training": learner_coverage(train_rows),
                "test": learner_coverage(test_rows),
            },
            "test_metrics_selected_buckets": series_metrics(
                selected_test_rows,
                round_trip_cost_fraction=round_trip_cost_fraction,
                cost_stress_multiplier=cost_stress_multiplier),
            "test_metrics_selected_by_horizon": bucket_metrics_by_horizon(
                selected_test_rows,
                round_trip_cost_fraction=round_trip_cost_fraction,
                cost_stress_multiplier=cost_stress_multiplier),
            "test_metrics_selected_by_horizon_and_source": (
                bucket_metrics_by_horizon_and_source(
                    selected_test_rows,
                    round_trip_cost_fraction=round_trip_cost_fraction,
                    cost_stress_multiplier=cost_stress_multiplier)),
            "test_metrics_all_buckets": series_metrics(
                test_rows, round_trip_cost_fraction=round_trip_cost_fraction,
                cost_stress_multiplier=cost_stress_multiplier),
            "test_counterfactual": {
                "entered_rows": len(entered),
                "entered_mean_gross_return": (
                    sum(row["gross_return"] for row in entered) / len(entered)
                    if entered else None),
                "not_entered_rows": len(not_entered),
                "not_entered_mean_gross_return": (
                    sum(row["gross_return"] for row in not_entered) / len(not_entered)
                    if not_entered else None),
            },
        })
    pooled = series_metrics(pooled_oos_rows,
                            round_trip_cost_fraction=round_trip_cost_fraction,
                            cost_stress_multiplier=cost_stress_multiplier)
    pooled_by_horizon = bucket_metrics_by_horizon(
        pooled_oos_rows, round_trip_cost_fraction=round_trip_cost_fraction,
        cost_stress_multiplier=cost_stress_multiplier)
    pooled_by_horizon_and_source = bucket_metrics_by_horizon_and_source(
        pooled_oos_rows, round_trip_cost_fraction=round_trip_cost_fraction,
        cost_stress_multiplier=cost_stress_multiplier)
    oos_n = pooled["n"]
    return {
        "status": "reported" if oos_n >= MIN_OOS_OBSERVATIONS else "insufficient_data",
        "reason": (None if oos_n >= MIN_OOS_OBSERVATIONS
                   else f"pooled_out_of_sample_observations_below_{MIN_OOS_OBSERVATIONS}"),
        "calibration_status": "uncalibrated_no_closed_cohort",
        "expected_gross_edge_fraction": None,
        "learner_coverage": learner_coverage(rows),
        "data_interval_ms": {"start": dataset_start_ms, "end": dataset_end_ms},
        "distinct_timestamps": len(timestamps),
        "min_bucket_samples": min_bucket_samples,
        "min_oos_observations": MIN_OOS_OBSERVATIONS,
        "costs": {
            "round_trip_cost_fraction": round_trip_cost_fraction,
            "cost_stress_multiplier": cost_stress_multiplier,
            "cost_source": (
                "flat haircut from the repo's measured round-trip cost fraction; "
                "shadow rows record no per-trade fees, slippage, or fill costs"),
        },
        "folds": fold_reports,
        "pooled_out_of_sample": {
            "metrics": pooled,
            "by_horizon": pooled_by_horizon,
            "by_horizon_and_source": pooled_by_horizon_and_source,
            "rows_by_bucket_source": rows_by_bucket_source(pooled_oos_rows),
        },
        "no_trade_baseline": {"trades": 0, "net_pnl_fraction": 0.0},
        "does_not_prove": list(DOES_NOT_PROVE),
    }


async def fetch_shadow_rows(database_url: str, *, account_id: str | None = None,
                           since_ms: int | None = None,
                           until_ms: int | None = None,
                           limit: int = MAX_ROWS) -> list[dict]:
    """Single bounded read-only SELECT; run only when the VPS/database is idle."""
    import asyncpg  # Lazy: pure analysis and tests must not need asyncpg.

    if not 1 <= limit <= MAX_ROWS:
        raise ValueError("shadow_fetch_limit_out_of_range")
    pool = await asyncpg.create_pool(
        database_url, min_size=1, max_size=2, command_timeout=120)
    try:
        async with pool.acquire() as conn:
            records = await conn.fetch(
                FETCH_SHADOW_ROWS_SQL, account_id, since_ms, until_ms, limit)
    finally:
        await pool.close()
    if len(records) >= limit:
        raise RuntimeError(
            "shadow_row_limit_reached; narrow the time range or raise --max-rows")
    return [dict(record) for record in records]


def load_rows_from_json(path: Path) -> list[dict]:
    """Load an export: a JSON array, or NDJSON (one row object per line)."""
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list):
        return parsed
    if isinstance(parsed, dict):
        return [parsed]
    rows = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def build_report(rows: list[dict], *, min_bucket_samples: int,
                 round_trip_cost_fraction: float,
                 cost_stress_multiplier: float) -> dict:
    prepared, counts = prepare_rows(rows)
    digest = dataset_digest(rows)
    report = run_walk_forward(
        prepared, min_bucket_samples=min_bucket_samples,
        round_trip_cost_fraction=round_trip_cost_fraction,
        cost_stress_multiplier=cost_stress_multiplier)
    horizons: dict[int, int] = defaultdict(int)
    actions: dict[str, int] = defaultdict(int)
    sources: dict[str, int] = defaultdict(int)
    accounts: dict[str, int] = defaultdict(int)
    calibration_rows = 0
    for row in prepared:
        horizons[row["horizon_seconds"]] += 1
        actions[row["decision_action"]] += 1
        sources[row["label_source"]] += 1
        accounts[row["account_id"]] += 1
        if row["calibration_mode"]:
            calibration_rows += 1
    report.update({
        "service": "pumppilot-shadow-walk-forward",
        "mode": "real_shadow_outcomes_counterfactual_price_paths_no_fills",
        "dataset_sha256": digest,
        "row_counts": counts,
        "rows_by_horizon_seconds": dict(sorted(horizons.items())),
        "rows_by_decision_action": dict(sorted(actions.items())),
        "rows_by_label_source": dict(sorted(sources.items())),
        "rows_by_account": dict(sorted(accounts.items())),
        "rows_by_bucket_source": rows_by_bucket_source(prepared),
        "learner_coverage": report.get("learner_coverage",
                                       learner_coverage(prepared)),
        # Calibration cohort (D1) is measurable separately from any other
        # research sample, but it is still counterfactual shadow data: it
        # never sets expected_gross_edge_fraction on its own.
        "rows_by_calibration_mode": {
            "calibration_mode": calibration_rows,
            "standard": len(prepared) - calibration_rows,
        },
        "execution": {
            "fills": False,
            "signing": False,
            "transaction_submission": False,
            "live_orders": False,
            "gate_changes": False,
        },
    })
    return report


async def run(args) -> int:
    if args.input_json:
        rows = load_rows_from_json(Path(args.input_json))
        source = f"json_export:{args.input_json}"
    else:
        database_url = os.getenv("DATABASE_URL", "").strip()
        if not database_url:
            raise RuntimeError(
                "DATABASE_URL is required unless --input-json is given; "
                "never pass credentials as CLI arguments")
        since_ms = until_ms = None
        if args.since:
            since = datetime.fromisoformat(args.since)
            if since.tzinfo is None:
                raise ValueError("--since must include a timezone offset")
            since_ms = int(since.astimezone(timezone.utc).timestamp() * 1000)
        if args.until:
            until = datetime.fromisoformat(args.until)
            if until.tzinfo is None:
                raise ValueError("--until must include a timezone offset")
            until_ms = int(until.astimezone(timezone.utc).timestamp() * 1000)
        rows = await fetch_shadow_rows(
            database_url, account_id=args.account_id,
            since_ms=since_ms, until_ms=until_ms, limit=args.max_rows)
        source = "postgres:paper_strategy_shadow_outcomes"
    report = build_report(
        rows, min_bucket_samples=args.min_bucket_samples,
        round_trip_cost_fraction=args.round_trip_cost_fraction,
        cost_stress_multiplier=args.cost_stress_multiplier)
    report["source"] = source
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    path = output / "shadow-walk-forward.json"
    path.write_text(json.dumps(report, indent=2, sort_keys=True, default=str),
                    encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True, default=str))
    return 0 if report.get("status") == "reported" else 3


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-json",
                        help="Offline export (JSON array or NDJSON) instead of Postgres")
    parser.add_argument("--account-id", help="Optional account UUID filter (Postgres mode)")
    parser.add_argument("--since", help="UTC ISO-8601 lower bound, including timezone")
    parser.add_argument("--until", help="UTC ISO-8601 upper bound, including timezone")
    parser.add_argument("--output-dir", default="./artifacts/shadow-walk-forward")
    parser.add_argument("--max-rows", type=int, default=MAX_ROWS)
    parser.add_argument("--min-bucket-samples", type=int, default=MIN_BUCKET_SAMPLES)
    parser.add_argument("--round-trip-cost-fraction", type=float,
                        default=DEFAULT_ROUND_TRIP_COST_FRACTION)
    parser.add_argument("--cost-stress-multiplier", type=float,
                        default=COST_STRESS_MULTIPLIER)
    args = parser.parse_args()
    if args.max_rows < 1 or args.min_bucket_samples < 1 \
            or args.round_trip_cost_fraction < 0 \
            or args.cost_stress_multiplier < 0:
        parser.error("limits, samples and cost parameters must be non-negative; "
                     "max-rows and min-bucket-samples must be >= 1")
    return args


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run(parse_args())))
