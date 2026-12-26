"""Walk-forward OOS study on reconciled, closed PAPER ledger trades.

Unlike shadow_walk_forward, this module uses realized closed-ledger net returns.
It never trains on open positions, candidate price paths, synthetic fixtures, or
unreconciled fills. The report is research-only and cannot change strategy gates.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import os
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean

from collector.portfolio_allocation import _lcb95, _profit_factor

MIN_TRAINING_PER_BUCKET = 30
MIN_OOS_CLOSED_TRADES = 300
# Graduation gates (ChatGPT audit 2026-12-19 §6). Acceptance criteria only:
# meeting them is research evidence, never LIVE authorization. Fail-closed:
# a missing/uncomputable metric fails its gate by name, never passes silently.
GRADUATION_MIN_PROFIT_FACTOR = 1.35
GRADUATION_MAX_DRAWDOWN_FRACTION = 0.15
GRADUATION_MIN_HAC_LCB95 = 0.0
# Fee drag = sealed costs / sealed gross PnL over the pooled OOS
# series (same definition as portfolio_allocator MAX_FEE_DRAG).
GRADUATION_MAX_FEE_DRAG_FRACTION = 0.40
GRADUATION_MIN_REGIMES = 2
MAX_ROWS = 1_000_000
FOLD_FRACTIONS = ((0.50, 0.65), (0.65, 0.80), (0.80, 1.00))

FETCH_CLOSED_LEDGER_SQL = """
SELECT p.position_id, p.status, p.opened_at, p.closed_at,
       e.outcome_id, e.regime, e.setup, e.net_return_fraction,
       e.closed_at AS outcome_closed_at, 'reconciled_paper_fill_ledger'::text AS source,
       ts.net_return_fraction::text AS scored_net_return_fraction,
       ts.net_pnl_sol::text AS scored_net_pnl_sol,
       ts.entry_notional_sol::text AS scored_entry_notional_sol,
       p.realized_net_pnl_sol::text AS position_net_pnl_sol,
       e.manifest_digest AS outcome_manifest_digest,
       e.gross_lamports AS outcome_gross_lamports,
       e.success_cost_lamports AS outcome_success_cost_lamports,
       e.failed_cost_lamports AS outcome_failed_cost_lamports,
       e.rent_loss_lamports AS outcome_rent_loss_lamports,
       e.net_lamports AS outcome_net_lamports,
       m.manifest_digest, m.manifest, m.attempt_count,
       m.gross_lamports, m.success_cost_lamports,
       m.failed_cost_lamports, m.rent_loss_lamports,
       m.net_lamports, m.entry_notional_lamports,
       COALESCE(SUM(f.realized_net_pnl_sol), 0)::text AS fills_net_pnl_sol,
       COALESCE(SUM(f.token_quantity) FILTER (WHERE f.side='buy'), 0)::text AS buy_qty,
       COALESCE(SUM(f.token_quantity) FILTER (WHERE f.side='sell'), 0)::text AS sell_qty,
       COUNT(f.fill_id)::bigint AS fill_count
FROM paper_positions p
LEFT JOIN paper_edge_outcomes e ON e.position_id=p.position_id
  AND e.outcome_version=2 AND e.manifest_digest IS NOT NULL
LEFT JOIN paper_trade_scores ts ON ts.position_id=p.position_id
LEFT JOIN trade_cost_manifests m ON m.trade_id=p.position_id::text
  AND m.account_id=p.account_id
LEFT JOIN paper_fills f ON f.position_id=p.position_id
WHERE ($1::uuid IS NULL OR p.account_id=$1)
  AND ($2::timestamptz IS NULL OR p.opened_at >= $2)
  AND ($3::timestamptz IS NULL OR p.opened_at < $3)
GROUP BY p.position_id, p.status, p.opened_at, p.closed_at,
         e.outcome_id, e.regime, e.setup, e.net_return_fraction,
         e.closed_at, ts.net_return_fraction, ts.net_pnl_sol, ts.entry_notional_sol, p.realized_net_pnl_sol,
         e.manifest_digest, e.gross_lamports, e.success_cost_lamports,
         e.failed_cost_lamports, e.rent_loss_lamports, e.net_lamports,
         m.manifest_digest, m.manifest, m.attempt_count, m.gross_lamports,
         m.success_cost_lamports, m.failed_cost_lamports,
         m.rent_loss_lamports, m.net_lamports, m.entry_notional_lamports
ORDER BY COALESCE(e.closed_at,p.closed_at,p.opened_at), p.position_id
LIMIT $4
"""

FETCH_CANDIDATE_COHORT_SQL = """
SELECT c.mint, c.candidate_state, c.first_seen_at, c.last_seen_at,
       c.strategy_input_ready, c.entry_authorized, c.missing_evidence,
       tl.completeness AS launch_completeness,
       cp.completeness AS checkpoint_completeness,
       cp.sell_quote_available, cp.sell_quote_age_ms,
       cp.sell_depth_to_position_ratio::text AS sell_depth_to_position_ratio
FROM paper_candidate_queue c
LEFT JOIN token_launches tl ON tl.mint=c.mint
LEFT JOIN LATERAL (
    SELECT completeness,sell_quote_available,sell_quote_age_ms,sell_depth_to_position_ratio
    FROM launch_checkpoints
    WHERE mint=c.mint
    ORDER BY captured_at DESC,checkpoint_name
    LIMIT 1
) cp ON TRUE
WHERE ($1::timestamptz IS NULL OR c.first_seen_at >= $1)
  AND ($2::timestamptz IS NULL OR c.first_seen_at < $2)
ORDER BY c.first_seen_at,c.mint
LIMIT $3
"""


def _finite(value):
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _sealed_fee_fields(row, *, net_return, position_pnl_sol):
    """(gross_lamports, cost_lamports, entry_notional_lamports, reason) from the sealed manifest.

    Fee drag is only ever computed from a verified sealed manifest:
    the canonical digest is recomputed, manifest/outcome/table
    columns must agree, and net must reconcile with gross - costs,
    the position PnL and the net return (2-lamport tolerance, as in
    the edge-history reconciliation). Absent manifest data yields
    (None, None, None, None): the row may still be studied, but the
    graduation fee-drag gate then fails closed as unavailable.
    Present-but-incoherent data excludes the row by name.
    """
    manifest = row.get("manifest")
    if isinstance(manifest, str):
        try:
            manifest = json.loads(manifest)
        except ValueError:
            return None, None, None, "sealed_manifest_unparseable"
    if manifest is None and row.get("manifest_digest") is None:
        return None, None, None, None
    if not isinstance(manifest, dict):
        return None, None, None, "sealed_manifest_missing"
    digest = row.get("manifest_digest")
    if (not isinstance(digest, str) or len(digest) != 64
            or manifest.get("manifest_digest") != digest
            or row.get("outcome_manifest_digest") != digest
            or manifest.get("schema_version") != 2
            or str(manifest.get("trade_id")) != str(row.get("position_id"))):
        return None, None, None, "sealed_manifest_identity_mismatch"
    unsigned = {k: v for k, v in manifest.items() if k != "manifest_digest"}
    try:
        encoded = json.dumps(
            unsigned, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError):
        return None, None, None, "sealed_manifest_not_canonicalizable"
    if hashlib.sha256(encoded).hexdigest() != digest:
        return None, None, None, "sealed_manifest_digest_mismatch"
    values = {}
    for field in ("gross_lamports", "success_cost_lamports",
                  "failed_cost_lamports", "rent_loss_lamports",
                  "net_lamports"):
        value = manifest.get(field)
        if isinstance(value, bool) or not isinstance(value, int):
            return None, None, None, "sealed_manifest_amount_invalid"
        if row.get(field) != value or row.get(f"outcome_{field}") != value:
            return None, None, None, "sealed_manifest_column_mismatch"
        values[field] = value
    costs = (values["success_cost_lamports"]
             + values["failed_cost_lamports"]
             + values["rent_loss_lamports"])
    if min(values["success_cost_lamports"], values["failed_cost_lamports"],
           values["rent_loss_lamports"]) < 0:
        return None, None, None, "sealed_manifest_amount_invalid"
    if values["net_lamports"] != values["gross_lamports"] - costs:
        return None, None, None, "sealed_manifest_net_incoherent"
    entry_notional = manifest.get("entry_notional_lamports")
    if (isinstance(entry_notional, bool)
            or not isinstance(entry_notional, int) or entry_notional <= 0
            or row.get("entry_notional_lamports") != entry_notional):
        return None, None, None, "sealed_manifest_notional_invalid"
    if abs(position_pnl_sol * 1_000_000_000 - values["net_lamports"]) > 2:
        return None, None, None, "sealed_manifest_net_pnl_mismatch"
    if abs(net_return * entry_notional - values["net_lamports"]) > 2:
        return None, None, None, "sealed_manifest_net_return_mismatch"
    return values["gross_lamports"], costs, entry_notional, None


def normalize_ledger_row(row):
    """Return a strictly reconciled closed trade or a stable exclusion reason."""
    if not isinstance(row, dict):
        return None, "invalid_row"
    if row.get("status") != "closed" or row.get("closed_at") is None:
        return None, "position_not_closed"
    if row.get("source") != "reconciled_paper_fill_ledger" or row.get("outcome_id") is None:
        return None, "closed_position_missing_reconciled_outcome"
    try:
        buy = _finite(row.get("buy_qty"))
        sell = _finite(row.get("sell_qty"))
        regime = int(row["regime"])
        setup = int(row["setup"])
        opened = row["opened_at"]
        closed = row["closed_at"]
        outcome_closed = row["outcome_closed_at"]
        outcome_id = int(row["outcome_id"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return None, "invalid_ledger_identity_or_timestamps"
    if buy is None or sell is None or buy <= 0:
        return None, "missing_buy_or_sell_fill"
    if abs(buy - sell) > max(1e-12, abs(buy) * 1e-9):
        return None, "buy_sell_quantity_not_reconciled"
    if not isinstance(opened, datetime) or not isinstance(closed, datetime) or not isinstance(outcome_closed, datetime):
        return None, "invalid_ledger_timestamps"
    if opened.tzinfo is None or closed.tzinfo is None or outcome_closed.tzinfo is None:
        return None, "naive_ledger_timestamp"
    if closed < opened or outcome_closed != closed or outcome_id <= 0:
        return None, "ledger_close_timestamp_mismatch"
    if not 0 <= regime <= 255 or not 0 <= setup <= 65535:
        return None, "invalid_entry_bucket"
    net = _finite(row.get("net_return_fraction"))
    scored_net = _finite(row.get("scored_net_return_fraction"))
    fills_pnl = _finite(row.get("fills_net_pnl_sol"))
    position_pnl = _finite(row.get("position_net_pnl_sol"))
    scored_pnl = _finite(row.get("scored_net_pnl_sol"))
    entry_notional = _finite(row.get("scored_entry_notional_sol"))
    if net is None or not -1.0 <= net <= 10.0:
        return None, "invalid_realized_net_return"
    if scored_net is None or abs(net - scored_net) > 1e-9:
        return None, "edge_outcome_profit_score_mismatch"
    if (fills_pnl is None or position_pnl is None or scored_pnl is None
            or entry_notional is None or entry_notional <= 0.0):
        return None, "missing_scored_or_ledger_pnl"
    pnl_tolerance = max(1e-12, abs(position_pnl) * 1e-9)
    if abs(fills_pnl - position_pnl) > pnl_tolerance or abs(scored_pnl - position_pnl) > pnl_tolerance:
        return None, "fill_position_score_pnl_mismatch"
    if abs(net - scored_pnl / entry_notional) > 1e-9:
        return None, "score_return_not_derived_from_net_pnl"
    gross_lamports, cost_lamports, entry_notional_lamports, fee_reason = _sealed_fee_fields(
        row, net_return=net, position_pnl_sol=position_pnl)
    if fee_reason:
        return None, fee_reason
    return {
        "position_id": str(row["position_id"]),
        "outcome_id": outcome_id,
        "opened_at": opened.astimezone(timezone.utc),
        "closed_at": closed.astimezone(timezone.utc),
        "regime": regime,
        "setup": setup,
        "bucket": f"regime={regime}/setup={setup}",
        "net_return_fraction": net,
        "gross_lamports": gross_lamports,
        "cost_lamports": cost_lamports,
        "entry_notional_lamports": entry_notional_lamports,
    }, None


def max_drawdown_fraction(values):
    """Max peak-to-trough drawdown of chronological compounded equity.

    ``values`` must already be in chronological (closed_at) order; each is a
    net return fraction applied multiplicatively to a unit equity curve.
    A return <= -1 wipes the curve out (drawdown 1.0) and it stays wiped:
    later returns cannot resurrect equity that no longer exists.
    Returns None for an empty series (unknown, never a fabricated zero).
    """
    if not values:
        return None
    equity = 1.0
    peak = 1.0
    worst = 0.0
    for value in values:
        if not math.isfinite(value):
            return None
        equity *= max(0.0, 1.0 + value)
        peak = max(peak, equity)
        if peak > 0:
            worst = max(worst, 1.0 - equity / peak)
    return worst


def _metrics(values):
    if not values:
        return {"n": 0, "mean_net_return": None, "hac_lcb95": None,
                "win_rate": None, "profit_factor": None,
                "max_drawdown_fraction": None, "final_equity_multiple": None}
    profit_factor = _profit_factor(values)
    equity = 1.0
    for value in values:
        equity *= max(0.0, 1.0 + value)
    return {
        "n": len(values),
        "mean_net_return": mean(values),
        "hac_lcb95": _lcb95(values),
        "win_rate": sum(value > 0 for value in values) / len(values),
        "profit_factor": profit_factor if math.isfinite(profit_factor) else None,
        "profit_factor_infinite": not math.isfinite(profit_factor),
        "max_drawdown_fraction": max_drawdown_fraction(values),
        "final_equity_multiple": equity,
    }


def graduation_verdict(metrics):
    """Fail-closed graduation verdict over pooled selected OOS metrics.

    Gates: n>=300 reconciled closed OOS trades, net profit factor >=1.35,
    compounded-equity max drawdown <=15%, HAC LCB95 > 0, sealed fee
    drag (costs/gross) <=40% and at least 2 distinct regimes in the
    pooled OOS series. Missing fee/regime data fails closed by name:
    an unmeasured drag or an unknown regime spread never passes.
    Every unmet or
    uncomputable gate is named in ``failures``; ``passed`` is True only
    when the list is empty. An infinite profit factor (zero losing trades
    in the OOS series) satisfies the PF gate and is flagged as such.
    """
    failures = []
    n = metrics.get("n") or 0
    if n < MIN_OOS_CLOSED_TRADES:
        failures.append("insufficient_oos_closed_trades")
    profit_factor = metrics.get("profit_factor")
    if metrics.get("profit_factor_infinite"):
        pass  # no losing OOS trade: PF is unbounded, above any finite gate
    elif profit_factor is None or not math.isfinite(profit_factor):
        failures.append("profit_factor_unavailable")
    elif profit_factor < GRADUATION_MIN_PROFIT_FACTOR:
        failures.append("profit_factor_below_1_35")
    drawdown = metrics.get("max_drawdown_fraction")
    if drawdown is None or not math.isfinite(drawdown):
        failures.append("max_drawdown_unavailable")
    elif drawdown > GRADUATION_MAX_DRAWDOWN_FRACTION:
        failures.append("max_drawdown_above_15pct")
    hac = metrics.get("hac_lcb95")
    if hac is None or not math.isfinite(hac):
        failures.append("hac_lcb95_unavailable")
    elif hac <= GRADUATION_MIN_HAC_LCB95:
        failures.append("hac_lcb95_not_positive")
    fee_drag = metrics.get("fee_drag_fraction")
    if fee_drag is None or not math.isfinite(fee_drag) or fee_drag < 0:
        failures.append("fee_drag_unavailable")
    elif fee_drag > GRADUATION_MAX_FEE_DRAG_FRACTION:
        failures.append("fee_drag_above_40_pct_of_gross")
    regime_count = metrics.get("regime_count")
    if regime_count is None or isinstance(regime_count, bool) \
            or not isinstance(regime_count, int) or regime_count < 0:
        failures.append("regime_data_unavailable")
    elif regime_count < GRADUATION_MIN_REGIMES:
        failures.append("insufficient_regimes")
    return {
        "passed": not failures,
        "failures": failures,
        "thresholds": {
            "min_oos_closed_trades": MIN_OOS_CLOSED_TRADES,
            "min_profit_factor": GRADUATION_MIN_PROFIT_FACTOR,
            "max_drawdown_fraction": GRADUATION_MAX_DRAWDOWN_FRACTION,
            "hac_lcb95_must_exceed": GRADUATION_MIN_HAC_LCB95,
            "max_fee_drag_fraction": GRADUATION_MAX_FEE_DRAG_FRACTION,
            "min_regimes": GRADUATION_MIN_REGIMES,
        },
        "observed": {
            "oos_closed_trades": n,
            "profit_factor": profit_factor,
            "profit_factor_infinite": bool(metrics.get("profit_factor_infinite")),
            "max_drawdown_fraction": drawdown,
            "hac_lcb95": hac,
            "fee_drag_fraction": fee_drag,
            "regime_count": regime_count,
        },
        "interpretation": (
            "Graduation is a research acceptance gate over reconciled PAPER "
            "OOS closes. Passing it is not LIVE authorization; failing it "
            "keeps the study unreported as edge evidence."
        ),
    }


def _bucket_selection(training):
    grouped = defaultdict(list)
    for row in training:
        grouped[row["bucket"]].append(row["net_return_fraction"])
    selected = []
    diagnostics = {}
    for bucket, values in sorted(grouped.items()):
        metrics = _metrics(values)
        eligible = (
            len(values) >= MIN_TRAINING_PER_BUCKET
            and metrics["mean_net_return"] is not None
            and metrics["mean_net_return"] > 0
            and metrics["hac_lcb95"] is not None
            and metrics["hac_lcb95"] > 0
        )
        diagnostics[bucket] = {**metrics, "selected": eligible}
        if eligible:
            selected.append(bucket)
    return selected, diagnostics


def summarize_candidate_risk_cohort(rows):
    """Report failed/unverified launch and observed sellability attrition separately.

    These are real collector observations, not realized returns. Missing evidence
    stays unknown and is never relabelled as a sellable or failed token.
    """
    counts = Counter()
    for row in rows:
        counts["candidates"] += 1
        counts[f"candidate_state:{row.get('candidate_state') or 'unknown'}"] += 1
        completeness = row.get("launch_completeness")
        if completeness == "complete":
            counts["verified_launches"] += 1
        elif completeness in ("invalid", "censored"):
            counts["failed_or_censored_launches"] += 1
        elif completeness == "partial":
            counts["partial_launches"] += 1
        else:
            counts["unverified_launches"] += 1

        ratio = _finite(row.get("sell_depth_to_position_ratio"))
        quote_available = row.get("sell_quote_available")
        if quote_available is False or (ratio is not None and ratio < 1.0):
            counts["observed_unsellable_or_insufficient_depth"] += 1
        elif quote_available is True and ratio is not None and ratio >= 1.0:
            counts["observed_sellable_at_checkpoint_size"] += 1
        else:
            counts["sellability_unknown"] += 1

        if row.get("entry_authorized") is True:
            counts["candidate_entry_authorized"] += 1
    return {
        "status": "reported" if rows else "no_candidate_rows",
        "sample_unit": "unique_mint_from_paper_candidate_queue",
        "scope": "observed_paper_candidate_queue_not_census_of_all_onchain_launches",
        "candidate_count": counts["candidates"],
        "candidate_states": {
            key.split(":", 1)[1]: value
            for key, value in counts.items() if key.startswith("candidate_state:")
        },
        "verified_launches": counts["verified_launches"],
        "failed_or_censored_launches": counts["failed_or_censored_launches"],
        "partial_launches": counts["partial_launches"],
        "unverified_launches": counts["unverified_launches"],
        "observed_unsellable_or_insufficient_depth": counts["observed_unsellable_or_insufficient_depth"],
        "observed_sellable_at_checkpoint_size": counts["observed_sellable_at_checkpoint_size"],
        "sellability_unknown": counts["sellability_unknown"],
        "candidate_entry_authorized": counts["candidate_entry_authorized"],
        "interpretation": (
            "Collector launch/sellability attrition only. These rows are not trades, "
            "not realized PnL and are never inserted into the OOS return series."
        ),
    }


def analyze(rows, *, excluded=None, candidate_rows=None):
    """Expanding chronological walk-forward; selection uses training only."""
    ordered = sorted(rows, key=lambda row: (row["closed_at"], row["outcome_id"]))
    if len(ordered) < 2:
        return {
            "status": "insufficient_data",
            "method": "expanding_walk_forward_realized_closed_paper_ledger",
            "eligible_closed_trades": len(ordered),
            "oos_selected_closed_trades": 0,
            "minimum_oos_closed_trades": MIN_OOS_CLOSED_TRADES,
            "pooled_selected_oos": _metrics([]),
            "selected_oos_series": [],
            "oos_start_at_ms": None,
            "oos_calibration_before_ms": None,
            "graduation": graduation_verdict(_metrics([])),
            "folds": [], "excluded": dict(excluded or {}),
            "latency_sensitivity": {
                "status": "not_evaluable",
                "reason": "The ledger does not persist quote-capture timestamps and executable market replay at delayed entry horizons.",
            },
            "limitations": [
                "Closed-trade ledger does not contain failed launches that never opened a position.",
                "Unsellable/open positions are excluded from realized closed-return metrics and reported separately.",
                "This study is PAPER ledger evidence, not mainnet execution evidence.",
                "Counterfactual entry-delay sensitivity is not evaluated: quote-capture timestamps and replayable executable price paths are not persisted.",
            ],
        }
    folds = []
    all_oos = []
    n = len(ordered)
    for fold_index, (train_fraction, test_end_fraction) in enumerate(FOLD_FRACTIONS, 1):
        train_end = max(1, min(n - 1, int(n * train_fraction)))
        test_end = n if test_end_fraction >= 1.0 else min(n, int(n * test_end_fraction))
        training = ordered[:train_end]
        testing = ordered[train_end:test_end]
        if test_end <= train_end or not testing:
            continue
        # Purge positions whose holding period overlaps the information
        # cutoff. A trade that opened before the last training close was
        # already exposed to the market before bucket selection could have
        # been made; assigning its later close to OOS would leak that overlap.
        train_cutoff = training[-1]["closed_at"]
        purged = [row for row in testing if row["opened_at"] <= train_cutoff]
        post_purge_testing = [row for row in testing if row["opened_at"] > train_cutoff]
        selected, training_metrics = _bucket_selection(training)
        selected_set = set(selected)
        oos = [row for row in post_purge_testing if row["bucket"] in selected_set]
        all_oos.extend(oos)
        values = [row["net_return_fraction"] for row in oos]
        folds.append({
            "fold": fold_index,
            "train_closed_at_max": train_cutoff.isoformat(),
            "oos_closed_at_min": (
                post_purge_testing[0]["closed_at"].isoformat()
                if post_purge_testing else None),
            "oos_closed_at_max": (
                post_purge_testing[-1]["closed_at"].isoformat()
                if post_purge_testing else None),
            "training_n": len(training),
            "test_n": len(testing),
            "test_n_after_purge": len(post_purge_testing),
            "purged_overlapping_positions": len(purged),
            "purge_cutoff_closed_at": train_cutoff.isoformat(),
            "selected_buckets": selected,
            "training_bucket_metrics": training_metrics,
            "selected_bucket_oos": _metrics(values),
            "selected_bucket_oos_by_bucket": {
                bucket: _metrics([row["net_return_fraction"] for row in oos if row["bucket"] == bucket])
                for bucket in selected
            },
        })
    # The OOS folds are disjoint by construction; deduplicate defensively by position.
    unique = {row["position_id"]: row for row in all_oos}
    oos_rows = sorted(unique.values(), key=lambda row: (row["closed_at"], row["outcome_id"]))
    # oos_rows are chronological, so the compounded-equity drawdown inside
    # _metrics follows real event time, not fold or bucket order.
    metrics = _metrics([row["net_return_fraction"] for row in oos_rows])
    # Fee drag from sealed manifests only, over the pooled OOS
    # series: sum(costs)/sum(gross). Any OOS row without verified
    # sealed fee data, or a non-positive gross sum, leaves the drag
    # unavailable and the graduation gate fails closed.
    if oos_rows and all(
            isinstance(row.get("gross_lamports"), int)
            and isinstance(row.get("cost_lamports"), int)
            for row in oos_rows):
        gross_sum = sum(row["gross_lamports"] for row in oos_rows)
        cost_sum = sum(row["cost_lamports"] for row in oos_rows)
        metrics["fee_drag_fraction"] = (
            cost_sum / gross_sum if gross_sum > 0 and cost_sum >= 0 else None)
    else:
        metrics["fee_drag_fraction"] = None
    regimes = {row["regime"] for row in oos_rows
               if isinstance(row.get("regime"), int)
               and not isinstance(row.get("regime"), bool)}
    metrics["regime_count"] = (
        len(regimes) if oos_rows and len(regimes) >= 1
        and all(isinstance(row.get("regime"), int) for row in oos_rows)
        else None)
    graduation = graduation_verdict(metrics)
    if graduation["passed"]:
        status = "reported"
    elif metrics["n"] < MIN_OOS_CLOSED_TRADES:
        status = "insufficient_data"
    else:
        status = "failed"
    return {
        "status": status,
        "method": "expanding_walk_forward_realized_closed_paper_ledger",
        "sample_unit": "one fully reconciled closed position",
        "selection_rule": "training-only bucket with n>=30, mean net return>0 and Newey-West/Bartlett HAC LCB95>0",
        "purging_rule": "OOS positions must open strictly after the last training position closes; overlapping holding periods are purged",
        "hac_order": "chronological closed-trade event time; folds are disjoint",
        "eligible_closed_trades": len(ordered),
        "oos_selected_closed_trades": metrics["n"],
        "minimum_oos_closed_trades": MIN_OOS_CLOSED_TRADES,
        "pooled_selected_oos": metrics,
        "selected_oos_series": [{
            "position_id": row["position_id"],
            "opened_at_ms": int(row["opened_at"].timestamp() * 1000),
            "regime": row["regime"],
            "setup": row["setup"],
            "bucket": row["bucket"],
            "closed_at": row["closed_at"].isoformat(),
            "closed_at_ms": int(row["closed_at"].timestamp() * 1000),
            "net_return_fraction": row["net_return_fraction"],
            "gross_return_fraction": (
                row["gross_lamports"] / row["entry_notional_lamports"]
                if isinstance(row.get("gross_lamports"), int)
                and isinstance(row.get("entry_notional_lamports"), int)
                and row["entry_notional_lamports"] > 0 else None
            ),
            "all_in_cost_fraction": (
                row["cost_lamports"] / row["entry_notional_lamports"]
                if isinstance(row.get("cost_lamports"), int)
                and isinstance(row.get("entry_notional_lamports"), int)
                and row["entry_notional_lamports"] > 0 else None
            ),
        } for row in oos_rows],
        "oos_start_at_ms": (
            int(oos_rows[0]["closed_at"].timestamp() * 1000) if oos_rows else None
        ),
        # Pre-OOS exit calibration must predate the earliest OOS entry,
        # not merely the earliest OOS close. Otherwise an exit outcome
        # occurring after an OOS position opened could leak into its risk
        # calibration even though the OOS return itself is chronologically held out.
        "oos_calibration_before_ms": (
            min(int(row["opened_at"].timestamp() * 1000) for row in oos_rows)
            if oos_rows else None
        ),
        "graduation": graduation,
        "folds": folds,
        "excluded": dict(excluded or {}),
        "latency_sensitivity": {
            "status": "not_evaluable",
            "reason": "The ledger does not persist quote-capture timestamps and executable market replay at delayed entry horizons.",
        },
        "candidate_risk_cohort": summarize_candidate_risk_cohort(candidate_rows or []) if candidate_rows is not None else {
            "status": "not_loaded",
            "interpretation": "Candidate launch and sellability attrition was not supplied; no zero counts are inferred.",
        },
        "limitations": [
            "Failed launches without a persisted PAPER position are not represented in the closed-trade ledger.",
            "Positions that remain open, including potentially unsellable positions, are not treated as realized zero-return trades; they are counted as exclusions.",
            "The report cannot infer execution costs absent from the ledger. It uses persisted realized net_return_fraction only.",
            "A reported study is research evidence, not authorization to unfreeze PAPER or enable LIVE.",
            "Counterfactual entry-delay sensitivity is not evaluated: quote-capture timestamps and replayable executable price paths are not persisted.",
        ],
    }


def load_rows_from_json(path, key="rows"):
    raw = Path(path).read_text(encoding="utf-8")
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return parsed[key] if isinstance(parsed.get(key), list) else None
        if isinstance(parsed, list):
            return parsed if key == "rows" else None
    except json.JSONDecodeError:
        pass
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def load_candidate_rows_from_bundle(path):
    try:
        parsed = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if isinstance(parsed, dict) and isinstance(parsed.get("candidate_rows"), list):
        return parsed["candidate_rows"]
    return None


async def fetch_rows(account_id, since, until, max_rows):
    try:
        import asyncpg
    except ImportError as exc:
        raise RuntimeError("asyncpg_required_for_postgres_mode") from exc
    dsn = os.environ.get("DATABASE_URL", "")
    if not dsn:
        raise RuntimeError("DATABASE_URL_required")
    conn = await asyncpg.connect(dsn, command_timeout=30, server_settings={
        "default_transaction_read_only": "on",
        "statement_timeout": "20000",
        "idle_in_transaction_session_timeout": "5000",
    })
    try:
        rows = await conn.fetch(FETCH_CLOSED_LEDGER_SQL, account_id, since, until, max_rows + 1)
        if len(rows) > max_rows:
            raise RuntimeError("closed_ledger_row_cap_reached_narrow_time_range")
        return [dict(row) for row in rows]
    finally:
        await conn.close()


async def fetch_candidate_rows(since, until, max_rows):
    try:
        import asyncpg
    except ImportError as exc:
        raise RuntimeError("asyncpg_required_for_postgres_mode") from exc
    dsn = os.environ.get("DATABASE_URL", "")
    if not dsn:
        raise RuntimeError("DATABASE_URL_required")
    conn = await asyncpg.connect(dsn, command_timeout=30, server_settings={
        "default_transaction_read_only": "on",
        "statement_timeout": "20000",
        "idle_in_transaction_session_timeout": "5000",
    })
    try:
        rows = await conn.fetch(FETCH_CANDIDATE_COHORT_SQL, since, until, max_rows + 1)
        if len(rows) > max_rows:
            raise RuntimeError("candidate_cohort_row_cap_reached_narrow_time_range")
        return [dict(row) for row in rows]
    finally:
        await conn.close()


def build_report(raw_rows, candidate_rows=None):
    normalized = []
    excluded = Counter()
    seen = set()
    for raw in raw_rows:
        row, reason = normalize_ledger_row(raw)
        if reason:
            excluded[reason] += 1
            continue
        if row["position_id"] in seen:
            excluded["duplicate_position_id"] += 1
            continue
        seen.add(row["position_id"])
        normalized.append(row)
    report = analyze(normalized, excluded=excluded, candidate_rows=candidate_rows)
    report["candidate_risk_cohort"] = (
        summarize_candidate_risk_cohort(candidate_rows)
        if candidate_rows is not None else {
            "status": "not_loaded",
            "interpretation": "Candidate launch and sellability attrition was not supplied; no zero counts are inferred.",
        }
    )
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-json")
    parser.add_argument("--candidate-input-json")
    parser.add_argument("--account-id")
    parser.add_argument("--since")
    parser.add_argument("--until")
    parser.add_argument("--output", default="./artifacts/closed-trade-walk-forward.json")
    parser.add_argument("--max-rows", type=int, default=MAX_ROWS)
    args = parser.parse_args()
    if args.max_rows < 1 or args.max_rows > MAX_ROWS:
        parser.error("--max-rows must be between 1 and 1000000")
    since = datetime.fromisoformat(args.since.replace("Z", "+00:00")) if args.since else None
    until = datetime.fromisoformat(args.until.replace("Z", "+00:00")) if args.until else None
    for value in (since, until):
        if value is not None and value.tzinfo is None:
            parser.error("--since/--until must include a timezone")
    if since and until and since >= until:
        parser.error("--since must be earlier than --until")
    if args.input_json:
        raw = load_rows_from_json(args.input_json)
        if raw is None:
            parser.error("--input-json must contain a rows array or JSONL rows")
        candidate_raw = (
            load_rows_from_json(args.candidate_input_json)
            if args.candidate_input_json else load_candidate_rows_from_bundle(args.input_json)
        )
    else:
        if not args.account_id:
            parser.error("--account-id is required for database runs; use --input-json for explicit offline bundles")
        try:
            account_id = uuid.UUID(args.account_id)
        except ValueError:
            parser.error("--account-id must be a UUID")
        raw = asyncio.run(fetch_rows(account_id, since, until, args.max_rows))
        candidate_raw = (
            load_rows_from_json(args.candidate_input_json)
            if args.candidate_input_json else asyncio.run(fetch_candidate_rows(since, until, args.max_rows))
        )
    report = build_report(raw, candidate_rows=candidate_raw)
    report["generated_at"] = datetime.now(timezone.utc).isoformat()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True, default=str))
    raise SystemExit(0 if report["status"] == "reported" else 3)


if __name__ == "__main__":
    main()
