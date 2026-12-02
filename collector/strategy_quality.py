"""Continuous strategy quality monitor using reconciled closed paper trades only.

Shadow price-path labels are deliberately excluded from realized strategy health.
"""
from __future__ import annotations

import asyncio
import logging
import json
from decimal import Decimal
from typing import Any

LOG = logging.getLogger("pumppilot.strategy_quality")
RECENT_WINDOW = 12
BASELINE_WINDOW = 30
MIN_RECENT_TRADES = 12
MONITOR_INTERVAL_SECONDS = 30


def _decimal(value: Any) -> Decimal | None:
    try:
        result = Decimal(str(value))
    except Exception:
        return None
    return result if result.is_finite() else None


def _profit_factor(values: list[Decimal]) -> Decimal | None:
    gains = sum((v for v in values if v > 0), Decimal(0))
    losses = -sum((v for v in values if v < 0), Decimal(0))
    if losses == 0:
        return Decimal("99") if gains > 0 else None
    return gains / losses


def _max_drawdown(values: list[Decimal]) -> Decimal:
    equity = Decimal(1)
    peak = Decimal(1)
    worst = Decimal(0)
    for value in values:
        equity *= max(Decimal("0.000000000001"), Decimal(1) + value)
        peak = max(peak, equity)
        if peak > 0:
            worst = max(worst, (peak - equity) / peak)
    return worst


def evaluate_strategy_health(rows: list[dict], shadow: dict | None = None) -> dict:
    """Rows are newest-first, each one a reconciled closed-trade outcome."""
    normalized = []
    for row in rows:
        ret = _decimal(row.get("net_return_fraction"))
        score = _decimal(row.get("profit_score"))
        if ret is None or ret < -1 or ret > 10:
            continue
        normalized.append((ret, score))
    recent = normalized[:RECENT_WINDOW]
    baseline = normalized[RECENT_WINDOW:RECENT_WINDOW + BASELINE_WINDOW]
    result = {
        "status": "insufficient_data",
        "recent_trade_count": len(recent),
        "baseline_trade_count": len(baseline),
        "recent_mean_return": None,
        "baseline_mean_return": None,
        "recent_profit_factor": None,
        "baseline_profit_factor": None,
        "recent_win_rate": None,
        "recent_mean_profit_score": None,
        "recent_max_drawdown": None,
        "shadow_5m_count": int((shadow or {}).get(300, {}).get("count", 0)),
        "shadow_5m_mean_return": (shadow or {}).get(300, {}).get("mean_return"),
        "shadow_15m_count": int((shadow or {}).get(900, {}).get("count", 0)),
        "shadow_15m_mean_return": (shadow or {}).get(900, {}).get("mean_return"),
        "recommended_action": "observe",
        "reasons": [],
    }
    shadow_5m = _decimal(result["shadow_5m_mean_return"])
    shadow_15m = _decimal(result["shadow_15m_mean_return"])
    shadow_warning = (
        result["shadow_5m_count"] >= 8 and result["shadow_15m_count"] >= 8
        and shadow_5m is not None and shadow_15m is not None
        and shadow_5m <= Decimal("-0.03") and shadow_15m <= Decimal("-0.02")
    )
    if len(recent) < MIN_RECENT_TRADES:
        if shadow_warning:
            result["status"] = "degraded"
            result["recommended_action"] = "reduce_new_risk"
            result["reasons"] = ["shadow_forward_returns_deteriorating", "realized_sample_still_insufficient"]
        else:
            result["reasons"] = ["insufficient_reconciled_closed_trades"]
        return result

    # Re-order chronologically for drawdown. Statistics remain based only on realized net returns.
    recent_values = [v for v, _ in reversed(recent)]
    baseline_values = [v for v, _ in reversed(baseline)]
    recent_mean = sum(recent_values, Decimal(0)) / Decimal(len(recent_values))
    baseline_mean = (
        sum(baseline_values, Decimal(0)) / Decimal(len(baseline_values))
        if baseline_values else None
    )
    recent_pf = _profit_factor(recent_values)
    baseline_pf = _profit_factor(baseline_values) if baseline_values else None
    scores = [s for _, s in recent if s is not None and 0 <= s <= 100]
    win_rate = Decimal(sum(1 for v in recent_values if v > 0)) / Decimal(len(recent_values))
    mean_score = sum(scores, Decimal(0)) / Decimal(len(scores)) if scores else None
    drawdown = _max_drawdown(recent_values)
    result.update({
        "recent_mean_return": str(recent_mean),
        "baseline_mean_return": str(baseline_mean) if baseline_mean is not None else None,
        "recent_profit_factor": str(recent_pf) if recent_pf is not None else None,
        "baseline_profit_factor": str(baseline_pf) if baseline_pf is not None else None,
        "recent_win_rate": str(win_rate),
        "recent_mean_profit_score": str(mean_score) if mean_score is not None else None,
        "recent_max_drawdown": str(drawdown),
    })

    reasons = []
    severe_loss = recent_mean <= Decimal("-0.02") and recent_pf is not None and recent_pf < Decimal("0.75")
    severe_score = mean_score is not None and mean_score < Decimal("35") and recent_mean < 0
    baseline_deterioration = (
        baseline_mean is not None
        and recent_mean <= baseline_mean - Decimal("0.015")
        and recent_pf is not None and recent_pf < Decimal("1.0")
    )
    if severe_loss or severe_score:
        status, action = "critical", "freeze_new_entries"
        reasons.append("sustained_negative_net_edge")
        if severe_score:
            reasons.append("profit_score_cohort_below_35")
    elif baseline_deterioration or shadow_warning:
        status, action = "degraded", "reduce_new_risk"
        if baseline_deterioration:
            reasons.append("recent_net_edge_deteriorated_vs_baseline")
        if shadow_warning:
            reasons.append("shadow_forward_returns_deteriorating")
    elif recent_mean > 0 and recent_pf is not None and recent_pf >= 1 and not shadow_warning:
        status, action = "healthy", "maintain"
        reasons.append("recent_reconciled_net_edge_positive")
    else:
        status, action = "degraded", "reduce_new_risk"
        reasons.append("recent_net_edge_not_confirmed")
    result.update({"status": status, "recommended_action": action, "reasons": reasons})
    return result


async def evaluate_accounts(pool, *, limit: int = 100) -> int:
    if not 1 <= limit <= 500:
        raise ValueError("strategy_health_account_limit_out_of_range")
    async with pool.acquire() as conn:
        accounts = await conn.fetch(
            "SELECT account_id FROM paper_accounts WHERE paused=FALSE ORDER BY created_at LIMIT $1",
            limit,
        )
    evaluated = 0
    for account in accounts:
        account_id = account["account_id"]
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT o.net_return_fraction::text AS net_return_fraction,
                          s.profit_score
                   FROM paper_edge_outcomes o
                   LEFT JOIN paper_trade_scores s ON s.position_id=o.position_id
                   WHERE o.account_id=$1
                   ORDER BY o.closed_at DESC,o.position_id DESC
                   LIMIT $2""",
                account_id, RECENT_WINDOW + BASELINE_WINDOW,
            )
        report = evaluate_strategy_health([dict(row) for row in rows])
        async with pool.acquire() as conn:
            async with conn.transaction():
                previous = await conn.fetchrow(
                    """SELECT status,recommended_action,reasons,evaluated_at
                       FROM paper_strategy_health_reports
                       WHERE account_id=$1 ORDER BY evaluated_at DESC,report_id DESC LIMIT 1""",
                    account_id,
                )
                changed = (
                    previous is None
                    or previous["status"] != report["status"]
                    or previous["recommended_action"] != report["recommended_action"]
                    or list(previous["reasons"] or []) != report["reasons"]
                    or previous["evaluated_at"] < datetime.now(timezone.utc).replace(microsecond=0)
                       - __import__("datetime").timedelta(minutes=5)
                )
                if changed:
                await conn.execute(
                    """INSERT INTO paper_strategy_health_reports
                       (account_id,status,recent_trade_count,baseline_trade_count,
                        recent_mean_return,baseline_mean_return,recent_profit_factor,
                        baseline_profit_factor,recent_win_rate,recent_mean_profit_score,
                        recent_max_drawdown,recommended_action,reasons,
                        shadow_5m_count,shadow_5m_mean_return,
                        shadow_15m_count,shadow_15m_mean_return)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14,$15,$16,$17)""",
                    account_id, report["status"], report["recent_trade_count"],
                    report["baseline_trade_count"], report["recent_mean_return"],
                    report["baseline_mean_return"], report["recent_profit_factor"],
                    report["baseline_profit_factor"], report["recent_win_rate"],
                    report["recent_mean_profit_score"], report["recent_max_drawdown"],
                    report["recommended_action"], json.dumps(report["reasons"]),
                    report["shadow_5m_count"], report["shadow_5m_mean_return"],
                    report["shadow_15m_count"], report["shadow_15m_mean_return"],
                )
                # Automatic circuit breaker is deliberately one-way. Recovery never
                # silently re-enables entries; an operator must explicitly review/unfreeze.
                await conn.execute(
                    """UPDATE paper_accounts SET strategy_health_status=$2,
                       strategy_health_updated_at=now(),strategy_health_reason=$3,
                       entries_frozen=entries_frozen OR ($2='critical')
                       WHERE account_id=$1""",
                    account_id, report["status"], "|".join(report["reasons"])[:240],
                )
        evaluated += 1
    return evaluated


async def monitor_loop(pool) -> None:
    while True:
        try:
            count = await evaluate_accounts(pool)
            if count:
                LOG.info("strategy_quality_reports_written=%s", count)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.exception("strategy_quality_monitor_failed error_type=%s", type(exc).__name__)
        await asyncio.sleep(MONITOR_INTERVAL_SECONDS)
