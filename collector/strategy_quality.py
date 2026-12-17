"""Continuous strategy quality monitor using reconciled closed trades and separate shadow warnings."""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

LOG = logging.getLogger("pumppilot.strategy_quality")
RECENT_WINDOW = 12
BASELINE_WINDOW = 30
MIN_RECENT_TRADES = 12
MONITOR_INTERVAL_SECONDS = 30
REPORT_INTERVAL_SECONDS = 300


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
    """Rows are newest-first and contain reconciled, fully closed paper trades only."""
    normalized = []
    for row in rows:
        ret = _decimal(row.get("net_return_fraction"))
        score = _decimal(row.get("profit_score"))
        if ret is None or ret < -1 or ret > 10:
            continue
        normalized.append((ret, score))
    recent = normalized[:RECENT_WINDOW]
    baseline = normalized[RECENT_WINDOW:RECENT_WINDOW + BASELINE_WINDOW]
    shadow = shadow or {}
    shadow_5m_count = int(shadow.get(300, {}).get("count", 0))
    shadow_15m_count = int(shadow.get(900, {}).get("count", 0))
    shadow_5m = _decimal(shadow.get(300, {}).get("mean_return"))
    shadow_15m = _decimal(shadow.get(900, {}).get("mean_return"))
    shadow_warning = (
        shadow_5m_count >= 8 and shadow_15m_count >= 8
        and shadow_5m is not None and shadow_15m is not None
        and shadow_5m <= Decimal("-0.03") and shadow_15m <= Decimal("-0.02")
    )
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
        "shadow_5m_count": shadow_5m_count,
        "shadow_5m_mean_return": str(shadow_5m) if shadow_5m is not None else None,
        "shadow_15m_count": shadow_15m_count,
        "shadow_15m_mean_return": str(shadow_15m) if shadow_15m is not None else None,
        "recommended_action": "observe",
        "reasons": [],
    }
    if len(recent) < MIN_RECENT_TRADES:
        if shadow_warning:
            result.update({
                "status": "degraded",
                "recommended_action": "reduce_new_risk",
                "reasons": ["shadow_forward_returns_deteriorating", "realized_sample_still_insufficient"],
            })
        else:
            result["reasons"] = ["insufficient_reconciled_closed_trades"]
        return result

    # Rows are newest-first; reverse for chronological equity/drawdown calculation.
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

    severe_loss = recent_mean <= Decimal("-0.02") and recent_pf is not None and recent_pf < Decimal("0.75")
    severe_score = mean_score is not None and mean_score < Decimal("35") and recent_mean < 0
    baseline_deterioration = (
        baseline_mean is not None
        and recent_mean <= baseline_mean - Decimal("0.015")
        and recent_pf is not None and recent_pf < Decimal("1.0")
    )
    reasons = []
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
    elif recent_mean > 0 and recent_pf is not None and recent_pf >= 1:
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
                """SELECT o.net_return_fraction::text AS net_return_fraction,s.profit_score
                   FROM paper_edge_outcomes o
                   LEFT JOIN paper_trade_scores s ON s.position_id=o.position_id
                   WHERE o.account_id=$1 AND o.outcome_version=2
                     AND o.manifest_digest IS NOT NULL
                   ORDER BY o.closed_at DESC,o.position_id DESC LIMIT $2""",
                account_id, RECENT_WINDOW + BASELINE_WINDOW,
            )
            shadow_rows = await conn.fetch(
                """WITH per_mint AS (
                     SELECT mint,horizon_seconds,avg(shadow_return_fraction) AS mean_return
                     FROM paper_strategy_shadow_outcomes
                     WHERE account_id=$1
                       -- WATCH bootstrap observations are counterfactual candidates, not fills.
                       -- Their labels may only degrade/freeze risk; they never authorize entry.
                       AND decision_action IN ('EnterPaper','EnterPaperResearch','Watch')
                       AND horizon_seconds IN (300,900)
                       AND observed_at_ms >= (EXTRACT(EPOCH FROM now()-interval '48 hours')*1000)::BIGINT
                     GROUP BY mint,horizon_seconds
                   )
                   SELECT horizon_seconds,count(*) AS sample_count,
                          avg(mean_return)::text AS mean_return
                   FROM per_mint GROUP BY horizon_seconds""",
                account_id,
            )
        shadow = {
            int(row["horizon_seconds"]): {
                "count": int(row["sample_count"]), "mean_return": row["mean_return"],
            } for row in shadow_rows
        }
        report = evaluate_strategy_health([dict(row) for row in rows], shadow)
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
                    or previous["evaluated_at"] < datetime.now(timezone.utc) - timedelta(seconds=REPORT_INTERVAL_SECONDS)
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
                # Critical is a one-way circuit breaker. Recovery never silently unfreezes.
                await conn.execute(
                    """UPDATE paper_accounts SET strategy_health_status=$2,
                       strategy_health_updated_at=now(),strategy_health_reason=$3,
                       entries_frozen=entries_frozen OR ($2='critical'),
                       entry_freeze_cause=CASE
                         WHEN entry_freeze_cause='integrity' THEN entry_freeze_cause
                         WHEN $2='critical' THEN 'risk_limit'
                         ELSE entry_freeze_cause
                       END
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
                LOG.info("strategy_quality_accounts_evaluated=%s", count)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.exception("strategy_quality_monitor_failed error_type=%s", type(exc).__name__)
        await asyncio.sleep(MONITOR_INTERVAL_SECONDS)
