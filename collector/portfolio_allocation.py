"""Fail-closed quantitative portfolio gates and capital allocation.

Inputs are out-of-sample, closed-trade observations. Returns are fractions of
allocated strategy capital; costs must include swap, priority, compute, slippage
and any Jito tip actually paid. No signal generation or live execution occurs
in this module.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import floor, isfinite, sqrt
from statistics import mean, stdev
from typing import Iterable


@dataclass(frozen=True)
class StrategyPolicy:
    key: str
    min_oos_trades: int
    min_profit_factor: float
    max_drawdown_fraction: float
    max_consecutive_losses: int
    max_weight: float
    allowed_regimes: frozenset[str]


STRATEGY_POLICIES = {
    "selective_launch": StrategyPolicy(
        "selective_launch", 300, 1.40, 0.15, 5, 0.15,
        frozenset({"Expansion"}),
    ),
    "smart_money_wallet_alpha": StrategyPolicy(
        "smart_money_wallet_alpha", 300, 1.40, 0.15, 5, 0.25,
        frozenset({"Expansion", "Range"}),
    ),
    "liquidity_range": StrategyPolicy(
        "liquidity_range", 300, 1.30, 0.15, 5, 0.30,
        frozenset({"Range"}),
    ),
    "momentum_breakout_htf": StrategyPolicy(
        "momentum_breakout_htf", 300, 1.30, 0.15, 5, 0.25,
        frozenset({"Expansion"}),
    ),
    "mean_reversion_range": StrategyPolicy(
        "mean_reversion_range", 300, 1.30, 0.15, 5, 0.15,
        frozenset({"Range"}),
    ),
}

COST_STRESS_MULTIPLIER = 1.5
ROLLING_PAUSE_MIN_TRADES = 20
DEFAULT_DAILY_LOSS_LIMIT = 0.02
DEFAULT_MAX_TRADE_RISK = 0.01


@dataclass(frozen=True)
class StrategyObservation:
    gross_returns: tuple[float, ...]
    all_in_cost_fractions: tuple[float, ...]
    max_drawdown_fraction: float
    max_consecutive_losses: int
    health: str = "healthy"


def _valid_series(values: Iterable[float]) -> bool:
    return all(isinstance(v, (int, float)) and not isinstance(v, bool) and isfinite(v)
               for v in values)


def _t_critical_95(n: int) -> float:
    table = {
        2: 12.706, 3: 4.303, 4: 3.182, 5: 2.776, 6: 2.571,
        7: 2.447, 8: 2.365, 9: 2.306, 10: 2.262, 11: 2.228,
        12: 2.201, 13: 2.179, 14: 2.160, 15: 2.145, 16: 2.131,
        17: 2.120, 18: 2.110, 19: 2.101, 20: 2.093, 21: 2.086,
        22: 2.080, 23: 2.074, 24: 2.069, 25: 2.064, 26: 2.060,
        27: 2.056, 28: 2.052, 29: 2.048, 30: 2.045, 31: 2.042,
        32: 2.040, 33: 2.037, 34: 2.032, 35: 2.030, 36: 2.028,
        37: 2.026, 38: 2.024, 39: 2.023, 40: 2.021,
    }
    if n <= 40:
        return table.get(n, 12.706)
    if n <= 60:
        return 2.000
    if n <= 120:
        return 1.980
    return 1.960


def _lcb95(values: list[float]) -> float | None:
    """Newey-West/Bartlett HAC lower bound aligned with the Rust Edge Optimizer."""
    n = len(values)
    if n < 2 or not _valid_series(values):
        return None
    average = mean(values)
    centered = [value - average for value in values]
    gamma_zero = sum(value * value for value in centered) / n
    if gamma_zero <= 1e-24 * max(abs(average), 1.0) ** 2:
        return None
    bandwidth = max(1, min(n - 1, floor(4.0 * ((n / 100.0) ** (2.0 / 9.0)))))
    long_run_variance = gamma_zero
    for offset in range(1, bandwidth + 1):
        covariance = sum(
            left * right
            for left, right in zip(centered[offset:], centered[:n - offset])
        ) / n
        weight = 1.0 - offset / (bandwidth + 1.0)
        long_run_variance += 2.0 * weight * covariance
    if not isfinite(long_run_variance) or long_run_variance < 0:
        return None
    standard_error = sqrt(long_run_variance / n)
    lower_bound = average - _t_critical_95(n) * standard_error
    return lower_bound if isfinite(standard_error) and isfinite(lower_bound) else None


def _profit_factor(values: list[float]) -> float:
    profits = sum(v for v in values if v > 0)
    losses = -sum(v for v in values if v < 0)
    if losses == 0:
        return float("inf") if profits > 0 else 0.0
    return profits / losses


def _net_returns(observation: StrategyObservation) -> list[float] | None:
    gross = observation.gross_returns
    costs = observation.all_in_cost_fractions
    if len(gross) != len(costs) or not _valid_series(gross) or not _valid_series(costs):
        return None
    if any(cost < 0 for cost in costs):
        return None
    return [float(g) - COST_STRESS_MULTIPLIER * float(c)
            for g, c in zip(gross, costs)]


def evaluate_strategy(
    key: str, observation: StrategyObservation, regime: str, *,
    edge_assessment: dict | None = None,
) -> dict:
    """Apply the same OOS gate to every strategy; missing evidence fails closed."""
    policy = STRATEGY_POLICIES.get(key)
    if policy is None:
        return {"strategy": key, "eligible": False, "status": "rejected",
                "reasons": ["unknown_strategy"]}
    net = _net_returns(observation)
    if net is None:
        return {"strategy": key, "eligible": False, "status": "rejected",
                "reasons": ["invalid_or_missing_return_or_cost_series"]}

    n = len(net)
    gross = [float(v) for v in observation.gross_returns]
    costs = [float(v) for v in observation.all_in_cost_fractions]
    actual_net = [g - cost for g, cost in zip(gross, costs)]
    expectancy = mean(net) if n else None
    lcb = _lcb95(net)
    pf = _profit_factor(net)
    rolling_50 = net[-50:]
    rolling_100 = net[-100:]
    rolling_50_lcb = _lcb95(rolling_50) if len(rolling_50) >= ROLLING_PAUSE_MIN_TRADES else None
    rolling_100_lcb = _lcb95(rolling_100) if len(rolling_100) >= ROLLING_PAUSE_MIN_TRADES else None
    paused = (len(rolling_50) >= ROLLING_PAUSE_MIN_TRADES
              and (rolling_50_lcb is None or rolling_50_lcb <= 0))
    gross_total = sum(gross)
    fee_drag_pct = (sum(costs) / gross_total * 100.0) if gross_total > 0 else None

    reasons: list[str] = []
    if n < policy.min_oos_trades:
        reasons.append("insufficient_oos_trades")
    if lcb is None or lcb <= 0:
        reasons.append("oos_expectancy_lcb95_not_positive_after_cost_stress")
    if pf < policy.min_profit_factor:
        reasons.append("profit_factor_below_policy")
    drawdown = observation.max_drawdown_fraction
    if (not isinstance(drawdown, (int, float)) or isinstance(drawdown, bool)
            or not isfinite(drawdown) or drawdown < 0
            or drawdown > policy.max_drawdown_fraction):
        reasons.append("max_drawdown_exceeds_policy")
    streak = observation.max_consecutive_losses
    if (not isinstance(streak, int) or isinstance(streak, bool)
            or streak < 0 or streak > policy.max_consecutive_losses):
        reasons.append("consecutive_loss_limit_exceeded")
    if observation.health != "healthy":
        reasons.append("strategy_health_not_healthy")
    # The Rust NetEdgeLearner (HAC/Student-t) is an additional required gate.
    # This stricter OOS gate never overrides a non-validated Rust assessment.
    if not isinstance(edge_assessment, dict) or edge_assessment.get("action") != "AllowValidated":
        reasons.append("rust_edge_optimizer_not_validated")
    if regime not in policy.allowed_regimes:
        reasons.append("strategy_not_allowed_in_current_regime")
    if paused:
        reasons.append("rolling_lcb95_non_positive_auto_pause")

    return {
        "strategy": key,
        "eligible": not reasons,
        "status": "paused" if paused else ("eligible" if not reasons else "rejected"),
        "trades": n,
        "gross_edge_mean": mean(gross) if n else None,
        "realized_net_expectancy": mean(actual_net) if n else None,
        "stressed_net_expectancy": expectancy,
        "expectancy_lcb95_net_stressed": lcb,
        "realized_vs_gross_edge": (mean(actual_net) - mean(gross)) if n else None,
        "fee_drag_pct_gross_pnl": fee_drag_pct,
        "rolling_50_trades": len(rolling_50),
        "rolling_50_expectancy": mean(rolling_50) if rolling_50 else None,
        "rolling_50_lcb95": rolling_50_lcb,
        "rolling_100_trades": len(rolling_100),
        "rolling_100_expectancy": mean(rolling_100) if rolling_100 else None,
        "rolling_100_lcb95": rolling_100_lcb,
        "profit_factor_net_stressed": "infinite" if pf == float("inf") else pf,
        "max_drawdown_fraction": observation.max_drawdown_fraction,
        "max_consecutive_losses": observation.max_consecutive_losses,
        "cost_stress_multiplier": COST_STRESS_MULTIPLIER,
        "regime": regime,
        "edge_optimizer_action": edge_assessment.get("action") if isinstance(edge_assessment, dict) else None,
        "reasons": reasons,
        "net_returns_stressed": net,
    }


def evaluate_wallet(
    *,
    closed_trades: int,
    gross_returns: Iterable[float],
    all_in_cost_fractions: Iterable[float],
    profit_factor: float,
    cohort: str,
    consistency_30d: float | None,
    consistency_90d: float | None,
) -> dict:
    """Wallet-copy gate: same stressed expectancy plus a profitable 30/90d cohort."""
    gross = list(gross_returns)
    costs = list(all_in_cost_fractions)
    reasons: list[str] = []
    if closed_trades < 50 or len(gross) != closed_trades or len(costs) != closed_trades:
        reasons.append("minimum_50_closed_trades_required")
    if not _valid_series(gross) or not _valid_series(costs) or any(c < 0 for c in costs):
        reasons.append("invalid_wallet_return_or_cost_evidence")
        net = []
    else:
        net = [g - COST_STRESS_MULTIPLIER * c for g, c in zip(gross, costs)]
    lcb = _lcb95(net)
    if lcb is None or lcb <= 0:
        reasons.append("wallet_expectancy_lcb95_not_positive_after_cost_stress")
    valid_pf = (isinstance(profit_factor, (int, float)) and not isinstance(profit_factor, bool)
                and (isfinite(profit_factor) or profit_factor == float("inf")))
    if not valid_pf or profit_factor < 1.40:
        reasons.append("wallet_profit_factor_below_1_40")
    if cohort != "ConsistentlyProfitable":
        reasons.append("wallet_cohort_not_consistently_profitable")
    for label, value in (("30d", consistency_30d), ("90d", consistency_90d)):
        if (not isinstance(value, (int, float)) or isinstance(value, bool)
                or not isfinite(value) or not 0.60 <= value <= 1.0):
            reasons.append(f"wallet_{label}_consistency_below_60pct_or_missing")
    return {
        "eligible": not reasons,
        "closed_trades": closed_trades,
        "expectancy_lcb95_net_stressed": lcb,
        "profit_factor": "infinite" if profit_factor == float("inf") else profit_factor,
        "cohort": cohort,
        "consistency_30d": consistency_30d,
        "consistency_90d": consistency_90d,
        "reasons": reasons,
    }


def _correlation(left: list[float], right: list[float]) -> float:
    if len(left) != len(right) or len(left) < 2:
        return 1.0  # Unknown correlation is treated conservatively.
    lm, rm = mean(left), mean(right)
    ldev, rdev = stdev(left), stdev(right)
    if ldev == 0 or rdev == 0:
        return 1.0
    covariance = sum((a - lm) * (b - rm) for a, b in zip(left, right)) / (len(left) - 1)
    return max(-1.0, min(1.0, covariance / (ldev * rdev)))


def _capped_weights(scores: dict[str, float]) -> dict[str, float]:
    """Normalize positive scores while preserving each policy's hard weight cap."""
    result = {key: 0.0 for key in scores}
    remaining = 1.0
    active = {key for key, value in scores.items() if value > 0}
    while active and remaining > 1e-12:
        total = sum(scores[key] for key in active)
        if total <= 0:
            break
        capped = set()
        for key in active:
            proposed = remaining * scores[key] / total
            cap = STRATEGY_POLICIES[key].max_weight
            if result[key] + proposed >= cap:
                capped.add(key)
        if not capped:
            for key in active:
                result[key] += remaining * scores[key] / total
            remaining = 0.0
            break
        for key in capped:
            room = STRATEGY_POLICIES[key].max_weight - result[key]
            result[key] += room
            remaining -= room
        active -= capped
    return result


def allocate_capital(
    observations: dict[str, StrategyObservation],
    regime: str,
    *,
    fractional_kelly: float = 0.25,
    edge_assessments: dict[str, dict] | None = None,
) -> dict:
    """Allocate only to gated strategies; reserve unallocated capital as cash."""
    if not isfinite(fractional_kelly) or not 0.25 <= fractional_kelly <= 0.50:
        raise ValueError("fractional_kelly_must_be_between_0_25_and_0_50")

    edge_assessments = edge_assessments or {}
    reports = {
        key: evaluate_strategy(
            key, observation, regime, edge_assessment=edge_assessments.get(key)
        )
        for key, observation in observations.items()
    }
    eligible = [key for key, report in reports.items() if report["eligible"]]
    raw: dict[str, float] = {}
    stressed_returns = {key: reports[key]["net_returns_stressed"] for key in eligible}
    correlation_matrix = {
        key: {
            other: (1.0 if key == other else _correlation(stressed_returns[key], stressed_returns[other]))
            for other in eligible
        }
        for key in eligible
    }
    for key in eligible:
        values = stressed_returns[key]
        variance = stdev(values) ** 2 if len(values) > 1 else 0.0
        mu = mean(values) if values else 0.0
        raw[key] = max(0.0, min(STRATEGY_POLICIES[key].max_weight,
                                fractional_kelly * mu / max(variance, 1e-8)))
    adjusted: dict[str, float] = {}
    for key in eligible:
        penalty = 1.0
        for other in eligible:
            if other == key:
                continue
            penalty += abs(correlation_matrix[key][other]) * raw[other]
        adjusted[key] = raw[key] / penalty
    weights = _capped_weights(adjusted)
    # Explicit zero weights make degraded, paused and regime-blocked strategies
    # observable to downstream dashboards and prevent stale allocations.
    for key in observations:
        weights.setdefault(key, 0.0)
    allocated = sum(weights.values())
    weights["cash"] = max(0.0, 1.0 - allocated)
    return {
        "regime": regime,
        "fractional_kelly": fractional_kelly,
        "weights": weights,
        "eligible_strategies": eligible,
        "correlation_matrix": correlation_matrix,
        "reports": reports,
        "capital_allocated_fraction": allocated,
        "cash_reserve_fraction": weights["cash"],
    }


def portfolio_risk_guard(
    *,
    daily_loss_fraction: float,
    health_score: float,
    trade_risk_fraction: float,
    daily_loss_limit_fraction: float = DEFAULT_DAILY_LOSS_LIMIT,
    max_trade_risk_fraction: float = DEFAULT_MAX_TRADE_RISK,
    minimum_health_score: float = 70.0,
) -> dict:
    """Global circuit breaker; any invalid measurement freezes new risk."""
    values = (daily_loss_fraction, health_score, trade_risk_fraction,
              daily_loss_limit_fraction, max_trade_risk_fraction, minimum_health_score)
    valid = _valid_series(values)
    reasons: list[str] = []
    if not valid:
        reasons.append("invalid_risk_measurement")
    else:
        if daily_loss_fraction >= daily_loss_limit_fraction:
            reasons.append("daily_loss_limit_reached_freeze_all")
        if health_score < minimum_health_score:
            reasons.append("health_score_below_circuit_breaker")
        if trade_risk_fraction <= 0 or trade_risk_fraction > max_trade_risk_fraction:
            reasons.append("per_trade_risk_outside_0_to_1pct_limit")
    return {
        "allow_new_risk": not reasons,
        "freeze_all": bool(reasons),
        "daily_loss_limit_fraction": daily_loss_limit_fraction,
        "max_trade_risk_fraction": max_trade_risk_fraction,
        "reasons": reasons,
    }
