"""Walk-forward research for the five Brain Upgrade strategy families.

Paper research only. This module does not create orders or authorize live
trading. It reuses the momentum candidate builder and the walk-forward
helpers already on main. Families without a causal signal generator on main
fail closed instead of being relabeled as momentum.

No real historical out-of-sample result is produced here. A gate that passes
on caller-supplied series is still not a historical profitability claim.
The authoritative capital weights live in ``engine/src/portfolio_allocator.rs``.
Suggested fractions in this report are ceilings, and they stay at zero until
every research gate passes.

Thresholds match that allocator where the Brain Upgrade spec is stricter than
the Python portfolio gate proposed alongside it: 300 closed OOS trades,
stressed costs at 1.5x, HAC-style LCB must be positive (this module uses the
existing ``_evaluate`` normal approximation because main has no Python HAC
helper), profit factor 1.40 for launch and wallet alpha and 1.35 otherwise,
max drawdown 15% of starting equity, fee drag at most 40% of gross PnL, and
an 8% cash floor. Training selection still has to pass ``_eligible`` (profit
factor 1.2, drawdown 10%, positive LCB) and the stricter family profit-factor
floor. Test trades are counted only after that training decision.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from math import isfinite
from statistics import mean, stdev
from typing import Optional

from collector.market_replay import (
    build_candidates,
    filter_candidates_by_onchain_evidence,
)
from collector.strategy_research import _eligible, _evaluate, _in_window

D = Decimal

MIN_OOS_TRADES = 300
COST_STRESS_MULTIPLIER = D("1.5")
MIN_PROFIT_FACTOR = D("1.35")
LAUNCH_MIN_PROFIT_FACTOR = D("1.40")
MAX_DRAWDOWN_PCT = D("15")
MAX_FEE_DRAG = D("0.40")
MIN_CASH_RESERVE = D("0.08")
MIN_TRAIN_TRADES_DEFAULT = 100

NO_HISTORICAL_OOS_CLAIM = (
    "No real historical out-of-sample results exist. This module only "
    "evaluates caller-supplied series and does not authorize live trading."
)

_FOLD_FRACTIONS = ((0.50, 0.65), (0.65, 0.80), (0.80, 1.00))


@dataclass(frozen=True)
class MultiStrategySpec:
    name: str
    family_key: str
    strategy_type: str
    max_weight: float
    min_profit_factor: str
    lookback: int = 3
    holding: int = 3
    momentum_bps: int = 300
    min_liquidity_usd: int = 10_000
    venue_filter: Optional[str] = None
    regime_filter: Optional[str] = None
    min_wallet_trades: int = 50
    min_wallet_pf: float = 1.4
    atr_mult: float = 1.5
    volume_ratio: float = 1.8

    def json(self) -> dict:
        return asdict(self)


def multi_strategy_grid() -> tuple[MultiStrategySpec, ...]:
    """Fixed family grid. Names are research labels; family_key matches the Rust allocator."""
    return (
        MultiStrategySpec(
            name="momentum_l3_h3_m300",
            family_key="selective_launch",
            strategy_type="momentum",
            max_weight=0.12,
            min_profit_factor="1.40",
            lookback=3,
            holding=3,
            momentum_bps=300,
            venue_filter="pumpfun",
        ),
        MultiStrategySpec(
            name="wallet_alpha_top_decile",
            family_key="smart_money_wallet_alpha",
            strategy_type="wallet_alpha",
            max_weight=0.22,
            min_profit_factor="1.40",
            min_wallet_trades=50,
            min_wallet_pf=1.4,
        ),
        MultiStrategySpec(
            name="range_atr_1.5",
            family_key="liquidity_range",
            strategy_type="liquidity_range",
            max_weight=0.28,
            min_profit_factor="1.35",
            atr_mult=1.5,
            regime_filter="Range",
            venue_filter="orca",
        ),
        MultiStrategySpec(
            name="breakout_15m_vol1.8",
            family_key="momentum_breakout_htf",
            strategy_type="breakout",
            max_weight=0.20,
            min_profit_factor="1.35",
            volume_ratio=1.8,
            regime_filter="Expansion",
        ),
        MultiStrategySpec(
            name="mean_reversion_range",
            family_key="mean_reversion_range",
            strategy_type="mean_reversion",
            max_weight=0.10,
            min_profit_factor="1.35",
            regime_filter="Range",
        ),
    )


def apply_oos_gate(
    metrics: dict,
    *,
    fee_drag_fraction,
    min_oos_trades: int = MIN_OOS_TRADES,
    min_profit_factor: D = MIN_PROFIT_FACTOR,
    max_drawdown_pct: D = MAX_DRAWDOWN_PCT,
) -> dict:
    """Fail-closed numeric gate. ``metrics`` is caller-supplied, not a historical claim."""
    reasons: list[str] = []
    trades = metrics.get("trades")
    if isinstance(trades, bool) or not isinstance(trades, int) or trades < min_oos_trades:
        reasons.append("insufficient_oos_trades")
    lcb = metrics.get("expectancy_lcb_95_approx")
    if (
        isinstance(lcb, bool)
        or not isinstance(lcb, (int, float))
        or not isfinite(float(lcb))
        or float(lcb) <= 0.0
    ):
        reasons.append("expectancy_lcb_not_positive")
    profit_factor = _profit_factor_value(metrics.get("profit_factor"))
    if profit_factor is None or profit_factor < min_profit_factor:
        reasons.append("profit_factor_below_policy")
    drawdown = _decimal(metrics.get("max_drawdown_pct_starting_equity"))
    if drawdown is None or drawdown < 0 or drawdown > max_drawdown_pct:
        reasons.append("max_drawdown_above_15_pct")
    unresolved = metrics.get("unresolved_exit_data_candidates", None)
    if isinstance(unresolved, bool) or not isinstance(unresolved, int) or unresolved > 0:
        reasons.append("unresolved_exit_data")
    drag = _decimal(fee_drag_fraction)
    if drag is None or drag < 0 or drag > MAX_FEE_DRAG:
        reasons.append("fee_drag_above_40_pct_of_gross")
    return {
        "passed": not reasons,
        "reasons": reasons,
        "min_oos_trades": min_oos_trades,
        "min_profit_factor": str(min_profit_factor),
        "max_drawdown_pct": str(max_drawdown_pct),
        "max_fee_drag": str(MAX_FEE_DRAG),
        "historical_oos_results_available": False,
    }


def preview_allocation_ceilings(passed: list[tuple[str, float]]) -> dict[str, float]:
    """Ceiling preview only. Does not inflate a pass into a Kelly weight.

    The Rust allocator remains the sizing authority. Ceilings are scaled down
    so their sum stays within the 92% risk budget and cash stays at least 8%.
    """
    weights = {key: 0.0 for key, _cap in passed}
    budget = float(1 - MIN_CASH_RESERVE)
    if passed:
        share = budget / len(passed)
        for key, cap in passed:
            if cap > 0 and share > 0:
                weights[key] = min(float(cap), share, budget)
        total = sum(weights.values())
        if total > budget > 0:
            scale = budget / total
            weights = {key: value * scale for key, value in weights.items()}
    allocated = sum(weights.values())
    weights["cash"] = max(0.0, 1.0 - allocated)
    return weights


def run_multi_strategy_walk_forward(
    series: dict,
    events: list[dict],
    *,
    starting_balance_usd: D = D("10000"),
    position_fraction: D = D("0.01"),
    fee_bps: D = D("25"),
    base_slippage_bps: D = D("20"),
    impact_multiplier: D = D("0.25"),
    max_slippage_bps: D = D("500"),
    max_open_positions: int = 5,
    max_gap_seconds: int = 180,
    min_train_trades: int = MIN_TRAIN_TRADES_DEFAULT,
    min_oos_trades: int = MIN_OOS_TRADES,
) -> dict:
    """Evaluate the fixed grid on caller-supplied snapshots.

    Training windows never include a candidate that exits after the training
    boundary. Out-of-sample trades are taken from the following test window
    only when that same spec was selectable on training.
    """
    timestamps = _timestamps(series)
    specs = multi_strategy_grid()
    if len(timestamps) < 30:
        return _empty_report(
            specs,
            status="insufficient_market_history",
            snapshot_timestamps=len(timestamps),
            extra_reasons=["fewer_than_30_timestamped_market_observations"],
        )

    dataset_start = timestamps[0]
    dataset_end = timestamps[-1]
    bounds = _fold_bounds(timestamps)
    strategy_results = []
    for spec in specs:
        strategy_results.append(_evaluate_spec(
            spec,
            series,
            events,
            dataset_start=dataset_start,
            bounds=bounds,
            starting_balance_usd=starting_balance_usd,
            position_fraction=position_fraction,
            fee_bps=fee_bps,
            base_slippage_bps=base_slippage_bps,
            impact_multiplier=impact_multiplier,
            max_slippage_bps=max_slippage_bps,
            max_open_positions=max_open_positions,
            max_gap_seconds=max_gap_seconds,
            min_train_trades=min_train_trades,
            min_oos_trades=min_oos_trades,
        ))

    passed = [
        (result["spec"]["family_key"], result["allocation_ceiling_fraction"])
        for result in strategy_results
        if result["oos_gate_passed"]
    ]
    preview = preview_allocation_ceilings(passed)
    suggested = []
    for result in strategy_results:
        family = result["spec"]["family_key"]
        fraction = float(preview.get(family, 0.0)) if result["oos_gate_passed"] else 0.0
        result["suggested_allocation_fraction"] = fraction
        suggested.append(fraction)
    allocated = sum(suggested)
    cash = 1.0 - allocated
    any_passed = any(result["oos_gate_passed"] for result in strategy_results)
    return {
        "status": "passed_supplied_series_gates" if any_passed else "research_gate_failed",
        "mode": "paper_research_only",
        "historical_oos_results_available": False,
        "warning": NO_HISTORICAL_OOS_CLAIM,
        "snapshot_timestamps": len(timestamps),
        "dataset_start": dataset_start.isoformat(),
        "dataset_end": dataset_end.isoformat(),
        "strategy_results": strategy_results,
        "portfolio_summary": {
            "strategies_evaluated": len(strategy_results),
            "strategies_passed_oos_gates": sum(1 for result in strategy_results if result["oos_gate_passed"]),
            "total_suggested_allocation_fraction": allocated,
            "cash_reserve_fraction": cash,
            "oos_gate_passed": any_passed,
            "suggested_weights_sum_with_cash": allocated + cash,
        },
        "gates_applied": _gate_description(min_oos_trades, min_train_trades),
    }


def _evaluate_spec(
    spec: MultiStrategySpec,
    series: dict,
    events: list[dict],
    *,
    dataset_start: datetime,
    bounds: list[tuple[datetime, datetime]],
    starting_balance_usd: D,
    position_fraction: D,
    fee_bps: D,
    base_slippage_bps: D,
    impact_multiplier: D,
    max_slippage_bps: D,
    max_open_positions: int,
    max_gap_seconds: int,
    min_train_trades: int,
    min_oos_trades: int,
) -> dict:
    reasons = ["no_historical_oos_claim"]
    implemented = spec.strategy_type == "momentum"
    if not implemented:
        reasons.append("signal_generator_not_on_main")
    if spec.venue_filter:
        # Snapshots on main do not carry a venue, so a named venue cannot be
        # confirmed. "All venues" (no filter) is not treated as verified either
        # for allocation; those families still fail closed on the missing signal.
        reasons.append("venue_not_verified")
    if spec.regime_filter:
        reasons.append("regime_evidence_not_available_fail_closed")

    folds = []
    oos_traces: list[dict] = []
    oos_drawdowns: list[D] = []
    onchain_gate = None
    if implemented:
        candidates = build_candidates(
            series,
            lookback=spec.lookback,
            holding_snapshots=spec.holding,
            momentum_threshold_bps=D(spec.momentum_bps),
            min_liquidity_usd=D(spec.min_liquidity_usd),
            max_gap_seconds=max_gap_seconds,
        )
        _accepted, onchain_gate = filter_candidates_by_onchain_evidence(candidates, events)
        for train_end, test_end in bounds:
            if test_end <= train_end:
                continue
            train_pool = _in_window(candidates, dataset_start, train_end, strict_start=False)
            test_pool = _in_window(candidates, train_end, test_end, strict_start=True)
            train_metrics = _score(
                train_pool,
                events,
                start=dataset_start,
                end=train_end,
                strict_start=False,
                starting_balance_usd=starting_balance_usd,
                position_fraction=position_fraction,
                fee_bps=fee_bps,
                base_slippage_bps=base_slippage_bps,
                impact_multiplier=impact_multiplier,
                max_slippage_bps=max_slippage_bps,
                max_open_positions=max_open_positions,
            )
            selectable = _train_selectable(train_metrics, min_train_trades, D(spec.min_profit_factor))
            train_trace = train_metrics.pop("trace", [])
            # The test window is scored for the leakage audit after the training
            # decision is fixed. Its trades enter the OOS gate only when the
            # spec was selectable on data that ended at train_end.
            test_metrics = _score(
                test_pool,
                events,
                start=train_end,
                end=test_end,
                strict_start=True,
                starting_balance_usd=starting_balance_usd,
                position_fraction=position_fraction,
                fee_bps=fee_bps,
                base_slippage_bps=base_slippage_bps,
                impact_multiplier=impact_multiplier,
                max_slippage_bps=max_slippage_bps,
                max_open_positions=max_open_positions,
            )
            test_trace = test_metrics.pop("trace", [])
            fold = {
                "training_end": train_end.isoformat(),
                "test_end": test_end.isoformat(),
                "training_selectable": selectable,
                "training_trades": train_metrics.get("trades", 0),
                "training_net_pnl_usd": train_metrics.get("net_pnl_usd", "0"),
                "training_exit_at": [row["exit_at"] for row in train_trace],
                "training_candidate_exit_at": [candidate.exit_at.isoformat() for candidate in train_pool],
                "test_candidate_entry_at": [candidate.entry_at.isoformat() for candidate in test_pool],
                "audit_test_trades": test_metrics.get("trades", 0),
                "audit_test_net_pnl_usd": test_metrics.get("net_pnl_usd", "0"),
                "test_trades": 0,
                "test_net_pnl_usd": "0",
                "test_entry_at": [],
            }
            if selectable:
                drawdown = _decimal(test_metrics.get("max_drawdown_pct_starting_equity"))
                if drawdown is None:
                    oos_drawdowns.append(D("Infinity"))
                else:
                    oos_drawdowns.append(drawdown)
                fold["test_trades"] = test_metrics.get("trades", 0)
                fold["test_net_pnl_usd"] = test_metrics.get("net_pnl_usd", "0")
                fold["test_entry_at"] = [row["entry_at"] for row in test_trace]
                oos_traces.extend(test_trace)
            folds.append(fold)

    drawdown_pct = max(oos_drawdowns) if oos_drawdowns else None
    aggregate = _aggregate_oos(oos_traces, starting_balance_usd, drawdown_pct)
    numeric = apply_oos_gate(
        aggregate["metrics"],
        fee_drag_fraction=aggregate["fee_drag_fraction"],
        min_oos_trades=min_oos_trades,
        min_profit_factor=D(spec.min_profit_factor),
    )
    reasons.extend(reason for reason in numeric["reasons"] if reason not in reasons)
    # Allocation stays closed until venue and regime evidence exist. The numeric
    # gate is still reported so an insufficient sample cannot look like a pass.
    oos_gate_passed = numeric["passed"] and not any(
        reason in reasons
        for reason in (
            "signal_generator_not_on_main",
            "venue_not_verified",
            "regime_evidence_not_available_fail_closed",
        )
    )
    return {
        "spec": spec.json(),
        "implemented": implemented,
        "reasons": reasons,
        "folds": folds,
        "onchain_evidence_gate": onchain_gate,
        "oos_trades": aggregate["metrics"]["trades"],
        "oos_gate": numeric,
        "oos_gate_passed": oos_gate_passed,
        "allocation_ceiling_fraction": spec.max_weight if oos_gate_passed else 0.0,
        "suggested_allocation_fraction": 0.0,
        "historical_oos_results_available": False,
    }


def _score(candidates, events, *, start, end, strict_start, starting_balance_usd,
           position_fraction, fee_bps, base_slippage_bps, impact_multiplier,
           max_slippage_bps, max_open_positions) -> dict:
    return _evaluate(
        candidates,
        events,
        start=start,
        end=end,
        strict_start=strict_start,
        starting_balance_usd=starting_balance_usd,
        position_fraction=position_fraction,
        fee_bps=fee_bps * COST_STRESS_MULTIPLIER,
        base_slippage_bps=base_slippage_bps * COST_STRESS_MULTIPLIER,
        impact_multiplier=impact_multiplier * COST_STRESS_MULTIPLIER,
        max_slippage_bps=max_slippage_bps,
        max_open_positions=max_open_positions,
    )


def _train_selectable(metrics: dict, min_train_trades: int, min_profit_factor: D) -> bool:
    if not _eligible(metrics, min_train_trades):
        return False
    profit_factor = _profit_factor_value(metrics.get("profit_factor"))
    return profit_factor is not None and profit_factor >= min_profit_factor


def _aggregate_oos(traces: list[dict], starting_balance_usd: D, drawdown_pct: Optional[D]) -> dict:
    returns = []
    fees = D(0)
    net = D(0)
    gross_profit = D(0)
    gross_loss = D(0)
    unresolved = 0
    for row in traces:
        notional = _decimal(row.get("notional_usd"))
        pnl = _decimal(row.get("net_pnl_usd"))
        entry_fee = _decimal(row.get("entry_fee_usd")) or D(0)
        exit_fee = _decimal(row.get("exit_fee_usd")) or D(0)
        if pnl is None:
            unresolved += 1
            continue
        net += pnl
        fees += entry_fee + exit_fee
        if pnl > 0:
            gross_profit += pnl
        elif pnl < 0:
            gross_loss += -pnl
        if notional is not None and notional > 0:
            returns.append(float(pnl / notional))
    trades = len(returns)
    if trades > 1:
        lcb = mean(returns) - 1.96 * stdev(returns) / (trades ** 0.5)
    else:
        lcb = None
    if not lcb or not isfinite(lcb):
        lcb = None
    if gross_loss > 0:
        profit_factor = gross_profit / gross_loss
    elif gross_profit > 0:
        profit_factor = D("Infinity")
    else:
        profit_factor = None
    gross = net + fees
    if gross > 0:
        drag = fees / gross
    else:
        drag = None
    return {
        "fee_drag_fraction": drag,
        "metrics": {
            "trades": trades,
            "expectancy_lcb_95_approx": lcb,
            "profit_factor": str(profit_factor) if profit_factor is not None else None,
            "max_drawdown_pct_starting_equity": None if drawdown_pct is None else str(drawdown_pct),
            "unresolved_exit_data_candidates": unresolved,
            "net_pnl_usd": str(net),
            "starting_balance_usd": str(starting_balance_usd),
        },
    }


def _timestamps(series: dict) -> list[datetime]:
    return sorted({
        snapshot.observed_at
        for snapshots in series.values()
        for snapshot in snapshots
    })


def _fold_bounds(timestamps: list[datetime]) -> list[tuple[datetime, datetime]]:
    last = len(timestamps) - 1
    bounds = []
    for train_fraction, test_fraction in _FOLD_FRACTIONS:
        train_end = timestamps[min(last, int(last * train_fraction))]
        test_end = timestamps[min(last, int(last * test_fraction))]
        bounds.append((train_end, test_end))
    return bounds


def _profit_factor_value(value) -> Optional[D]:
    if value is None or isinstance(value, bool):
        return None
    if str(value).strip() in {"Infinity", "+Infinity", "inf", "Inf"}:
        return D("Infinity")
    return _decimal(value)


def _decimal(value) -> Optional[D]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = D(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not number.is_finite():
        return None
    return number


def _gate_description(min_oos_trades: int, min_train_trades: int) -> dict:
    return {
        "min_oos_trades": min_oos_trades,
        "min_train_trades": min_train_trades,
        "cost_stress_multiplier": str(COST_STRESS_MULTIPLIER),
        "profit_factor_min_default": str(MIN_PROFIT_FACTOR),
        "profit_factor_min_launch_and_wallet": str(LAUNCH_MIN_PROFIT_FACTOR),
        "max_drawdown_pct": str(MAX_DRAWDOWN_PCT),
        "max_fee_drag_of_gross": str(MAX_FEE_DRAG),
        "min_cash_reserve": str(MIN_CASH_RESERVE),
        "training_gate": "existing _eligible plus the family profit-factor floor",
        "historical_oos_results_available": False,
    }


def _empty_report(specs, *, status: str, snapshot_timestamps: int, extra_reasons: list[str]) -> dict:
    results = []
    for spec in specs:
        reasons = ["no_historical_oos_claim", "insufficient_oos_trades", *extra_reasons]
        if spec.strategy_type != "momentum":
            reasons.append("signal_generator_not_on_main")
        results.append({
            "spec": spec.json(),
            "implemented": spec.strategy_type == "momentum",
            "reasons": reasons,
            "folds": [],
            "onchain_evidence_gate": None,
            "oos_trades": 0,
            "oos_gate": {"passed": False, "reasons": ["insufficient_oos_trades"]},
            "oos_gate_passed": False,
            "allocation_ceiling_fraction": 0.0,
            "suggested_allocation_fraction": 0.0,
            "historical_oos_results_available": False,
        })
    return {
        "status": status,
        "mode": "paper_research_only",
        "historical_oos_results_available": False,
        "warning": NO_HISTORICAL_OOS_CLAIM,
        "snapshot_timestamps": snapshot_timestamps,
        "strategy_results": results,
        "portfolio_summary": {
            "strategies_evaluated": len(results),
            "strategies_passed_oos_gates": 0,
            "total_suggested_allocation_fraction": 0.0,
            "cash_reserve_fraction": 1.0,
            "oos_gate_passed": False,
            "suggested_weights_sum_with_cash": 1.0,
        },
        "gates_applied": _gate_description(MIN_OOS_TRADES, MIN_TRAIN_TRADES_DEFAULT),
    }


if __name__ == "__main__":
    print(NO_HISTORICAL_OOS_CLAIM)
    print("Registered families:", [spec.family_key for spec in multi_strategy_grid()])
