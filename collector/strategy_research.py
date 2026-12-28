"""Chronological walk-forward strategy tournament for observed market snapshots.

Parameter selection is performed only on each fold's training history. The
subsequent test window is untouched until a single strategy has been selected.
No synthetic prices, future on-chain events, or live orders are used.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from decimal import Decimal as D
from statistics import mean
from typing import Iterable

COST_STRESS_MULTIPLIER = D("1.5")

from collector.portfolio_allocation import _lcb95
from collector.market_replay import (
    Candidate,
    build_candidates,
    filter_candidates_by_onchain_evidence,
    simulate_tier,
)
from collector.tristate_verdict import profitability_verdict

@dataclass(frozen=True)
class StrategySpec:
    name: str
    lookback: int
    holding: int
    momentum_bps: int
    min_liquidity_usd: int = 10_000

    def json(self) -> dict:
        return asdict(self)


def strategy_grid() -> tuple[StrategySpec, ...]:
    specs = []
    for lookback in (2, 3, 5):
        for holding in (2, 3, 5):
            for momentum in (100, 200, 300, 500):
                specs.append(StrategySpec(
                    name=f"momentum_l{lookback}_h{holding}_m{momentum}",
                    lookback=lookback,
                    holding=holding,
                    momentum_bps=momentum,
                ))
    return tuple(specs)


def _in_window(candidates: Iterable[Candidate], start: datetime,
               end: datetime, *, strict_start: bool = False) -> list[Candidate]:
    return [
        candidate for candidate in candidates
        if (candidate.entry_at > start if strict_start else candidate.entry_at >= start)
        and candidate.exit_at <= end
    ]


def _evaluate(candidates: list[Candidate], events: list[dict], *,
              start: datetime, end: datetime, strict_start: bool,
              starting_balance_usd: D, position_fraction: D,
              fee_bps: D, base_slippage_bps: D,
              impact_multiplier: D, max_slippage_bps: D,
              max_open_positions: int) -> dict:
    window = _in_window(candidates, start, end, strict_start=strict_start)
    accepted, gate = filter_candidates_by_onchain_evidence(window, events)
    if accepted:
        report = simulate_tier(
            accepted, len(accepted),
            starting_balance_usd=starting_balance_usd,
            position_fraction=position_fraction,
            fee_bps=fee_bps * COST_STRESS_MULTIPLIER,
            base_slippage_bps=base_slippage_bps * COST_STRESS_MULTIPLIER,
            impact_multiplier=impact_multiplier * COST_STRESS_MULTIPLIER,
            max_slippage_bps=max_slippage_bps,
            max_open_positions=max_open_positions,
        )
        trace = report["trace"]
    else:
        report = {
            "completed_round_trips": 0, "net_pnl_usd": "0",
            "gross_profit_usd": "0", "gross_loss_usd": "0",
            "profit_factor": None, "max_drawdown_usd": "0",
            "trace": [],
        }
        trace = []
    returns = [
        float(D(row["net_pnl_usd"]) / D(row["notional_usd"]))
        for row in trace if D(row["notional_usd"]) > 0
    ]
    n = len(returns)
    expectancy = mean(returns) if n else 0.0
    lower_bound = _lcb95(returns)
    wins = sum(1 for row in trace if D(row["net_pnl_usd"]) > 0)
    losses = sum(1 for row in trace if D(row["net_pnl_usd"]) < 0)
    gross_profit = D(report["gross_profit_usd"])
    gross_loss = D(report["gross_loss_usd"])
    profit_factor = gross_profit / gross_loss if gross_loss > 0 else None
    pnl = D(report["net_pnl_usd"])
    drawdown_pct = D(report["max_drawdown_usd"]) / starting_balance_usd * D(100)
    return {
        "candidate_count": len(window),
        "unresolved_exit_data_candidates": report.get("skipped_unresolved_exit_data", 0),
        "onchain_accepted": len(accepted),
        "onchain_gate": gate,
        "trades": n,
        "wins": wins,
        "losses": losses,
        "win_rate_pct": float(D(wins) / D(n) * D(100)) if n else None,
        "net_pnl_usd": str(pnl),
        "expectancy_per_notional": expectancy,
        "expectancy_lcb_95_hac": lower_bound,
        "profit_factor": str(profit_factor) if profit_factor is not None else None,
        "max_drawdown_usd": report["max_drawdown_usd"],
        "max_drawdown_pct_starting_equity": str(drawdown_pct),
        "max_open_positions_observed": report.get("max_open_positions_observed", 0),
        "trace": trace,
    }


def _eligible(metrics: dict, min_train_trades: int) -> bool:
    if metrics.get("unresolved_exit_data_candidates", 0) > 0:
        return False
    if metrics["trades"] < min_train_trades:
        return False
    if D(metrics["net_pnl_usd"]) <= 0 or metrics["profit_factor"] is None:
        return False
    if D(metrics["profit_factor"]) < D("1.35"):
        return False
    if metrics["expectancy_lcb_95_hac"] is None or metrics["expectancy_lcb_95_hac"] <= 0:
        return False
    if D(metrics["max_drawdown_pct_starting_equity"]) > D("15"):
        return False
    return True


def run_walk_forward(series: dict, events: list[dict], *,
                     starting_balance_usd: D = D("10000"),
                     position_fraction: D = D("0.01"),
                     fee_bps: D = D("25"),
                     base_slippage_bps: D = D("20"),
                     impact_multiplier: D = D("0.25"),
                     max_slippage_bps: D = D("500"),
                     max_open_positions: int = 5,
                     max_gap_seconds: int = 180,
                     min_train_trades: int = 100,
                     min_volume_ratio: D = D("0"),
                     volume_lookback: int = 5) -> dict:
    timestamps = sorted({
        snapshot.observed_at
        for snapshots in series.values()
        for snapshot in snapshots
    })
    if len(timestamps) < 30:
        return {
            "status": "insufficient_market_history",
            "reason": "fewer_than_30_timestamped_market_observations",
            "snapshot_timestamps": len(timestamps),
            "folds": [],
            "no_trade_baseline": {"trades": 0, "net_pnl_usd": "0"},
        }

    folds = []
    specs = strategy_grid()
    dataset_start = timestamps[0]
    dataset_end = timestamps[-1]
    fractions = ((0.50, 0.65), (0.65, 0.80), (0.80, 1.00))
    all_oos_trace = []
    selection_audit = []
    for fold_index, (train_fraction, test_fraction) in enumerate(fractions, start=1):
        train_end = timestamps[min(len(timestamps) - 1, int((len(timestamps) - 1) * train_fraction))]
        test_end = timestamps[min(len(timestamps) - 1, int((len(timestamps) - 1) * test_fraction))]
        if test_end <= train_end:
            continue
        training_results = []
        candidate_cache = {}
        for spec in specs:
            candidates = build_candidates(
                series, lookback=spec.lookback,
                holding_snapshots=spec.holding,
                momentum_threshold_bps=D(spec.momentum_bps),
                min_liquidity_usd=D(spec.min_liquidity_usd),
                max_gap_seconds=max_gap_seconds,
                min_volume_ratio=min_volume_ratio,
                volume_lookback=volume_lookback,
            )
            candidate_cache[spec.name] = candidates
            metrics = _evaluate(
                candidates, events, start=dataset_start, end=train_end,
                strict_start=False, starting_balance_usd=starting_balance_usd,
                position_fraction=position_fraction, fee_bps=fee_bps,
                base_slippage_bps=base_slippage_bps,
                impact_multiplier=impact_multiplier,
                max_slippage_bps=max_slippage_bps,
                max_open_positions=max_open_positions,
            )
            training_results.append((spec, metrics))

        eligible = [(spec, metrics) for spec, metrics in training_results
                    if _eligible(metrics, min_train_trades)]
        selected = max(
            eligible,
            key=lambda item: (
                item[1]["expectancy_lcb_95_hac"],
                float(D(item[1]["profit_factor"])),
                item[1]["trades"],
            ),
            default=None,
        )
        if selected is None:
            fold = {
                "fold": fold_index,
                "training_start": dataset_start.isoformat(),
                "training_end": train_end.isoformat(),
                "test_start_exclusive": train_end.isoformat(),
                "test_end": test_end.isoformat(),
                "selected_strategy": None,
                "selection": "no_trade_no_training_edge",
                "eligible_training_strategies": len(eligible),
                "training_candidates_tested": len(training_results),
                "test": {"trades": 0, "net_pnl_usd": "0", "profit_factor": None},
            }
            folds.append(fold)
            selection_audit.append({
                "fold": fold_index,
                "eligible": [],
                "top_training": [
                    {"strategy": spec.json(), "metrics": {k: v for k, v in metrics.items() if k != "trace"}}
                    for spec, metrics in sorted(
                        training_results,
                        key=lambda item: D(item[1]["net_pnl_usd"]),
                        reverse=True,
                    )[:5]
                ],
            })
            continue

        spec, train_metrics = selected
        test_metrics = _evaluate(
            candidate_cache[spec.name], events,
            start=train_end, end=test_end, strict_start=True,
            starting_balance_usd=starting_balance_usd,
            position_fraction=position_fraction, fee_bps=fee_bps,
            base_slippage_bps=base_slippage_bps,
            impact_multiplier=impact_multiplier,
            max_slippage_bps=max_slippage_bps,
            max_open_positions=max_open_positions,
        )
        all_oos_trace.extend(test_metrics.pop("trace"))
        folds.append({
            "fold": fold_index,
            "training_start": dataset_start.isoformat(),
            "training_end": train_end.isoformat(),
            "test_start_exclusive": train_end.isoformat(),
            "test_end": test_end.isoformat(),
            "selected_strategy": spec.json(),
            "selection": "selected_on_training_only",
            "eligible_training_strategies": len(eligible),
            "training_metrics": {k: v for k, v in train_metrics.items() if k != "trace"},
            "test": {k: v for k, v in test_metrics.items() if k != "trace"},
        })
        selection_audit.append({
            "fold": fold_index,
            "eligible": [item[0].name for item in eligible],
            "selected": spec.name,
            "top_training": [
                {"strategy": item_spec.json(),
                 "metrics": {k: v for k, v in item_metrics.items() if k != "trace"}}
                for item_spec, item_metrics in sorted(
                    eligible,
                    key=lambda item: item[1]["expectancy_lcb_95_hac"],
                    reverse=True,
                )[:5]
            ],
        })

    total_trades = len(all_oos_trace)
    total_wins = sum(1 for row in all_oos_trace if D(row["net_pnl_usd"]) > 0)
    total_losses = sum(1 for row in all_oos_trace if D(row["net_pnl_usd"]) < 0)
    total_profit = sum((D(row["net_pnl_usd"]) for row in all_oos_trace if D(row["net_pnl_usd"]) > 0), D(0))
    total_loss = sum((-D(row["net_pnl_usd"]) for row in all_oos_trace if D(row["net_pnl_usd"]) < 0), D(0))
    total_pnl = total_profit - total_loss
    pf = total_profit / total_loss if total_loss > 0 else None
    oos_returns = [
        float(D(row["net_pnl_usd"]) / D(row["notional_usd"]))
        for row in all_oos_trace if D(row["notional_usd"]) > 0
    ]
    oos_mean = mean(oos_returns) if oos_returns else 0.0
    oos_lcb = _lcb95(oos_returns)
    sufficient_folds = sum(1 for fold in folds if fold.get("test", {}).get("trades", 0) >= 150)
    oos_max_drawdown_pct = max(
        (D(fold.get("test", {}).get("max_drawdown_pct_starting_equity", "0"))
         for fold in folds if fold.get("test")),
        default=D(0),
    )
    gate_pass = (
        sufficient_folds == 3 and total_trades >= 500 and total_pnl > 0
        and pf is not None and pf >= D("1.35")
        and oos_lcb is not None and oos_lcb > 0
        and oos_max_drawdown_pct <= D("15")
    )
    status = "passed" if gate_pass else (
        "insufficient_out_of_sample_evidence" if sufficient_folds < 3 or total_trades < 500
        else "profitability_gate_failed"
    )
    # Three-state gate, consistent with ``status``: insufficient OOS
    # evidence is UNKNOWN with the missing sample named, not a "fail"
    # that would hide ignorance as an adverse observation.
    gate_unknown_reasons = []
    if sufficient_folds < 3:
        gate_unknown_reasons.append(
            f"insufficient_oos_folds_{sufficient_folds}_of_3_with_at_least_150_trades")
    if total_trades < 500:
        gate_unknown_reasons.append(
            f"insufficient_oos_trades_{total_trades}_of_500")
    if total_pnl <= 0:
        gate_fail_reason = "oos_net_pnl_not_positive"
    elif pf is None or pf < D("1.35"):
        gate_fail_reason = "oos_profit_factor_below_1.35_or_undefined"
    elif oos_lcb is None or oos_lcb <= 0:
        gate_fail_reason = "oos_expectancy_lcb95_not_positive"
    else:
        gate_fail_reason = "oos_max_drawdown_above_15pct_of_starting_equity"
    gate = profitability_verdict(
        unknown_reasons=gate_unknown_reasons,
        passed=gate_pass,
        pass_reason="all_oos_profitability_criteria_observed_passing",
        fail_reason=gate_fail_reason,
    )
    return {
        "status": status,
        "mode": "chronological_walk_forward_real_observations_only",
        "snapshot_timestamps": len(timestamps),
        "dataset_start": dataset_start.isoformat(),
        "dataset_end": dataset_end.isoformat(),
        "strategy_grid_size": len(specs),
        "training_minimum_trades": min_train_trades,
        "minimum_oos_trades_total": 500,
        "minimum_oos_trades_per_fold": 150,
        "cost_stress_multiplier": str(COST_STRESS_MULTIPLIER),
        "maximum_snapshot_gap_seconds": max_gap_seconds,
        "volume_confirmation": {
            "minimum_current_to_prior_average_ratio": str(min_volume_ratio),
            "prior_candles": volume_lookback,
            "enabled": min_volume_ratio > 0,
        },
        "selection_rules": {
            "minimum_training_profit_factor": "1.35",
            "minimum_training_expectancy_lower_bound": ">0",
            "maximum_training_drawdown_pct_starting_equity": "15",
            "minimum_training_trades": min_train_trades,
            "selection_metric": "highest_newey_west_hac_95pct_lower_bound_of_net_return_on_notional",
            "fallback": "no_trade",
        },
        "out_of_sample": {
            "trades": total_trades,
            "wins": total_wins,
            "losses": total_losses,
            "win_rate_pct": float(D(total_wins) / D(total_trades) * D(100)) if total_trades else None,
            "net_pnl_usd": str(total_pnl),
            "profit_factor": str(pf) if pf is not None else None,
            "expectancy_per_notional": oos_mean,
            "expectancy_lcb_95_hac": oos_lcb,
            "eligible_test_folds": sufficient_folds,
            "fold_count": len(folds),
            "profitability_gate": gate["state"],
            "profitability_gate_reason": gate["reason"],
            "max_drawdown_pct_starting_equity": str(oos_max_drawdown_pct),
            "minimum_profit_factor": "1.35",
            "maximum_drawdown_pct_starting_equity": "15",
        },
        "no_trade_baseline": {"trades": 0, "net_pnl_usd": "0", "return_pct": "0"},
        "folds": folds,
        "selection_audit": selection_audit,
        "warning": "Newey-West HAC lower bound is a screening statistic, not calibrated proof of profitability. No real-market dataset means no strategy profitability claim.",
    }
