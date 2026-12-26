//! Paper-only multi-strategy capital allocator.
//!
//! Consumes closed-trade evidence plus an [`EdgeAssessment`] from
//! [`crate::edge_optimizer`] and a [`MarketRegime`] from [`crate::adaptive`].
//! Expectancy lower bounds are the Newey-West/HAC estimate in
//! [`crate::statistics::mean_hac_lower_bound_95`]. This module does not create,
//! sign, or broadcast orders. A non-zero weight is a research sizing fraction
//! only; nothing here is a live-trading authorization.
//!
//! No real historical out-of-sample result is embedded in this module.
//!
//! Threshold notes versus the Python research gate in PR #48 (stricter side wins):
//! - Per-strategy ceilings are the minimum of that PR and the Brain Upgrade
//!   table: 12% / 22% / 28% / 20% / 10%. Weights are not inflated up to those
//!   ceilings; fractional Kelly is capped by them.
//! - Profit-factor floors are 1.40 for launch and wallet alpha, and 1.35 for
//!   the other three families (the spec floor, above the 1.30 used for those
//!   families in PR #48).
//! - Consecutive losses block at 5, matching `edge_optimizer` (`>= 5`).
//! - Fractional Kelly is fixed at 0.25. Values above that, including the
//!   0.26..=0.50 range accepted by PR #48, are rejected.
//! - Cash is at least 8% of equity. Daily loss freezes at 2% (stricter than
//!   the spec's 2.5% illustration). Health below 70 and per-trade risk above
//!   1% freeze the book, as does a feed gap above 2s or provider agreement
//!   other than 100%.
//! - Fee drag above 40% of gross PnL and fewer than two regimes with a
//!   positive stressed LCB reject the strategy.
//! - Liquidity range is eligible in Range only. Classified HighVolatility
//!   freezes every family, including liquidity.

use crate::adaptive::MarketRegime;
use crate::edge_optimizer::{EdgeAction, EdgeAssessment};
use crate::statistics::mean_hac_lower_bound_95;

pub const MIN_OOS_TRADES: usize = 300;
pub const COST_STRESS_MULTIPLIER: f64 = 1.5;
pub const MAX_DRAWDOWN_FRACTION: f64 = 0.15;
pub const DAILY_LOSS_FREEZE_FRACTION: f64 = 0.02;
pub const MIN_HEALTH_SCORE: f64 = 70.0;
pub const MAX_TRADE_RISK_FRACTION: f64 = 0.01;
pub const KELLY_FRACTION: f64 = 0.25;
pub const MIN_CASH_RESERVE: f64 = 0.08;
pub const MAX_FEE_DRAG: f64 = 0.40;
pub const ROLLING_PAUSE_MIN_TRADES: usize = 20;
pub const ROLLING_WINDOW: usize = 50;
pub const TRAILING_LCB_TRADES: usize = 30;
pub const CONSECUTIVE_LOSS_BLOCK: u32 = 5;
pub const FEED_GAP_LIMIT_MS: u64 = 2_000;
pub const MIN_POSITIVE_REGIMES: usize = 2;
pub const VOLATILITY_TIGHTEN_RATIO: f64 = 2.5;
pub const INDICATOR_CONFLICT_TIGHTEN: f64 = 0.35;
/// Mirrors `edge_optimizer`'s closed-trade minimum. Not a substitute for
/// [`MIN_OOS_TRADES`]; the learner window cannot hold 300 samples.
pub const EDGE_LEARNER_MIN_SAMPLES: usize = 30;
pub const WALLET_MIN_CLOSED_TRADES: usize = 50;
pub const WALLET_MIN_PROFIT_FACTOR: f64 = 1.40;
pub const WALLET_MIN_CONSISTENCY: f64 = 0.60;

const VARIANCE_FLOOR: f64 = 1e-8;

#[derive(Clone, Copy, Debug)]
pub struct StrategyPolicy {
    pub key: &'static str,
    pub min_oos_trades: usize,
    pub min_profit_factor: f64,
    pub max_drawdown_fraction: f64,
    pub max_weight: f64,
    pub allows_expansion: bool,
    pub allows_range: bool,
}

const POLICIES: &[StrategyPolicy] = &[
    StrategyPolicy {
        key: "selective_launch",
        min_oos_trades: MIN_OOS_TRADES,
        min_profit_factor: 1.40,
        max_drawdown_fraction: MAX_DRAWDOWN_FRACTION,
        max_weight: 0.12,
        allows_expansion: true,
        allows_range: false,
    },
    StrategyPolicy {
        key: "smart_money_wallet_alpha",
        min_oos_trades: MIN_OOS_TRADES,
        min_profit_factor: 1.40,
        max_drawdown_fraction: MAX_DRAWDOWN_FRACTION,
        max_weight: 0.22,
        allows_expansion: true,
        allows_range: true,
    },
    StrategyPolicy {
        key: "liquidity_range",
        min_oos_trades: MIN_OOS_TRADES,
        min_profit_factor: 1.35,
        max_drawdown_fraction: MAX_DRAWDOWN_FRACTION,
        max_weight: 0.28,
        allows_expansion: false,
        allows_range: true,
    },
    StrategyPolicy {
        key: "momentum_breakout_htf",
        min_oos_trades: MIN_OOS_TRADES,
        min_profit_factor: 1.35,
        max_drawdown_fraction: MAX_DRAWDOWN_FRACTION,
        max_weight: 0.20,
        allows_expansion: true,
        allows_range: false,
    },
    StrategyPolicy {
        key: "mean_reversion_range",
        min_oos_trades: MIN_OOS_TRADES,
        min_profit_factor: 1.35,
        max_drawdown_fraction: MAX_DRAWDOWN_FRACTION,
        max_weight: 0.10,
        allows_expansion: false,
        allows_range: true,
    },
];

pub fn strategy_policies() -> &'static [StrategyPolicy] {
    POLICIES
}

pub fn strategy_policy(key: &str) -> Option<&'static StrategyPolicy> {
    POLICIES.iter().find(|policy| policy.key == key)
}

#[derive(Clone, Debug)]
pub struct WalletObservation {
    pub gross_returns: Vec<f64>,
    pub all_in_cost_fractions: Vec<f64>,
    pub profit_factor: f64,
    pub cohort: String,
    pub consistency_30d: Option<f64>,
    pub consistency_90d: Option<f64>,
}

#[derive(Clone, Debug)]
pub struct WalletReport {
    pub eligible: bool,
    pub trades: usize,
    pub stressed_lcb_95: Option<f64>,
    pub profit_factor: Option<f64>,
    pub reasons: Vec<&'static str>,
}

#[derive(Clone, Debug)]
pub struct StrategyInput {
    pub key: String,
    pub gross_returns: Vec<f64>,
    pub all_in_cost_fractions: Vec<f64>,
    /// Per-trade conservative exit-success probabilities calibrated from
    /// terminal PAPER exit-intent outcomes. Empty preserves legacy callers;
    /// supplied values must align exactly with the OOS return series.
    pub exit_success_probabilities: Vec<f64>,
    pub max_drawdown_fraction: f64,
    pub max_consecutive_losses: u32,
    pub health: String,
    pub edge: Option<EdgeAssessment>,
    /// Count of distinct regimes whose stressed HAC LCB was strictly positive.
    /// `None` means the measurement was not supplied and fails closed.
    pub regimes_with_positive_lcb: Option<usize>,
    pub wallet: Option<WalletObservation>,
}

#[derive(Clone, Debug)]
pub struct AllocationContext {
    pub regime: MarketRegime,
    /// Loss magnitude as a fraction of equity. `0.02` is a 2% loss. Negative
    /// values are invalid and freeze the book rather than being treated as profit.
    pub daily_loss_fraction: f64,
    pub health_score: f64,
    pub trade_risk_fraction: f64,
    pub fractional_kelly: f64,
    pub provider_agreement_pct: Option<f64>,
    pub feed_gap_ms: Option<u64>,
    pub volatility_ratio: Option<f64>,
    pub indicator_conflict_ratio: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AllocationDecision {
    Allow { fraction: f64 },
    Block { reason: &'static str },
}

#[derive(Clone, Debug)]
pub struct StrategyReport {
    pub key: String,
    pub gates_passed: bool,
    pub decision: AllocationDecision,
    pub weight: f64,
    pub stressed_lcb_95: Option<f64>,
    pub profit_factor: Option<f64>,
    pub trades: usize,
    pub regime: MarketRegime,
    pub reasons: Vec<&'static str>,
}

#[derive(Clone, Debug)]
pub struct PortfolioState {
    pub allocations: Vec<StrategyReport>,
    pub cash_reserve_fraction: f64,
    pub total_allocated: f64,
    pub frozen: bool,
    pub freeze_reasons: Vec<&'static str>,
}

/// Pure lookup for a later paper-only caller. Missing keys and blocked
/// strategies return 0. This function does not size, sign, or submit orders.
pub fn paper_allocation_fraction(state: &PortfolioState, strategy_key: &str) -> f64 {
    state
        .allocations
        .iter()
        .find(|report| report.key == strategy_key)
        .map(|report| report.weight)
        .filter(|weight| weight.is_finite() && *weight > 0.0)
        .unwrap_or(0.0)
}

pub fn evaluate_wallet(observation: &WalletObservation) -> WalletReport {
    let mut reasons = Vec::new();
    let trades = observation.gross_returns.len();
    if trades < WALLET_MIN_CLOSED_TRADES || observation.all_in_cost_fractions.len() != trades {
        reasons.push("minimum_50_closed_trades_required");
    }
    let nets = match stressed_nets(
        &observation.gross_returns,
        &observation.all_in_cost_fractions,
    ) {
        Ok(nets) => nets,
        Err(reason) => {
            reasons.push(reason);
            Vec::new()
        }
    };
    let lcb = hac_lcb(&nets);
    if !lcb.map(lcb_clears).unwrap_or(false) {
        reasons.push("wallet_expectancy_lcb95_not_positive_after_cost_stress");
    }
    let computed = profit_factor(&nets);
    if !computed
        .map(|pf| pf_clears(pf, WALLET_MIN_PROFIT_FACTOR))
        .unwrap_or(false)
        || !pf_clears(observation.profit_factor, WALLET_MIN_PROFIT_FACTOR)
    {
        reasons.push("wallet_profit_factor_below_1_40");
    }
    if observation.cohort != "ConsistentlyProfitable" {
        reasons.push("wallet_cohort_not_consistently_profitable");
    }
    if !consistency_clears(observation.consistency_30d) {
        reasons.push("wallet_30d_consistency_below_60pct_or_missing");
    }
    if !consistency_clears(observation.consistency_90d) {
        reasons.push("wallet_90d_consistency_below_60pct_or_missing");
    }
    // A length failure still reports the series length so callers can see the shortfall.
    WalletReport {
        eligible: reasons.is_empty(),
        trades,
        stressed_lcb_95: lcb,
        profit_factor: computed,
        reasons,
    }
}

pub fn allocate_portfolio(inputs: &[StrategyInput], ctx: &AllocationContext) -> PortfolioState {
    let mut freeze_reasons = risk_freeze_reasons(ctx);
    if duplicate_keys(inputs) {
        freeze_reasons.push("duplicate_strategy_key");
    }
    let tighten = volatility_conflict_tighten(ctx);
    let frozen = !freeze_reasons.is_empty();

    let mut evaluated: Vec<Evaluated> = inputs
        .iter()
        .map(|input| evaluate_strategy(input, ctx, tighten))
        .collect();

    let eligible_index: Vec<usize> = evaluated
        .iter()
        .enumerate()
        .filter(|(_, item)| item.report.reasons.is_empty() && item.nets.is_some())
        .map(|(index, _)| index)
        .collect();

    let mut raw = vec![0.0; evaluated.len()];
    if !frozen {
        for &index in &eligible_index {
            raw[index] = kelly_raw(
                evaluated[index].nets.as_deref().unwrap_or(&[]),
                ctx.fractional_kelly,
                evaluated[index].cap,
            );
        }
        let adjusted = correlation_adjusted(&evaluated, &eligible_index, &raw);
        for (index, weight) in adjusted {
            raw[index] = weight;
        }
        scale_to_cash_reserve(&mut raw);
        if raw
            .iter()
            .any(|weight| !weight.is_finite() || *weight < 0.0)
        {
            raw.fill(0.0);
            freeze_reasons.push("non_finite_weight");
        }
    } else {
        raw.fill(0.0);
    }

    let frozen = !freeze_reasons.is_empty();
    if frozen {
        raw.fill(0.0);
    }

    for (item, weight) in evaluated.iter_mut().zip(raw.iter().copied()) {
        item.report.weight = if weight.is_finite() && weight > 0.0 {
            weight
        } else {
            0.0
        };
        item.report.gates_passed = item.report.reasons.is_empty();
        item.report.decision = if frozen {
            AllocationDecision::Block {
                reason: "global_freeze",
            }
        } else if item.report.weight > 0.0 && item.report.reasons.is_empty() {
            AllocationDecision::Allow {
                fraction: item.report.weight,
            }
        } else {
            AllocationDecision::Block {
                reason: item
                    .report
                    .reasons
                    .first()
                    .copied()
                    .unwrap_or("allocation_rejected"),
            }
        };
        if frozen {
            item.report.weight = 0.0;
        }
    }

    let total_allocated: f64 = evaluated.iter().map(|item| item.report.weight).sum();
    let mut cash = if total_allocated.is_finite() {
        (1.0 - total_allocated).max(0.0)
    } else {
        0.0
    };
    if !cash.is_finite()
        || total_allocated < -1e-12
        || total_allocated - (1.0 - MIN_CASH_RESERVE) > 1e-9
        || (1.0 - MIN_CASH_RESERVE) + 1e-12 < total_allocated
        || cash + 1e-9 < MIN_CASH_RESERVE
        || (total_allocated + cash - 1.0).abs() > 1e-8
    {
        for item in &mut evaluated {
            item.report.weight = 0.0;
            item.report.decision = AllocationDecision::Block {
                reason: "global_freeze",
            };
        }
        cash = 1.0;
        if !freeze_reasons.contains(&"cash_reserve_invariant_failed") {
            freeze_reasons.push("cash_reserve_invariant_failed");
        }
    }

    let frozen = !freeze_reasons.is_empty();
    let total_allocated: f64 = evaluated.iter().map(|item| item.report.weight).sum();
    PortfolioState {
        allocations: evaluated.into_iter().map(|item| item.report).collect(),
        cash_reserve_fraction: cash,
        total_allocated,
        frozen,
        freeze_reasons,
    }
}

struct Evaluated {
    report: StrategyReport,
    nets: Option<Vec<f64>>,
    cap: f64,
}

fn evaluate_strategy(input: &StrategyInput, ctx: &AllocationContext, tighten: bool) -> Evaluated {
    let mut reasons = Vec::new();
    let policy = match strategy_policy(&input.key) {
        Some(policy) => policy,
        None => {
            reasons.push("unknown_strategy");
            return Evaluated {
                report: blank_report(&input.key, ctx.regime, reasons, 0, None, None),
                nets: None,
                cap: 0.0,
            };
        }
    };

    if input.gross_returns.len() != input.all_in_cost_fractions.len() {
        reasons.push("return_cost_length_mismatch");
    } else if input.gross_returns.is_empty() {
        reasons.push("missing_closed_trades");
    } else if input.gross_returns.len() < policy.min_oos_trades {
        reasons.push("insufficient_oos_trades");
    }
    if !input.exit_success_probabilities.is_empty()
        && input.exit_success_probabilities.len() != input.gross_returns.len() {
        reasons.push("exit_probability_length_mismatch");
    }

    let stats = if input.gross_returns.len() == input.all_in_cost_fractions.len()
        && !input.gross_returns.is_empty()
        && (input.exit_success_probabilities.is_empty()
            || input.exit_success_probabilities.len() == input.gross_returns.len())
    {
        let exit_probabilities = if input.exit_success_probabilities.is_empty() {
            None
        } else {
            Some(input.exit_success_probabilities.as_slice())
        };
        match series_stats(&input.gross_returns, &input.all_in_cost_fractions, exit_probabilities) {
            Ok(stats) => Some(stats),
            Err(reason) => {
                reasons.push(reason);
                None
            }
        }
    } else {
        None
    };

    let (lcb, pf, trades, nets) = if let Some(stats) = stats {
        if !lcb_clears(stats.lcb) {
            reasons.push("oos_expectancy_lcb95_not_positive_after_cost_stress");
        }
        if !pf_clears(stats.profit_factor, policy.min_profit_factor) {
            reasons.push("profit_factor_below_policy");
        }
        if !fee_drag_clears(stats.fee_drag) {
            reasons.push("fee_drag_above_40_pct_of_gross");
        }
        let streak = stats.consecutive_losses.max(input.max_consecutive_losses);
        if streak >= CONSECUTIVE_LOSS_BLOCK {
            reasons.push("consecutive_loss_limit_exceeded");
        }
        if stats.rolling_pause {
            reasons.push("rolling_lcb95_non_positive_auto_pause");
        }
        if stats.trailing_30_fail {
            reasons.push("trailing_30_lcb_not_positive");
        }
        (
            Some(stats.lcb),
            Some(stats.profit_factor),
            stats.trades,
            Some(stats.nets),
        )
    } else {
        (None, None, input.gross_returns.len(), None)
    };

    if !drawdown_clears(input.max_drawdown_fraction, policy.max_drawdown_fraction) {
        reasons.push("max_drawdown_exceeds_policy");
    }
    if input.health != "healthy" {
        reasons.push("strategy_health_not_healthy");
    }
    reasons.extend(edge_rejection_reasons(input.edge.as_ref()));
    match input.regimes_with_positive_lcb {
        Some(count) if count >= MIN_POSITIVE_REGIMES => {}
        Some(_) => reasons.push("regime_coverage_below_two"),
        None => reasons.push("regime_coverage_missing"),
    }
    if !regime_allowed(policy, ctx.regime) {
        reasons.push("strategy_not_allowed_in_current_regime");
    }
    if tighten && policy.key != "liquidity_range" {
        reasons.push("volatility_conflict_tighten");
    }
    if policy.key == "smart_money_wallet_alpha" {
        match input.wallet.as_ref() {
            None => reasons.push("wallet_cohort_evidence_missing"),
            Some(wallet) => {
                let wallet_report = evaluate_wallet(wallet);
                if !wallet_report.eligible {
                    reasons.push("wallet_cohort_gate_failed");
                }
            }
        }
    }

    Evaluated {
        report: blank_report(&input.key, ctx.regime, reasons, trades, lcb, pf),
        nets: if nets.is_some() { nets } else { None },
        cap: policy.max_weight,
    }
}

fn blank_report(
    key: &str,
    regime: MarketRegime,
    reasons: Vec<&'static str>,
    trades: usize,
    lcb: Option<f64>,
    profit_factor: Option<f64>,
) -> StrategyReport {
    let reason = reasons.first().copied().unwrap_or("allocation_rejected");
    StrategyReport {
        key: key.to_string(),
        gates_passed: false,
        decision: AllocationDecision::Block { reason },
        weight: 0.0,
        stressed_lcb_95: lcb,
        profit_factor,
        trades,
        regime,
        reasons,
    }
}

struct SeriesStats {
    nets: Vec<f64>,
    lcb: f64,
    profit_factor: f64,
    fee_drag: f64,
    consecutive_losses: u32,
    rolling_pause: bool,
    trailing_30_fail: bool,
    trades: usize,
}

fn series_stats(
    gross: &[f64],
    costs: &[f64],
    exit_probabilities: Option<&[f64]>,
) -> Result<SeriesStats, &'static str> {
    let nets = match exit_probabilities {
        Some(probabilities) => stressed_nets_with_exit_risk(gross, costs, probabilities)?,
        None => stressed_nets(gross, costs)?,
    };
    let lcb = hac_lcb(&nets).ok_or("oos_expectancy_lcb95_not_positive_after_cost_stress")?;
    let profit_factor = profit_factor(&nets).ok_or("profit_factor_undefined")?;
    let fee_drag = fee_drag_fraction(gross, costs).ok_or("fee_drag_undefined")?;
    let rolling_pause = window_lcb_fails(&nets, ROLLING_WINDOW, ROLLING_PAUSE_MIN_TRADES);
    let trailing_30_fail = nets.len() >= TRAILING_LCB_TRADES
        && window_lcb_fails(&nets, TRAILING_LCB_TRADES, TRAILING_LCB_TRADES);
    Ok(SeriesStats {
        trades: nets.len(),
        consecutive_losses: max_consecutive_losses(&nets),
        nets,
        lcb,
        profit_factor,
        fee_drag,
        rolling_pause,
        trailing_30_fail,
    })
}

fn window_lcb_fails(nets: &[f64], window: usize, minimum: usize) -> bool {
    if nets.len() < minimum {
        return false;
    }
    let start = nets.len().saturating_sub(window);
    let slice = &nets[start..];
    if slice.len() < minimum {
        return false;
    }
    !hac_lcb(slice).map(lcb_clears).unwrap_or(false)
}

fn stressed_nets(gross: &[f64], costs: &[f64]) -> Result<Vec<f64>, &'static str> {
    if gross.len() != costs.len() || gross.is_empty() {
        return Err("invalid_or_missing_return_or_cost_series");
    }
    let mut nets = Vec::with_capacity(gross.len());
    for (gross_return, cost) in gross.iter().zip(costs.iter()) {
        if !gross_return.is_finite() || !cost.is_finite() {
            return Err("non_finite_return_or_cost");
        }
        if *cost < 0.0 {
            return Err("negative_cost");
        }
        let net = gross_return - COST_STRESS_MULTIPLIER * cost;
        if !net.is_finite() {
            return Err("non_finite_stressed_net");
        }
        nets.push(net);
    }
    Ok(nets)
}

fn stressed_nets_with_exit_risk(
    gross: &[f64],
    costs: &[f64],
    exit_probabilities: &[f64],
) -> Result<Vec<f64>, &'static str> {
    if gross.len() != costs.len() || gross.len() != exit_probabilities.len() || gross.is_empty() {
        return Err("invalid_exit_risk_series_length");
    }
    let mut nets = Vec::with_capacity(gross.len());
    for ((gross_return, cost), probability) in
        gross.iter().zip(costs.iter()).zip(exit_probabilities.iter()) {
        if !gross_return.is_finite() || !cost.is_finite() || !probability.is_finite() {
            return Err("non_finite_exit_risk_input");
        }
        if *cost < 0.0 || !(0.0..=1.0).contains(probability) {
            return Err("invalid_exit_risk_cost_or_probability");
        }
        // Stress successful exits at 1.5x quoted costs; failed exits lose
        // the full notional plus the quoted all-in cost proxy.
        let successful_net = gross_return - COST_STRESS_MULTIPLIER * cost;
        let failed_net = -1.0 - cost;
        let expected = probability * successful_net + (1.0 - probability) * failed_net;
        if !expected.is_finite() {
            return Err("non_finite_exit_risk_adjusted_net");
        }
        nets.push(expected);
    }
    Ok(nets)
}

fn hac_lcb(values: &[f64]) -> Option<f64> {
    mean_hac_lower_bound_95(values).map(|estimate| estimate.lower_bound_95)
}

fn profit_factor(values: &[f64]) -> Option<f64> {
    if values.is_empty() || values.iter().any(|value| !value.is_finite()) {
        return None;
    }
    let profits: f64 = values.iter().copied().filter(|value| *value > 0.0).sum();
    let losses: f64 = values
        .iter()
        .copied()
        .filter(|value| *value < 0.0)
        .map(|value| -value)
        .sum();
    if !profits.is_finite() || !losses.is_finite() {
        return None;
    }
    if losses == 0.0 {
        return Some(if profits > 0.0 { f64::INFINITY } else { 0.0 });
    }
    let factor = profits / losses;
    factor.is_finite().then_some(factor)
}

fn fee_drag_fraction(gross: &[f64], costs: &[f64]) -> Option<f64> {
    if gross.len() != costs.len() || gross.is_empty() {
        return None;
    }
    let gross_sum: f64 = gross.iter().sum();
    let cost_sum: f64 = costs.iter().sum();
    if !gross_sum.is_finite() || !cost_sum.is_finite() || gross_sum <= 0.0 || cost_sum < 0.0 {
        return None;
    }
    let drag = cost_sum / gross_sum;
    drag.is_finite().then_some(drag)
}

fn max_consecutive_losses(nets: &[f64]) -> u32 {
    let mut streak = 0u32;
    let mut longest = 0u32;
    for value in nets {
        if *value < 0.0 {
            streak = streak.saturating_add(1);
            longest = longest.max(streak);
        } else {
            streak = 0;
        }
    }
    longest
}

fn edge_rejection_reasons(edge: Option<&EdgeAssessment>) -> Vec<&'static str> {
    let Some(edge) = edge else {
        return vec!["rust_edge_optimizer_not_validated"];
    };
    let mut reasons = Vec::new();
    if edge.action != EdgeAction::AllowValidated {
        reasons.push("rust_edge_optimizer_not_validated");
    }
    if edge.sample_count < EDGE_LEARNER_MIN_SAMPLES {
        reasons.push("edge_sample_below_learner_minimum");
    }
    match edge.mean_net_return {
        Some(mean) if mean.is_finite() && mean > 0.0 => {}
        _ => reasons.push("edge_mean_not_positive"),
    }
    match edge.lower_confidence_bound {
        Some(bound) if lcb_clears(bound) => {}
        _ => reasons.push("edge_lcb_not_positive"),
    }
    if !edge.risk_multiplier.is_finite()
        || !(0.0 < edge.risk_multiplier && edge.risk_multiplier <= 1.0)
    {
        reasons.push("edge_risk_multiplier_invalid");
    }
    reasons
}

fn regime_allowed(policy: &StrategyPolicy, regime: MarketRegime) -> bool {
    match regime {
        MarketRegime::Expansion => policy.allows_expansion,
        MarketRegime::Range => policy.allows_range,
        _ => false,
    }
}

fn duplicate_keys(inputs: &[StrategyInput]) -> bool {
    let mut seen = std::collections::HashSet::new();
    inputs.iter().any(|input| !seen.insert(input.key.as_str()))
}

fn risk_freeze_reasons(ctx: &AllocationContext) -> Vec<&'static str> {
    let mut reasons = Vec::new();
    if !ctx.fractional_kelly.is_finite() || (ctx.fractional_kelly - KELLY_FRACTION).abs() > 1e-9 {
        reasons.push("fractional_kelly_must_be_one_quarter");
    }
    if !ctx.daily_loss_fraction.is_finite() || ctx.daily_loss_fraction < 0.0 {
        reasons.push("invalid_daily_loss");
    } else if ctx.daily_loss_fraction >= DAILY_LOSS_FREEZE_FRACTION {
        reasons.push("daily_loss_limit_reached_freeze_all");
    }
    if !ctx.health_score.is_finite() || !(0.0..=100.0).contains(&ctx.health_score) {
        reasons.push("invalid_health_score");
    } else if ctx.health_score < MIN_HEALTH_SCORE {
        reasons.push("health_score_below_circuit_breaker");
    }
    if !ctx.trade_risk_fraction.is_finite()
        || ctx.trade_risk_fraction <= 0.0
        || ctx.trade_risk_fraction > MAX_TRADE_RISK_FRACTION
    {
        reasons.push("per_trade_risk_outside_0_to_1pct_limit");
    }
    match ctx.regime {
        MarketRegime::Unknown => reasons.push("unknown_regime"),
        MarketRegime::Capitulation => reasons.push("capitulation_regime"),
        MarketRegime::HighVolatility => reasons.push("high_volatility_regime"),
        MarketRegime::Expansion | MarketRegime::Range | MarketRegime::Distribution => {}
    }
    match ctx.provider_agreement_pct {
        Some(value) if value.is_finite() && (value - 100.0).abs() <= 1e-9 => {}
        Some(value) if !value.is_finite() => reasons.push("invalid_provider_agreement"),
        Some(_) => reasons.push("provider_agreement_below_100"),
        None => reasons.push("provider_agreement_missing"),
    }
    match ctx.feed_gap_ms {
        Some(gap) if gap <= FEED_GAP_LIMIT_MS => {}
        Some(_) => reasons.push("feed_gap_above_2s"),
        None => reasons.push("feed_gap_missing"),
    }
    match (ctx.volatility_ratio, ctx.indicator_conflict_ratio) {
        (Some(vol), Some(conflict))
            if vol.is_finite()
                && conflict.is_finite()
                && vol >= 0.0
                && (0.0..=1.0).contains(&conflict) => {}
        _ => reasons.push("indicator_evidence_missing_or_invalid"),
    }
    reasons
}

fn volatility_conflict_tighten(ctx: &AllocationContext) -> bool {
    match (ctx.volatility_ratio, ctx.indicator_conflict_ratio) {
        (Some(vol), Some(conflict)) => {
            vol.is_finite()
                && conflict.is_finite()
                && vol > VOLATILITY_TIGHTEN_RATIO
                && conflict > INDICATOR_CONFLICT_TIGHTEN
        }
        _ => false,
    }
}

fn kelly_raw(nets: &[f64], kelly: f64, cap: f64) -> f64 {
    if nets.len() < 2 || !kelly.is_finite() || kelly <= 0.0 || !cap.is_finite() || cap <= 0.0 {
        return 0.0;
    }
    let mu = mean(nets);
    let variance = sample_variance(nets);
    if !mu.is_finite() || !variance.is_finite() || mu <= 0.0 {
        return 0.0;
    }
    let raw = kelly * mu / variance.max(VARIANCE_FLOOR);
    if raw.is_finite() && raw > 0.0 {
        raw.min(cap)
    } else {
        0.0
    }
}

fn correlation_adjusted(
    evaluated: &[Evaluated],
    eligible: &[usize],
    raw: &[f64],
) -> Vec<(usize, f64)> {
    let mut adjusted = Vec::with_capacity(eligible.len());
    for &index in eligible {
        let mut penalty = 1.0;
        for &other in eligible {
            if other == index {
                continue;
            }
            let left = evaluated[index].nets.as_deref().unwrap_or(&[]);
            let right = evaluated[other].nets.as_deref().unwrap_or(&[]);
            penalty += correlation(left, right).abs() * raw[other];
        }
        let weight = if penalty.is_finite() && penalty > 0.0 {
            raw[index] / penalty
        } else {
            0.0
        };
        let capped = if weight.is_finite() && weight > 0.0 {
            weight.min(evaluated[index].cap)
        } else {
            0.0
        };
        adjusted.push((index, capped));
    }
    adjusted
}

fn scale_to_cash_reserve(weights: &mut [f64]) {
    let sum: f64 = weights.iter().sum();
    let max_allocated = 1.0 - MIN_CASH_RESERVE;
    if sum.is_finite() && sum > max_allocated && sum > 0.0 {
        let scale = max_allocated / sum;
        for weight in weights.iter_mut() {
            *weight *= scale;
        }
    }
}

fn correlation(left: &[f64], right: &[f64]) -> f64 {
    if left.len() != right.len() || left.len() < 2 {
        return 1.0;
    }
    let left_mean = mean(left);
    let right_mean = mean(right);
    let left_dev = sample_variance(left).sqrt();
    let right_dev = sample_variance(right).sqrt();
    if left_dev == 0.0 || right_dev == 0.0 || !left_dev.is_finite() || !right_dev.is_finite() {
        return 1.0;
    }
    let covariance = left
        .iter()
        .zip(right)
        .map(|(left_value, right_value)| (left_value - left_mean) * (right_value - right_mean))
        .sum::<f64>()
        / (left.len() as f64 - 1.0);
    if !covariance.is_finite() {
        return 1.0;
    }
    (covariance / (left_dev * right_dev)).clamp(-1.0, 1.0)
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

fn sample_variance(values: &[f64]) -> f64 {
    let n = values.len() as f64;
    if n < 2.0 {
        return f64::INFINITY;
    }
    let center = mean(values);
    values
        .iter()
        .map(|value| (value - center).powi(2))
        .sum::<f64>()
        / (n - 1.0)
}

fn lcb_clears(lcb: f64) -> bool {
    lcb.is_finite() && lcb > 0.0
}

fn pf_clears(profit_factor: f64, floor: f64) -> bool {
    profit_factor.is_finite() && profit_factor >= floor || profit_factor == f64::INFINITY
}

fn drawdown_clears(drawdown: f64, max_drawdown: f64) -> bool {
    drawdown.is_finite() && drawdown >= 0.0 && drawdown <= max_drawdown
}

fn fee_drag_clears(drag: f64) -> bool {
    drag.is_finite() && drag >= 0.0 && drag <= MAX_FEE_DRAG
}

fn consistency_clears(value: Option<f64>) -> bool {
    matches!(value, Some(reading) if reading.is_finite() && (WALLET_MIN_CONSISTENCY..=1.0).contains(&reading))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge_optimizer::{EdgeAction, EdgeAssessment};

    fn next_up(value: f64) -> f64 {
        let bits = value.to_bits();
        let next = if value.is_sign_negative() && value != 0.0 {
            bits - 1
        } else {
            bits + 1
        };
        f64::from_bits(next)
    }

    fn next_down(value: f64) -> f64 {
        let bits = value.to_bits();
        let next = if value > 0.0 || value.to_bits() == 0 {
            bits - 1
        } else {
            bits + 1
        };
        f64::from_bits(next)
    }

    fn positive_series(n: usize) -> (Vec<f64>, Vec<f64>) {
        let gross = (0..n).map(|i| 0.02 + (i % 3) as f64 * 0.001).collect();
        (gross, vec![0.001; n])
    }

    fn validated_edge() -> EdgeAssessment {
        EdgeAssessment {
            action: EdgeAction::AllowValidated,
            sample_count: 40,
            mean_net_return: Some(0.01),
            mean_profit_score: Some(60.0),
            lower_confidence_bound: Some(0.001),
            risk_multiplier: 1.0,
            reason: "positive_lower_bound_net_edge",
        }
    }

    fn context(regime: MarketRegime) -> AllocationContext {
        AllocationContext {
            regime,
            daily_loss_fraction: 0.0,
            health_score: 90.0,
            trade_risk_fraction: 0.005,
            fractional_kelly: 0.25,
            provider_agreement_pct: Some(100.0),
            feed_gap_ms: Some(100),
            volatility_ratio: Some(1.0),
            indicator_conflict_ratio: Some(0.10),
        }
    }

    fn wallet_ok() -> WalletObservation {
        let (gross, costs) = positive_series(WALLET_MIN_CLOSED_TRADES);
        WalletObservation {
            gross_returns: gross,
            all_in_cost_fractions: costs,
            profit_factor: 1.60,
            cohort: "ConsistentlyProfitable".to_string(),
            consistency_30d: Some(0.70),
            consistency_90d: Some(0.65),
        }
    }

    fn input(key: &str, n: usize) -> StrategyInput {
        let (gross, costs) = positive_series(n);
        StrategyInput {
            key: key.to_string(),
            gross_returns: gross,
            all_in_cost_fractions: costs,
            exit_success_probabilities: Vec::new(),
            max_drawdown_fraction: 0.05,
            max_consecutive_losses: 0,
            health: "healthy".to_string(),
            edge: Some(validated_edge()),
            regimes_with_positive_lcb: Some(2),
            wallet: if key == "smart_money_wallet_alpha" {
                Some(wallet_ok())
            } else {
                None
            },
        }
    }

    fn only(state: &PortfolioState) -> &StrategyReport {
        assert_eq!(state.allocations.len(), 1);
        &state.allocations[0]
    }

    fn assert_book_invariant(state: &PortfolioState) {
        let allocated: f64 = state.allocations.iter().map(|report| report.weight).sum();
        assert!((allocated - state.total_allocated).abs() < 1e-9);
        assert!(state.total_allocated <= 1.0 + 1e-9);
        assert!(state.total_allocated <= 1.0 - MIN_CASH_RESERVE + 1e-9);
        assert!(state.cash_reserve_fraction + 1e-9 >= MIN_CASH_RESERVE);
        assert!((state.total_allocated + state.cash_reserve_fraction - 1.0).abs() < 1e-8);
        assert!(state
            .allocations
            .iter()
            .all(|report| report.weight.is_finite() && report.weight >= 0.0));
        for report in &state.allocations {
            if let Some(policy) = strategy_policy(&report.key) {
                assert!(report.weight <= policy.max_weight + 1e-12);
            } else {
                assert_eq!(report.weight, 0.0);
            }
        }
    }

    #[test]
    fn per_trade_exit_failure_probability_is_included_in_oos_stress() {
        let mut candidate = input("selective_launch", MIN_OOS_TRADES);
        candidate.exit_success_probabilities = vec![0.95; MIN_OOS_TRADES];
        let state = allocate_portfolio(&[candidate], &context(MarketRegime::Expansion));
        let report = only(&state);
        assert!(!report.gates_passed);
        assert!(report.reasons.contains(&"oos_expectancy_lcb95_not_positive_after_cost_stress")
            || report.reasons.contains(&"profit_factor_below_policy"));
    }

    #[test]
    fn misaligned_exit_probability_series_fails_closed() {
        let mut candidate = input("selective_launch", MIN_OOS_TRADES);
        candidate.exit_success_probabilities = vec![0.99; MIN_OOS_TRADES - 1];
        let state = allocate_portfolio(&[candidate], &context(MarketRegime::Expansion));
        let report = only(&state);
        assert!(!report.gates_passed);
        assert!(report.reasons.contains(&"exit_probability_length_mismatch"));
    }

    #[test]
    fn registry_has_five_families_and_stricter_ceilings() {
        let policies = strategy_policies();
        assert_eq!(policies.len(), 5);
        let sum: f64 = policies.iter().map(|policy| policy.max_weight).sum();
        assert!((sum - 0.92).abs() < 1e-12);
        assert!((strategy_policy("selective_launch").unwrap().max_weight - 0.12).abs() < 1e-12);
        assert!(
            (strategy_policy("smart_money_wallet_alpha")
                .unwrap()
                .max_weight
                - 0.22)
                .abs()
                < 1e-12
        );
        assert!((strategy_policy("liquidity_range").unwrap().max_weight - 0.28).abs() < 1e-12);
        assert!(
            (strategy_policy("momentum_breakout_htf").unwrap().max_weight - 0.20).abs() < 1e-12
        );
        assert!((strategy_policy("mean_reversion_range").unwrap().max_weight - 0.10).abs() < 1e-12);
        assert!(strategy_policy("liquidity_range").unwrap().allows_range);
        assert!(!strategy_policy("liquidity_range").unwrap().allows_expansion);
    }

    #[test]
    fn exactly_300_trades_can_allocate_and_299_cannot() {
        let passed = allocate_portfolio(
            &[input("selective_launch", 300)],
            &context(MarketRegime::Expansion),
        );
        let report = only(&passed);
        assert!(report.gates_passed, "{:?}", report.reasons);
        assert!(report.weight > 0.0);
        assert!(matches!(report.decision, AllocationDecision::Allow { .. }));
        assert_book_invariant(&passed);

        let rejected = allocate_portfolio(
            &[input("selective_launch", 299)],
            &context(MarketRegime::Expansion),
        );
        let report = only(&rejected);
        assert!(!report.gates_passed);
        assert_eq!(report.weight, 0.0);
        assert!(report.reasons.contains(&"insufficient_oos_trades"));
        assert!(matches!(report.decision, AllocationDecision::Block { .. }));
        assert_book_invariant(&rejected);
    }

    #[test]
    fn lcb_boundary_rejects_zero_nan_and_cost_stressed_edge() {
        assert!(!lcb_clears(0.0));
        assert!(!lcb_clears(-0.0));
        assert!(lcb_clears(next_up(0.0)));
        assert!(!lcb_clears(f64::NAN));
        assert!(!lcb_clears(f64::INFINITY));

        let (gross, _) = positive_series(300);
        let mut candidate = input("selective_launch", 300);
        candidate.gross_returns = gross;
        candidate.all_in_cost_fractions = vec![0.02; 300];
        let state = allocate_portfolio(&[candidate], &context(MarketRegime::Expansion));
        let report = only(&state);
        assert_eq!(report.weight, 0.0);
        assert!(report
            .reasons
            .contains(&"oos_expectancy_lcb95_not_positive_after_cost_stress"));
    }

    #[test]
    fn profit_factor_boundary_is_inclusive_at_1_35_and_stricter_for_launch() {
        assert!(pf_clears(1.35, 1.35));
        assert!(!pf_clears(next_down(1.35), 1.35));
        assert!(!pf_clears(1.30, 1.35));
        assert!(!pf_clears(1.35, 1.40));
        assert!(pf_clears(1.40, 1.40));
        assert!(pf_clears(f64::INFINITY, 1.40));
        assert!(!pf_clears(f64::NAN, 1.35));
        assert!(
            (strategy_policy("liquidity_range")
                .unwrap()
                .min_profit_factor
                - 1.35)
                .abs()
                < 1e-12
        );
        assert!(
            (strategy_policy("selective_launch")
                .unwrap()
                .min_profit_factor
                - 1.40)
                .abs()
                < 1e-12
        );
        assert!(
            (strategy_policy("momentum_breakout_htf")
                .unwrap()
                .min_profit_factor
                - 1.35)
                .abs()
                < 1e-12
        );

        let mut weak = input("mean_reversion_range", 300);
        // Two small wins for each larger loss: gross stays positive, the loss
        // streak stays at 1, and the stressed profit factor is below 1.35.
        weak.gross_returns = (0..300)
            .map(|i| if i % 3 == 2 { -0.02 } else { 0.012 })
            .collect();
        weak.all_in_cost_fractions = vec![0.0001; 300];
        let state = allocate_portfolio(&[weak], &context(MarketRegime::Range));
        assert!(
            only(&state).reasons.contains(&"profit_factor_below_policy"),
            "{:?}",
            only(&state).reasons
        );
        assert_eq!(only(&state).weight, 0.0);
    }

    #[test]
    fn drawdown_boundary_accepts_15_percent_and_rejects_the_next_value() {
        assert!(drawdown_clears(0.15, MAX_DRAWDOWN_FRACTION));
        assert!(!drawdown_clears(next_up(0.15), MAX_DRAWDOWN_FRACTION));
        assert!(!drawdown_clears(f64::NAN, MAX_DRAWDOWN_FRACTION));
        assert!(!drawdown_clears(-0.01, MAX_DRAWDOWN_FRACTION));

        let mut at_cap = input("selective_launch", 300);
        at_cap.max_drawdown_fraction = 0.15;
        let passed = allocate_portfolio(&[at_cap], &context(MarketRegime::Expansion));
        assert!(only(&passed).gates_passed, "{:?}", only(&passed).reasons);

        let mut over = input("selective_launch", 300);
        over.max_drawdown_fraction = next_up(0.15);
        let rejected = allocate_portfolio(&[over], &context(MarketRegime::Expansion));
        assert!(only(&rejected)
            .reasons
            .contains(&"max_drawdown_exceeds_policy"));
        assert_eq!(only(&rejected).weight, 0.0);
    }

    #[test]
    fn fee_drag_boundary_is_40_percent_of_gross() {
        assert!(fee_drag_clears(0.40));
        assert!(!fee_drag_clears(next_up(0.40)));
        assert!(!fee_drag_clears(f64::NAN));

        let mut over = input("selective_launch", 300);
        over.all_in_cost_fractions = over
            .gross_returns
            .iter()
            .map(|gross| gross * 0.41)
            .collect();
        let state = allocate_portfolio(&[over], &context(MarketRegime::Expansion));
        assert!(
            only(&state)
                .reasons
                .contains(&"fee_drag_above_40_pct_of_gross"),
            "{:?}",
            only(&state).reasons
        );
        assert_eq!(only(&state).weight, 0.0);
    }

    #[test]
    fn freeze_triggers_on_daily_loss_health_trade_risk_and_nan() {
        let strategy = input("selective_launch", 300);

        let mut at_loss = context(MarketRegime::Expansion);
        at_loss.daily_loss_fraction = 0.02;
        let frozen = allocate_portfolio(&[strategy.clone()], &at_loss);
        assert!(frozen.frozen);
        assert!(frozen
            .freeze_reasons
            .contains(&"daily_loss_limit_reached_freeze_all"));
        assert_eq!(only(&frozen).weight, 0.0);
        assert_book_invariant(&frozen);

        let mut under = context(MarketRegime::Expansion);
        under.daily_loss_fraction = next_down(0.02);
        let open = allocate_portfolio(&[strategy.clone()], &under);
        assert!(!open.frozen);
        assert!(only(&open).weight > 0.0);

        let mut low_health = context(MarketRegime::Expansion);
        low_health.health_score = next_down(70.0);
        let frozen = allocate_portfolio(&[strategy.clone()], &low_health);
        assert!(frozen
            .freeze_reasons
            .contains(&"health_score_below_circuit_breaker"));
        assert_eq!(only(&frozen).weight, 0.0);

        let mut health_ok = context(MarketRegime::Expansion);
        health_ok.health_score = 70.0;
        assert!(!allocate_portfolio(&[strategy.clone()], &health_ok).frozen);

        let mut oversized = context(MarketRegime::Expansion);
        oversized.trade_risk_fraction = next_up(0.01);
        let frozen = allocate_portfolio(&[strategy.clone()], &oversized);
        assert!(frozen
            .freeze_reasons
            .contains(&"per_trade_risk_outside_0_to_1pct_limit"));

        let mut at_risk = context(MarketRegime::Expansion);
        at_risk.trade_risk_fraction = 0.01;
        assert!(!allocate_portfolio(&[strategy.clone()], &at_risk).frozen);

        let mut zero_risk = context(MarketRegime::Expansion);
        zero_risk.trade_risk_fraction = 0.0;
        assert!(allocate_portfolio(&[strategy.clone()], &zero_risk).frozen);

        let mut nan_loss = context(MarketRegime::Expansion);
        nan_loss.daily_loss_fraction = f64::NAN;
        let frozen = allocate_portfolio(&[strategy], &nan_loss);
        assert!(frozen.freeze_reasons.contains(&"invalid_daily_loss"));
        assert_eq!(frozen.total_allocated, 0.0);
        assert_book_invariant(&frozen);
    }

    #[test]
    fn unknown_capitulation_and_high_volatility_freeze_the_book() {
        let strategy = input("liquidity_range", 300);
        for regime in [
            MarketRegime::Unknown,
            MarketRegime::Capitulation,
            MarketRegime::HighVolatility,
        ] {
            let state = allocate_portfolio(&[strategy.clone()], &context(regime));
            assert!(state.frozen, "{regime:?}");
            assert_eq!(only(&state).weight, 0.0);
            assert_book_invariant(&state);
        }
    }

    #[test]
    fn distribution_blocks_strategies_without_calling_the_data_freeze() {
        let state = allocate_portfolio(
            &[input("mean_reversion_range", 300)],
            &context(MarketRegime::Distribution),
        );
        assert!(!state.frozen);
        assert_eq!(only(&state).weight, 0.0);
        assert!(only(&state)
            .reasons
            .contains(&"strategy_not_allowed_in_current_regime"));
        assert_eq!(state.cash_reserve_fraction, 1.0);
    }

    #[test]
    fn regime_allow_lists_match_the_stricter_family_map() {
        let expansion = context(MarketRegime::Expansion);
        let range = context(MarketRegime::Range);
        assert!(
            only(&allocate_portfolio(
                &[input("selective_launch", 300)],
                &expansion
            ))
            .weight
                > 0.0
        );
        assert_eq!(
            only(&allocate_portfolio(
                &[input("selective_launch", 300)],
                &range
            ))
            .weight,
            0.0
        );
        assert!(
            only(&allocate_portfolio(
                &[input("liquidity_range", 300)],
                &range
            ))
            .gates_passed
        );
        assert_eq!(
            only(&allocate_portfolio(
                &[input("liquidity_range", 300)],
                &expansion
            ))
            .weight,
            0.0
        );
        assert!(
            only(&allocate_portfolio(
                &[input("mean_reversion_range", 300)],
                &range
            ))
            .weight
                > 0.0
        );
        assert_eq!(
            only(&allocate_portfolio(
                &[input("mean_reversion_range", 300)],
                &expansion
            ))
            .weight,
            0.0
        );
        assert!(
            only(&allocate_portfolio(
                &[input("momentum_breakout_htf", 300)],
                &expansion
            ))
            .weight
                > 0.0
        );
        assert!(
            only(&allocate_portfolio(
                &[input("smart_money_wallet_alpha", 300)],
                &range
            ))
            .weight
                > 0.0
        );
    }

    #[test]
    fn feed_gap_and_provider_agreement_fail_closed() {
        let strategy = input("selective_launch", 300);
        let mut gap_ok = context(MarketRegime::Expansion);
        gap_ok.feed_gap_ms = Some(2_000);
        assert!(!allocate_portfolio(&[strategy.clone()], &gap_ok).frozen);

        let mut gap_over = context(MarketRegime::Expansion);
        gap_over.feed_gap_ms = Some(2_001);
        let frozen = allocate_portfolio(&[strategy.clone()], &gap_over);
        assert!(frozen.freeze_reasons.contains(&"feed_gap_above_2s"));
        assert_eq!(only(&frozen).weight, 0.0);

        let mut missing = context(MarketRegime::Expansion);
        missing.feed_gap_ms = None;
        assert!(allocate_portfolio(&[strategy.clone()], &missing)
            .freeze_reasons
            .contains(&"feed_gap_missing"));

        let mut low_agreement = context(MarketRegime::Expansion);
        low_agreement.provider_agreement_pct = Some(99.9);
        assert!(allocate_portfolio(&[strategy.clone()], &low_agreement)
            .freeze_reasons
            .contains(&"provider_agreement_below_100"));

        let mut absent = context(MarketRegime::Expansion);
        absent.provider_agreement_pct = None;
        assert!(allocate_portfolio(&[strategy], &absent)
            .freeze_reasons
            .contains(&"provider_agreement_missing"));
    }

    #[test]
    fn consecutive_losses_block_at_five_even_if_the_caller_under_reports() {
        let mut reported = input("selective_launch", 300);
        reported.max_consecutive_losses = 4;
        assert!(
            only(&allocate_portfolio(
                &[reported],
                &context(MarketRegime::Expansion)
            ))
            .gates_passed
        );

        let mut blocked = input("selective_launch", 300);
        blocked.max_consecutive_losses = 5;
        let state = allocate_portfolio(&[blocked], &context(MarketRegime::Expansion));
        assert!(only(&state)
            .reasons
            .contains(&"consecutive_loss_limit_exceeded"));
        assert_eq!(only(&state).weight, 0.0);

        let mut hidden = input("selective_launch", 300);
        hidden.max_consecutive_losses = 0;
        for value in hidden.gross_returns.iter_mut().rev().take(5) {
            *value = -0.01;
        }
        let state = allocate_portfolio(&[hidden], &context(MarketRegime::Expansion));
        assert!(only(&state)
            .reasons
            .contains(&"consecutive_loss_limit_exceeded"));
    }

    #[test]
    fn rolling_lcb_auto_pauses_once_twenty_trades_exist() {
        let mut series = input("selective_launch", 300);
        let split = 300 - ROLLING_WINDOW;
        for (index, value) in series.gross_returns.iter_mut().enumerate() {
            if index >= split {
                // Alternating sign keeps the loss streak at 1 while the
                // 50-trade window mean is negative, so the pause is the LCB.
                *value = if index % 2 == 0 { 0.01 } else { -0.02 };
            }
        }
        let state = allocate_portfolio(&[series], &context(MarketRegime::Expansion));
        assert!(
            only(&state)
                .reasons
                .contains(&"rolling_lcb95_non_positive_auto_pause"),
            "{:?}",
            only(&state).reasons
        );
        assert_eq!(only(&state).weight, 0.0);
    }

    #[test]
    fn regime_coverage_requires_two_positive_regimes() {
        let mut missing = input("selective_launch", 300);
        missing.regimes_with_positive_lcb = None;
        assert!(only(&allocate_portfolio(
            &[missing],
            &context(MarketRegime::Expansion)
        ))
        .reasons
        .contains(&"regime_coverage_missing"));

        let mut one = input("selective_launch", 300);
        one.regimes_with_positive_lcb = Some(1);
        assert!(only(&allocate_portfolio(
            &[one],
            &context(MarketRegime::Expansion)
        ))
        .reasons
        .contains(&"regime_coverage_below_two"));

        let mut two = input("selective_launch", 300);
        two.regimes_with_positive_lcb = Some(2);
        assert!(
            only(&allocate_portfolio(
                &[two],
                &context(MarketRegime::Expansion)
            ))
            .gates_passed
        );
    }

    #[test]
    fn nan_and_negative_costs_reject_only_the_bad_strategy() {
        let mut bad = input("momentum_breakout_htf", 300);
        bad.gross_returns[10] = f64::NAN;
        let good = input("selective_launch", 300);
        let state = allocate_portfolio(&[bad, good], &context(MarketRegime::Expansion));
        assert!(!state.frozen);
        assert_eq!(state.allocations[0].weight, 0.0);
        assert!(state.allocations[0]
            .reasons
            .contains(&"non_finite_return_or_cost"));
        assert!(state.allocations[1].weight > 0.0);
        assert_book_invariant(&state);

        let mut negative = input("selective_launch", 300);
        negative.all_in_cost_fractions[0] = -0.001;
        let state = allocate_portfolio(&[negative], &context(MarketRegime::Expansion));
        assert!(only(&state).reasons.contains(&"negative_cost"));
        assert_eq!(only(&state).weight, 0.0);

        let mut mismatch = input("selective_launch", 300);
        mismatch.all_in_cost_fractions.pop();
        let state = allocate_portfolio(&[mismatch], &context(MarketRegime::Expansion));
        assert!(only(&state)
            .reasons
            .contains(&"return_cost_length_mismatch"));
    }

    #[test]
    fn missing_or_unvalidated_edge_allocates_zero() {
        let mut missing = input("selective_launch", 300);
        missing.edge = None;
        assert!(only(&allocate_portfolio(
            &[missing],
            &context(MarketRegime::Expansion)
        ))
        .reasons
        .contains(&"rust_edge_optimizer_not_validated"));

        let mut research = input("selective_launch", 300);
        research.edge.as_mut().unwrap().action = EdgeAction::ReduceResearchOnly;
        let state = allocate_portfolio(&[research], &context(MarketRegime::Expansion));
        assert_eq!(only(&state).weight, 0.0);
        assert!(only(&state)
            .reasons
            .contains(&"rust_edge_optimizer_not_validated"));

        let mut zero_lcb = input("selective_launch", 300);
        zero_lcb.edge.as_mut().unwrap().lower_confidence_bound = Some(0.0);
        assert!(only(&allocate_portfolio(
            &[zero_lcb],
            &context(MarketRegime::Expansion)
        ))
        .reasons
        .contains(&"edge_lcb_not_positive"));
    }

    #[test]
    fn unknown_strategy_and_kelly_above_one_quarter_are_rejected() {
        let state = allocate_portfolio(
            &[input("invented_family", 300)],
            &context(MarketRegime::Expansion),
        );
        assert!(only(&state).reasons.contains(&"unknown_strategy"));
        assert_eq!(only(&state).weight, 0.0);
        assert_eq!(paper_allocation_fraction(&state, "invented_family"), 0.0);

        let mut aggressive = context(MarketRegime::Expansion);
        aggressive.fractional_kelly = 0.50;
        let state = allocate_portfolio(&[input("selective_launch", 300)], &aggressive);
        assert!(state.frozen);
        assert!(state
            .freeze_reasons
            .contains(&"fractional_kelly_must_be_one_quarter"));
        assert_eq!(state.total_allocated, 0.0);
        assert_book_invariant(&state);
    }

    #[test]
    fn caps_cash_reserve_and_correlation_penalty_hold() {
        let alone = allocate_portfolio(
            &[input("selective_launch", 300)],
            &context(MarketRegime::Expansion),
        );
        assert!((only(&alone).weight - 0.12).abs() < 1e-12);
        assert!((alone.cash_reserve_fraction - 0.88).abs() < 1e-12);
        assert_book_invariant(&alone);

        let book = allocate_portfolio(
            &[
                input("selective_launch", 300),
                input("smart_money_wallet_alpha", 300),
                input("momentum_breakout_htf", 300),
            ],
            &context(MarketRegime::Expansion),
        );
        assert_eq!(
            book.allocations
                .iter()
                .filter(|report| report.weight > 0.0)
                .count(),
            3
        );
        let launch = &book.allocations[0];
        assert!(launch.weight > 0.0);
        assert!(launch.weight < 0.12);
        assert_book_invariant(&book);
        assert!(book.total_allocated <= 1.0);
        assert!(book.cash_reserve_fraction >= MIN_CASH_RESERVE);
    }

    #[test]
    fn volatility_conflict_tighten_spares_only_liquidity_range() {
        let mut stressed = context(MarketRegime::Range);
        stressed.volatility_ratio = Some(next_up(2.5));
        stressed.indicator_conflict_ratio = Some(next_up(0.35));
        let state = allocate_portfolio(
            &[
                input("mean_reversion_range", 300),
                input("liquidity_range", 300),
            ],
            &stressed,
        );
        assert!(state.allocations[0]
            .reasons
            .contains(&"volatility_conflict_tighten"));
        assert_eq!(state.allocations[0].weight, 0.0);
        assert!(
            state.allocations[1].gates_passed,
            "{:?}",
            state.allocations[1].reasons
        );
        assert!(state.allocations[1].weight > 0.0);
        assert_book_invariant(&state);

        let mut at_boundary = context(MarketRegime::Range);
        at_boundary.volatility_ratio = Some(2.5);
        at_boundary.indicator_conflict_ratio = Some(0.35);
        let state = allocate_portfolio(&[input("mean_reversion_range", 300)], &at_boundary);
        assert!(!state.allocations[0]
            .reasons
            .contains(&"volatility_conflict_tighten"));
        assert!(
            state.allocations[0].gates_passed,
            "{:?}",
            state.allocations[0].reasons
        );
    }

    #[test]
    fn wallet_gate_boundaries() {
        let good = evaluate_wallet(&wallet_ok());
        assert!(good.eligible, "{:?}", good.reasons);

        let mut short = wallet_ok();
        short.gross_returns.pop();
        short.all_in_cost_fractions.pop();
        let report = evaluate_wallet(&short);
        assert!(!report.eligible);
        assert!(report
            .reasons
            .contains(&"minimum_50_closed_trades_required"));

        let mut weak = wallet_ok();
        weak.profit_factor = next_down(1.40);
        assert!(evaluate_wallet(&weak)
            .reasons
            .contains(&"wallet_profit_factor_below_1_40"));

        let mut cohort = wallet_ok();
        cohort.cohort = "Unproven".to_string();
        assert!(evaluate_wallet(&cohort)
            .reasons
            .contains(&"wallet_cohort_not_consistently_profitable"));

        let mut consistency = wallet_ok();
        consistency.consistency_30d = Some(next_down(0.60));
        consistency.consistency_90d = None;
        let report = evaluate_wallet(&consistency);
        assert!(report
            .reasons
            .contains(&"wallet_30d_consistency_below_60pct_or_missing"));
        assert!(report
            .reasons
            .contains(&"wallet_90d_consistency_below_60pct_or_missing"));

        let mut exact = wallet_ok();
        exact.consistency_30d = Some(0.60);
        exact.consistency_90d = Some(1.0);
        assert!(
            evaluate_wallet(&exact).eligible,
            "{:?}",
            evaluate_wallet(&exact).reasons
        );

        let mut missing_wallet = input("smart_money_wallet_alpha", 300);
        missing_wallet.wallet = None;
        assert!(only(&allocate_portfolio(
            &[missing_wallet],
            &context(MarketRegime::Expansion)
        ))
        .reasons
        .contains(&"wallet_cohort_evidence_missing"));
    }

    #[test]
    fn cash_reserve_scaler_keeps_at_least_eight_percent() {
        let mut weights = vec![0.50, 0.50];
        scale_to_cash_reserve(&mut weights);
        let sum: f64 = weights.iter().sum();
        assert!((sum - (1.0 - MIN_CASH_RESERVE)).abs() < 1e-12);
        assert!((weights[0] - 0.46).abs() < 1e-12);
        assert!((weights[1] - 0.46).abs() < 1e-12);

        let mut under = vec![0.12, 0.10];
        scale_to_cash_reserve(&mut under);
        assert!((under[0] - 0.12).abs() < 1e-12);
        assert!((under[1] - 0.10).abs() < 1e-12);
    }

    #[test]
    fn degraded_health_and_paper_lookup_stay_at_zero_when_blocked() {
        let mut degraded = input("selective_launch", 300);
        degraded.health = "degraded".to_string();
        let state = allocate_portfolio(&[degraded], &context(MarketRegime::Expansion));
        assert!(only(&state)
            .reasons
            .contains(&"strategy_health_not_healthy"));
        assert_eq!(paper_allocation_fraction(&state, "selective_launch"), 0.0);
        assert_eq!(paper_allocation_fraction(&state, "missing"), 0.0);
    }
}
