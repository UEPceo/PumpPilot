//! Cost-aware PAPER sizing. No function in this module can authorize execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizingReject {
    InvalidInput, NoPositiveNetEdge, FixedCostsNotViable, BelowMinimumNotional,
    RiskBudgetZero, PositionCapZero,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SizingInput {
    pub equity_sol: f64,
    pub risk_fraction: f64,
    pub stop_loss_fraction: f64,
    pub gross_edge_fraction: f64,
    /// Route loss, variable protocol/creator/LP/transfer fees and slippage
    /// reserve. Fixed per-transaction network/priority/Jito costs are separate.
    pub variable_round_trip_cost_fraction: f64,
    /// Sum of measured fixed BUY+SELL network, priority and Jito costs in SOL.
    /// Recoverable rent deposits are cash requirements, not realized costs.
    pub fixed_round_trip_cost_sol: f64,
    pub uncertainty_buffer_fraction: f64,
    pub max_position_sol: f64,
    pub minimum_notional_sol: f64,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SizingResult {
    pub allowed: bool,
    pub notional_sol: f64,
    pub break_even_gross_edge_fraction: f64,
    pub expected_net_edge_fraction: f64,
    pub estimated_net_edge_sol: f64,
    pub risk_cap_sol: f64,
    pub minimum_viable_notional_sol: f64,
    pub reject: Option<SizingReject>,
}
impl SizingResult {
    fn reject(reason: SizingReject, break_even: f64, net_edge: f64,
              risk_cap: f64, minimum_viable: f64) -> Self {
        Self { allowed:false, notional_sol:0.0, break_even_gross_edge_fraction:break_even,
            expected_net_edge_fraction:net_edge, estimated_net_edge_sol:0.0,
            risk_cap_sol:risk_cap, minimum_viable_notional_sol:minimum_viable,
            reject:Some(reason) }
    }
}

/// Solve both sides of the feasible sizing interval:
/// - lower bound: quote minimum and fixed-cost break-even notional;
/// - upper bound: risk budget after stop loss AND all round-trip costs,
///   plus position/equity caps.
/// If the interval is empty, skip rather than increasing risk.
pub fn size(input: SizingInput) -> SizingResult {
    let v=[input.equity_sol,input.risk_fraction,input.stop_loss_fraction,input.gross_edge_fraction,
        input.variable_round_trip_cost_fraction,input.fixed_round_trip_cost_sol,
        input.uncertainty_buffer_fraction,input.max_position_sol,input.minimum_notional_sol];
    if v.iter().any(|x| !x.is_finite()) || input.equity_sol<=0.0 || input.risk_fraction<=0.0
        || input.risk_fraction>0.02 || input.stop_loss_fraction<=0.0 || input.stop_loss_fraction>=1.0
        || input.gross_edge_fraction<0.0 || input.variable_round_trip_cost_fraction<0.0
        || input.fixed_round_trip_cost_sol<0.0 || input.uncertainty_buffer_fraction<0.0
        || input.max_position_sol<=0.0 || input.minimum_notional_sol<=0.0 {
        return SizingResult::reject(SizingReject::InvalidInput, f64::INFINITY,
            f64::NEG_INFINITY, 0.0, f64::INFINITY);
    }
    let hurdle=input.variable_round_trip_cost_fraction+input.uncertainty_buffer_fraction;
    let net_before_fixed=input.gross_edge_fraction-hurdle;
    if net_before_fixed<=0.0 {
        return SizingResult::reject(SizingReject::NoPositiveNetEdge,hurdle,
            f64::NEG_INFINITY,0.0,f64::INFINITY);
    }

    let fixed_cost_minimum = if input.fixed_round_trip_cost_sol == 0.0 {
        0.0
    } else {
        input.fixed_round_trip_cost_sol / net_before_fixed
    };
    let minimum_viable = input.minimum_notional_sol.max(fixed_cost_minimum);
    let break_even = hurdle + input.fixed_round_trip_cost_sol / minimum_viable;

    let risk_budget=input.equity_sol*input.risk_fraction;
    let risk_cost_fraction=input.stop_loss_fraction+input.variable_round_trip_cost_fraction;
    if !risk_budget.is_finite() || risk_budget<=input.fixed_round_trip_cost_sol
        || !risk_cost_fraction.is_finite() || risk_cost_fraction<=0.0 {
        return SizingResult::reject(SizingReject::RiskBudgetZero,break_even,
            f64::NEG_INFINITY,0.0,minimum_viable);
    }
    let risk_cap=(risk_budget-input.fixed_round_trip_cost_sol)/risk_cost_fraction;
    if !risk_cap.is_finite() || risk_cap<=0.0 {
        return SizingResult::reject(SizingReject::RiskBudgetZero,break_even,
            f64::NEG_INFINITY,risk_cap,minimum_viable);
    }
    let notional=risk_cap.min(input.max_position_sol).min(input.equity_sol);
    if notional<minimum_viable {
        return SizingResult::reject(SizingReject::BelowMinimumNotional,break_even,
            net_before_fixed-input.fixed_round_trip_cost_sol/notional,
            risk_cap,minimum_viable);
    }
    let fixed_fraction=input.fixed_round_trip_cost_sol/notional;
    let net_edge=net_before_fixed-fixed_fraction;
    let net_sol=notional*net_edge;
    if !net_sol.is_finite() || net_sol<=0.0 {
        return SizingResult::reject(SizingReject::FixedCostsNotViable,break_even,
            net_edge,risk_cap,minimum_viable);
    }
    SizingResult { allowed:true,notional_sol:notional,
        break_even_gross_edge_fraction:hurdle+fixed_fraction,
        expected_net_edge_fraction:net_edge,estimated_net_edge_sol:net_sol,
        risk_cap_sol:risk_cap,minimum_viable_notional_sol:minimum_viable,reject:None }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ResearchSizingInput {
    pub equity_sol: f64,
    pub risk_fraction: f64,
    pub stop_loss_fraction: f64,
    /// Measured variable route/protocol/creator/LP/transfer/slippage costs.
    pub variable_round_trip_cost_fraction: f64,
    /// Measured fixed BUY+SELL network/priority/Jito costs, in SOL.
    pub fixed_round_trip_cost_sol: f64,
    pub max_position_sol: f64,
    pub minimum_notional_sol: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ResearchSizingResult {
    pub allowed: bool,
    pub notional_sol: f64,
    pub risk_cap_sol: f64,
    pub estimated_stop_loss_sol: f64,
    pub estimated_round_trip_cost_sol: f64,
    pub reject: Option<SizingReject>,
}

/// Research mode has no validated expected edge. It therefore applies no
/// profitability claim or edge-based minimum; it still budgets observed
/// round-trip costs against the strict 0.1% risk cap.
pub fn size_research_only(input: ResearchSizingInput) -> ResearchSizingResult {
    let values = [
        input.equity_sol, input.risk_fraction, input.stop_loss_fraction,
        input.variable_round_trip_cost_fraction, input.fixed_round_trip_cost_sol,
        input.max_position_sol, input.minimum_notional_sol,
    ];
    if values.iter().any(|value| !value.is_finite())
        || input.equity_sol <= 0.0 || input.risk_fraction <= 0.0
        || input.risk_fraction > 0.001 || input.stop_loss_fraction <= 0.0
        || input.stop_loss_fraction >= 1.0 || input.variable_round_trip_cost_fraction < 0.0
        || input.fixed_round_trip_cost_sol < 0.0 || input.max_position_sol <= 0.0
        || input.minimum_notional_sol <= 0.0
    {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol: 0.0,
            estimated_stop_loss_sol: 0.0, estimated_round_trip_cost_sol: 0.0,
            reject: Some(SizingReject::InvalidInput),
        };
    }
    let risk_budget = input.equity_sol * input.risk_fraction;
    let risk_cost_fraction = input.stop_loss_fraction + input.variable_round_trip_cost_fraction;
    if risk_budget <= input.fixed_round_trip_cost_sol || risk_cost_fraction <= 0.0 {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol: 0.0,
            estimated_stop_loss_sol: 0.0, estimated_round_trip_cost_sol: input.fixed_round_trip_cost_sol,
            reject: Some(SizingReject::RiskBudgetZero),
        };
    }
    let risk_cap_sol = (risk_budget - input.fixed_round_trip_cost_sol) / risk_cost_fraction;
    if !risk_cap_sol.is_finite() || risk_cap_sol <= 0.0 {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol: 0.0,
            estimated_stop_loss_sol: 0.0, estimated_round_trip_cost_sol: input.fixed_round_trip_cost_sol,
            reject: Some(SizingReject::RiskBudgetZero),
        };
    }
    let notional_sol = risk_cap_sol.min(input.max_position_sol).min(input.equity_sol);
    if notional_sol < input.minimum_notional_sol {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol,
            estimated_stop_loss_sol: 0.0, estimated_round_trip_cost_sol: 0.0,
            reject: Some(SizingReject::BelowMinimumNotional),
        };
    }
    let stop_loss = notional_sol * input.stop_loss_fraction;
    let round_trip_cost = notional_sol * input.variable_round_trip_cost_fraction
        + input.fixed_round_trip_cost_sol;
    if !stop_loss.is_finite() || !round_trip_cost.is_finite()
        || stop_loss + round_trip_cost > risk_budget + 1e-12 {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol,
            estimated_stop_loss_sol: stop_loss, estimated_round_trip_cost_sol: round_trip_cost,
            reject: Some(SizingReject::RiskBudgetZero),
        };
    }
    ResearchSizingResult { allowed:true,notional_sol,risk_cap_sol,
        estimated_stop_loss_sol:stop_loss,estimated_round_trip_cost_sol:round_trip_cost,reject:None }
}

#[cfg(test)]
mod tests {
 use super::*;
 fn good()->SizingInput { SizingInput { equity_sol:10.0,risk_fraction:0.01,stop_loss_fraction:0.2,
 gross_edge_fraction:0.08,variable_round_trip_cost_fraction:0.025,fixed_round_trip_cost_sol:0.001,
 uncertainty_buffer_fraction:0.01,max_position_sol:1.0,minimum_notional_sol:0.1 } }
 #[test] fn sizes_after_variable_and_fixed_costs(){
    let r=size(good());assert!(r.allowed);assert!(r.notional_sol>=0.1);
    assert!(r.estimated_net_edge_sol>0.0);
    let risk_used=r.notional_sol*(0.2+0.025)+0.001;
    assert!(risk_used<=10.0*0.01+1e-12);
 }
 #[test] fn fixed_cost_is_recomputed_at_final_notional(){
    let mut x=good();x.max_position_sol=0.2;
    let r=size(x);assert!(r.allowed);
    assert!((r.expected_net_edge_fraction-(0.08-0.025-0.01-0.001/r.notional_sol)).abs()<1e-12);
 }
 #[test] fn rejects_edge_below_all_in_hurdle(){let mut x=good();x.gross_edge_fraction=0.03;assert_eq!(size(x).reject,Some(SizingReject::NoPositiveNetEdge));}
 #[test] fn rejects_fixed_cost_dominated_dust(){let mut x=good();x.gross_edge_fraction=0.045;x.fixed_round_trip_cost_sol=0.01;assert_eq!(size(x).reject,Some(SizingReject::BelowMinimumNotional));}
 #[test] fn rejects_when_fixed_cost_consumes_risk_budget(){let mut x=good();x.fixed_round_trip_cost_sol=0.11;assert_eq!(size(x).reject,Some(SizingReject::RiskBudgetZero));}
 #[test] fn rejects_nonfinite_and_excessive_risk(){let mut x=good();x.equity_sol=f64::NAN;assert_eq!(size(x).reject,Some(SizingReject::InvalidInput));let mut x=good();x.risk_fraction=0.03;assert_eq!(size(x).reject,Some(SizingReject::InvalidInput));}
 #[test] fn exact_quote_size_is_the_only_accepted_size_at_quote_boundary() {
    let quote_capacity = 0.03;
    let mut x = good();
    x.max_position_sol = quote_capacity;
    x.minimum_notional_sol = quote_capacity;
    let r = size(x);
    assert!(r.allowed);
    assert_eq!(r.notional_sol, quote_capacity);
    let risk_used = r.notional_sol * (
        x.stop_loss_fraction + x.variable_round_trip_cost_fraction
    ) + x.fixed_round_trip_cost_sol;
    assert!(risk_used <= x.equity_sol * x.risk_fraction + 1e-12);

    // If the strategy's position cap is even slightly below the exact quote
    // input, the runtime cannot reuse that quote at a different notional.
    x.max_position_sol = quote_capacity - 0.000_000_001;
    assert_eq!(size(x).reject, Some(SizingReject::BelowMinimumNotional));
 }

 #[test] fn sizing_grid_never_exceeds_risk_budget_or_position_caps() {
    for equity in [0.5, 1.0, 10.0, 100.0] {
        for risk in [0.001, 0.005, 0.01, 0.02] {
            for stop in [0.05, 0.2, 0.5] {
                for variable in [0.0, 0.01, 0.03, 0.08] {
                    for fixed in [0.0, 0.00001, 0.001, 0.01] {
                        let input = SizingInput {
                            equity_sol: equity, risk_fraction: risk,
                            stop_loss_fraction: stop, gross_edge_fraction: 0.5,
                            variable_round_trip_cost_fraction: variable,
                            fixed_round_trip_cost_sol: fixed,
                            uncertainty_buffer_fraction: 0.01,
                            max_position_sol: 0.03, minimum_notional_sol: 0.03,
                        };
                        let result = size(input);
                        if result.allowed {
                            assert!(result.notional_sol <= input.max_position_sol + 1e-12);
                            assert!(result.notional_sol <= input.equity_sol + 1e-12);
                            let risk_used = result.notional_sol * (
                                input.stop_loss_fraction + input.variable_round_trip_cost_fraction
                            ) + input.fixed_round_trip_cost_sol;
                            assert!(risk_used <= input.equity_sol * input.risk_fraction + 1e-12);
                            let expected_net = input.gross_edge_fraction
                                - input.variable_round_trip_cost_fraction
                                - input.uncertainty_buffer_fraction
                                - input.fixed_round_trip_cost_sol / result.notional_sol;
                            assert!((result.expected_net_edge_fraction - expected_net).abs() < 1e-10);
                            assert!(result.expected_net_edge_fraction > 0.0);
                        }
                    }
                }
            }
        }
    }
 }

 #[test] fn research_quote_size_boundary_rejects_unquotable_risk_size() {
    let input = ResearchSizingInput {
        equity_sol: 10.0, risk_fraction: 0.001,
        stop_loss_fraction: 0.2, variable_round_trip_cost_fraction: 0.02,
        fixed_round_trip_cost_sol: 0.0005,
        max_position_sol: 0.03, minimum_notional_sol: 0.03,
    };
    let result = size_research_only(input);
    assert!(result.allowed);
    assert_eq!(result.notional_sol, 0.03);
    assert!(
        result.estimated_stop_loss_sol + result.estimated_round_trip_cost_sol
            <= input.equity_sol * input.risk_fraction + 1e-12
    );

    let mut below_quote = input;
    below_quote.max_position_sol = 0.029999999;
    let blocked = size_research_only(below_quote);
    assert!(!blocked.allowed);
    assert_eq!(blocked.reject, Some(SizingReject::BelowMinimumNotional));
 }

 #[test] fn research_sizing_budgets_fixed_and_variable_costs(){
    let r=size_research_only(ResearchSizingInput{equity_sol:10.0,risk_fraction:0.001,
        stop_loss_fraction:0.2,variable_round_trip_cost_fraction:0.02,
        fixed_round_trip_cost_sol:0.0005,max_position_sol:1.0,minimum_notional_sol:0.01});
    assert!(r.allowed);assert!(r.estimated_stop_loss_sol+r.estimated_round_trip_cost_sol<=0.01+1e-12);
 }
 #[test] fn research_sizing_rejects_costs_that_exhaust_risk_budget(){
    let r=size_research_only(ResearchSizingInput{equity_sol:10.0,risk_fraction:0.001,
        stop_loss_fraction:0.2,variable_round_trip_cost_fraction:0.01,
        fixed_round_trip_cost_sol:0.01,max_position_sol:1.0,minimum_notional_sol:0.01});
    assert!(!r.allowed);assert_eq!(r.reject,Some(SizingReject::RiskBudgetZero));
 }
 #[test] fn research_sizing_rejects_dust_below_exact_quote_minimum(){
    let r=size_research_only(ResearchSizingInput{equity_sol:10.0,risk_fraction:0.001,
        stop_loss_fraction:0.2,variable_round_trip_cost_fraction:0.0,
        fixed_round_trip_cost_sol:0.0,max_position_sol:1.0,minimum_notional_sol:0.1});
    assert!(!r.allowed);assert_eq!(r.reject,Some(SizingReject::BelowMinimumNotional));
 }
 #[test] fn research_sizing_rejects_risk_above_point_one_percent(){
    let r=size_research_only(ResearchSizingInput{equity_sol:100.0,risk_fraction:0.0011,
        stop_loss_fraction:0.2,variable_round_trip_cost_fraction:0.0,
        fixed_round_trip_cost_sol:0.0,max_position_sol:1.0,minimum_notional_sol:0.01});
    assert!(!r.allowed);assert_eq!(r.reject,Some(SizingReject::InvalidInput));
 }
}

/// Evidence-confidence sizing (batch 31). Confidence is measured
/// evidence quality only -- demand margin over the entry bars,
/// sell-depth multiple, quote freshness and round-trip cost. It is
/// NOT an edge estimate and never authorizes an entry: gates judge
/// first, confidence only scales capital inside the existing risk,
/// calibration, sell-depth and cost caps. Lower confidence, less
/// capital; the multiplier never exceeds 1.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ConfidenceInputs {
    pub organic_buyers_30s: Option<u32>,
    pub unique_buyers_5m: Option<u32>,
    pub sell_depth_to_position_ratio: Option<f64>,
    pub sell_quote_age_ms: Option<u64>,
    pub round_trip_cost_fraction: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ConfidenceSizing {
    /// 0..=1 measured evidence quality.
    pub score: f64,
    /// Capital multiplier in [0.25, 1.0]; never above the caps.
    pub capital_multiplier: f64,
    /// Gross move required just to break even after measured
    /// round-trip costs (the profit hurdle, not a forecast).
    pub break_even_gross_move_fraction: Option<f64>,
}

pub fn confidence_sizing(input: ConfidenceInputs) -> ConfidenceSizing {
    // Each component saturates at a strong-but-observed level;
    // missing evidence scores zero for that component (fail-closed
    // on capital, gates already fail-closed on entry).
    let organic = input.organic_buyers_30s
        .map(|v| (v as f64 / 16.0).clamp(0.0, 1.0)).unwrap_or(0.0);
    let unique = input.unique_buyers_5m
        .map(|v| (v as f64 / 60.0).clamp(0.0, 1.0)).unwrap_or(0.0);
    let depth = input.sell_depth_to_position_ratio
        .filter(|v| v.is_finite())
        .map(|v| ((v - 2.0) / 6.0).clamp(0.0, 1.0)).unwrap_or(0.0);
    let freshness = input.sell_quote_age_ms
        .map(|age| (1.0 - age as f64 / 3_000.0).clamp(0.0, 1.0))
        .unwrap_or(0.0);
    let cost = input.round_trip_cost_fraction
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| (1.0 - v / 0.10).clamp(0.0, 1.0)).unwrap_or(0.0);
    let score = 0.30 * organic + 0.25 * unique + 0.20 * depth
        + 0.10 * freshness + 0.15 * cost;
    ConfidenceSizing {
        score,
        capital_multiplier: 0.25 + 0.75 * score,
        break_even_gross_move_fraction: input.round_trip_cost_fraction
            .filter(|v| v.is_finite() && *v >= 0.0),
    }
}

/// Scale a research risk fraction by confidence without making the
/// exact quote minimum unreachable: if the unscaled risk cap could
/// fund the minimum notional, the scaled fraction is floored so it
/// still can (smaller capital above the minimum, never a forced
/// reject and never above the base fraction).
pub fn confidence_scaled_risk_fraction(
    base_risk_fraction: f64, capital_multiplier: f64,
    equity_sol: f64, stop_loss_fraction: f64,
    variable_round_trip_cost_fraction: f64,
    fixed_round_trip_cost_sol: f64, minimum_notional_sol: f64,
) -> f64 {
    if !base_risk_fraction.is_finite() || base_risk_fraction <= 0.0 {
        return base_risk_fraction;
    }
    let multiplier = if capital_multiplier.is_finite() {
        capital_multiplier.clamp(0.0, 1.0)
    } else { 0.0 };
    let scaled = base_risk_fraction * multiplier;
    let risk_cost = stop_loss_fraction + variable_round_trip_cost_fraction;
    if equity_sol <= 0.0 || risk_cost <= 0.0 || minimum_notional_sol <= 0.0 {
        return scaled;
    }
    // Fraction whose risk cap exactly funds the minimum notional.
    let floor_fraction = (minimum_notional_sol * risk_cost
        + fixed_round_trip_cost_sol) / equity_sol;
    if floor_fraction.is_finite() && floor_fraction <= base_risk_fraction {
        scaled.max(floor_fraction).min(base_risk_fraction)
    } else {
        scaled
    }
}

#[cfg(test)]
mod confidence_tests {
    use super::*;
    fn strong() -> ConfidenceInputs {
        ConfidenceInputs { organic_buyers_30s: Some(16),
            unique_buyers_5m: Some(60),
            sell_depth_to_position_ratio: Some(8.0),
            sell_quote_age_ms: Some(0),
            round_trip_cost_fraction: Some(0.0) }
    }
    #[test] fn strong_evidence_full_capital() {
        let c = confidence_sizing(strong());
        assert!((c.score - 1.0).abs() < 1e-12);
        assert!((c.capital_multiplier - 1.0).abs() < 1e-12);
    }
    #[test] fn missing_evidence_minimum_capital_never_above_caps() {
        let c = confidence_sizing(ConfidenceInputs {
            organic_buyers_30s: None, unique_buyers_5m: None,
            sell_depth_to_position_ratio: None, sell_quote_age_ms: None,
            round_trip_cost_fraction: None });
        assert_eq!(c.score, 0.0);
        assert_eq!(c.capital_multiplier, 0.25);
        assert!(c.break_even_gross_move_fraction.is_none());
    }
    #[test] fn bar_level_demand_sizes_below_strong() {
        let mut x = strong();
        x.organic_buyers_30s = Some(8);
        x.unique_buyers_5m = Some(20);
        x.sell_depth_to_position_ratio = Some(2.0);
        x.sell_quote_age_ms = Some(3_000);
        x.round_trip_cost_fraction = Some(0.05);
        let c = confidence_sizing(x);
        assert!(c.capital_multiplier > 0.25 && c.capital_multiplier < 0.75);
        assert_eq!(c.break_even_gross_move_fraction, Some(0.05));
    }
    #[test] fn scaled_risk_never_exceeds_base_and_funds_minimum() {
        // Base cap funds the 0.03 minimum; low confidence must not
        // push the cap below it, high confidence keeps the base.
        let low = confidence_scaled_risk_fraction(
            0.001, 0.25, 10.0, 0.2, 0.025, 0.001, 0.03);
        let cap = (10.0 * low - 0.001) / 0.225;
        assert!(cap >= 0.03 - 1e-12 && low <= 0.001);
        let high = confidence_scaled_risk_fraction(
            0.001, 1.0, 10.0, 0.2, 0.025, 0.001, 0.03);
        assert_eq!(high, 0.001);
    }
}
