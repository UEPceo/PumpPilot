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
    pub variable_round_trip_cost_fraction: f64,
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
    pub reject: Option<SizingReject>,
}
impl SizingResult {
    fn reject(reason: SizingReject, break_even: f64, net_edge: f64) -> Self {
        Self { allowed:false, notional_sol:0.0, break_even_gross_edge_fraction:break_even,
            expected_net_edge_fraction:net_edge, estimated_net_edge_sol:0.0, reject:Some(reason) }
    }
}
pub fn size(input: SizingInput) -> SizingResult {
    let v=[input.equity_sol,input.risk_fraction,input.stop_loss_fraction,input.gross_edge_fraction,
        input.variable_round_trip_cost_fraction,input.fixed_round_trip_cost_sol,
        input.uncertainty_buffer_fraction,input.max_position_sol,input.minimum_notional_sol];
    if v.iter().any(|x| !x.is_finite()) || input.equity_sol<=0.0 || input.risk_fraction<=0.0
        || input.risk_fraction>0.02 || input.stop_loss_fraction<=0.0 || input.stop_loss_fraction>=1.0
        || input.gross_edge_fraction<0.0 || input.variable_round_trip_cost_fraction<0.0
        || input.fixed_round_trip_cost_sol<0.0 || input.uncertainty_buffer_fraction<0.0
        || input.max_position_sol<=0.0 || input.minimum_notional_sol<=0.0 {
        return SizingResult::reject(SizingReject::InvalidInput, f64::INFINITY, f64::NEG_INFINITY);
    }
    let hurdle=input.variable_round_trip_cost_fraction+input.uncertainty_buffer_fraction;
    let net_edge=input.gross_edge_fraction-hurdle;
    if net_edge<=0.0 {
        return SizingResult::reject(SizingReject::NoPositiveNetEdge,hurdle,f64::NEG_INFINITY);
    }
    let break_even= hurdle + input.fixed_round_trip_cost_sol/input.minimum_notional_sol;
    if input.gross_edge_fraction<=break_even {
        return SizingResult::reject(SizingReject::FixedCostsNotViable,break_even,net_edge);
    }
    let risk_budget=input.equity_sol*input.risk_fraction;
    let risk_cap=risk_budget/input.stop_loss_fraction;
    if !risk_cap.is_finite() || risk_cap<=0.0 {
        return SizingResult::reject(SizingReject::RiskBudgetZero,break_even,net_edge);
    }
    let notional=risk_cap.min(input.max_position_sol).min(input.equity_sol);
    if notional<input.minimum_notional_sol {
        return SizingResult::reject(SizingReject::BelowMinimumNotional,break_even,net_edge);
    }
    let net_sol=notional*net_edge-input.fixed_round_trip_cost_sol;
    if !net_sol.is_finite() || net_sol<=0.0 {
        return SizingResult::reject(SizingReject::FixedCostsNotViable,break_even,net_edge);
    }
    SizingResult { allowed:true,notional_sol:notional,break_even_gross_edge_fraction:break_even,
        expected_net_edge_fraction:net_edge,estimated_net_edge_sol:net_sol,reject:None }
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ResearchSizingInput {
    pub equity_sol: f64,
    pub risk_fraction: f64,
    pub stop_loss_fraction: f64,
    pub max_position_sol: f64,
    pub minimum_notional_sol: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ResearchSizingResult {
    pub allowed: bool,
    pub notional_sol: f64,
    pub risk_cap_sol: f64,
    pub reject: Option<SizingReject>,
}

pub fn size_research_only(input: ResearchSizingInput) -> ResearchSizingResult {
    let values = [
        input.equity_sol, input.risk_fraction, input.stop_loss_fraction,
        input.max_position_sol, input.minimum_notional_sol,
    ];
    if values.iter().any(|value| !value.is_finite())
        || input.equity_sol <= 0.0
        || input.risk_fraction <= 0.0
        || input.risk_fraction > 0.001
        || input.stop_loss_fraction <= 0.0
        || input.stop_loss_fraction >= 1.0
        || input.max_position_sol <= 0.0
        || input.minimum_notional_sol <= 0.0
    {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol: 0.0,
            reject: Some(SizingReject::InvalidInput),
        };
    }
    let risk_cap_sol = input.equity_sol * input.risk_fraction / input.stop_loss_fraction;
    if !risk_cap_sol.is_finite() || risk_cap_sol <= 0.0 {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol: 0.0,
            reject: Some(SizingReject::RiskBudgetZero),
        };
    }
    let notional_sol = risk_cap_sol.min(input.max_position_sol).min(input.equity_sol);
    if notional_sol < input.minimum_notional_sol {
        return ResearchSizingResult {
            allowed: false, notional_sol: 0.0, risk_cap_sol,
            reject: Some(SizingReject::BelowMinimumNotional),
        };
    }
    ResearchSizingResult { allowed: true, notional_sol, risk_cap_sol, reject: None }
}

#[cfg(test)]
mod tests {
 use super::*;
 fn good()->SizingInput { SizingInput { equity_sol:10.0,risk_fraction:0.01,stop_loss_fraction:0.2,
 gross_edge_fraction:0.08,variable_round_trip_cost_fraction:0.025,fixed_round_trip_cost_sol:0.001,
 uncertainty_buffer_fraction:0.01,max_position_sol:1.0,minimum_notional_sol:0.1 } }
 #[test] fn sizes_after_variable_and_fixed_costs(){let r=size(good());assert!(r.allowed);assert!(r.notional_sol>=0.1);assert!(r.estimated_net_edge_sol>0.0);}
 #[test] fn rejects_edge_below_all_in_hurdle(){let mut x=good();x.gross_edge_fraction=0.03;assert_eq!(size(x).reject,Some(SizingReject::NoPositiveNetEdge));}
 #[test] fn rejects_fixed_cost_dominated_dust(){let mut x=good();x.gross_edge_fraction=0.045; x.fixed_round_trip_cost_sol=0.01;assert_eq!(size(x).reject,Some(SizingReject::FixedCostsNotViable));}
 #[test] fn rejects_nonfinite_and_excessive_risk(){let mut x=good();x.equity_sol=f64::NAN;assert_eq!(size(x).reject,Some(SizingReject::InvalidInput));let mut x=good();x.risk_fraction=0.03;assert_eq!(size(x).reject,Some(SizingReject::InvalidInput));}
 #[test] fn research_sizing_allows_bounded_exploration_without_fabricating_edge(){let r=size_research_only(ResearchSizingInput{equity_sol:10.0,risk_fraction:0.001,stop_loss_fraction:0.2,max_position_sol:1.0,minimum_notional_sol:0.01});assert!(r.allowed);assert!((r.notional_sol-0.05).abs()<1e-12);assert_eq!(r.reject,None);}
 #[test] fn research_sizing_rejects_dust_below_exact_quote_minimum(){let r=size_research_only(ResearchSizingInput{equity_sol:10.0,risk_fraction:0.001,stop_loss_fraction:0.2,max_position_sol:1.0,minimum_notional_sol:0.1});assert!(!r.allowed);assert_eq!(r.reject,Some(SizingReject::BelowMinimumNotional));}
 #[test] fn research_sizing_rejects_risk_above_point_one_percent(){let r=size_research_only(ResearchSizingInput{equity_sol:100.0,risk_fraction:0.0011,stop_loss_fraction:0.2,max_position_sol:1.0,minimum_notional_sol:0.01});assert!(!r.allowed);assert_eq!(r.reject,Some(SizingReject::InvalidInput));}
}
