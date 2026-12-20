//! Event-driven PAPER exit recommendations. This module never executes or records fills.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExitReason { HardStop, FirstTakeProfit, FinalTakeProfit, TrailingStop, TimeStop, CreatorSell, LiquidityFloor }
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExitConfig {
    pub hard_stop_fraction: f64,
    pub first_take_profit_fraction: f64,
    pub first_take_profit_close_fraction: f64,
    pub final_take_profit_fraction: f64,
    pub trailing_activation_fraction: f64,
    pub trailing_drawdown_fraction: f64,
    pub max_hold_seconds: u64,
    pub minimum_liquidity_ratio: f64,
    pub max_quote_age_ms: u64,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExitObservation {
    pub entry_price: f64,
    pub current_price: f64,
    pub peak_price: f64,
    pub entry_liquidity: Option<f64>,
    pub current_liquidity: Option<f64>,
    pub held_seconds: u64,
    pub quote_age_ms: u64,
    pub creator_sold: bool,
    pub first_take_profit_already_taken: bool,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExitRecommendation {
    pub reason: Option<ExitReason>,
    pub close_fraction: f64,
    pub quote_required: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExitError { InvalidConfig, InvalidObservation, StaleQuote }
impl ExitConfig {
    pub fn validate(self)->Result<Self,ExitError>{
        let v=[self.hard_stop_fraction,self.first_take_profit_fraction,self.first_take_profit_close_fraction,
            self.final_take_profit_fraction,self.trailing_activation_fraction,self.trailing_drawdown_fraction,
            self.minimum_liquidity_ratio];
        if v.iter().any(|x|!x.is_finite()) || self.hard_stop_fraction<=0.0 || self.hard_stop_fraction>=1.0
            || self.first_take_profit_fraction<=0.0 || self.first_take_profit_close_fraction<=0.0
            || self.first_take_profit_close_fraction>=1.0 || self.final_take_profit_fraction<=self.first_take_profit_fraction
            || self.trailing_activation_fraction<=0.0 || self.trailing_drawdown_fraction<=0.0
            || self.trailing_drawdown_fraction>=1.0 || self.max_hold_seconds==0
            || self.minimum_liquidity_ratio<=0.0 || self.minimum_liquidity_ratio>1.0 || self.max_quote_age_ms==0 {
            return Err(ExitError::InvalidConfig);
        } Ok(self)
    }
}
pub fn recommend(config:ExitConfig, o:ExitObservation)->Result<ExitRecommendation,ExitError>{
    let c=config.validate()?;
    let v=[o.entry_price,o.current_price,o.peak_price];
    if v.iter().any(|x|!x.is_finite()) || o.entry_price<=0.0 || o.current_price<=0.0
        || o.peak_price<o.current_price || o.peak_price<o.entry_price
        || o.entry_liquidity.map(|x| !x.is_finite() || x <= 0.0).unwrap_or(false)
        || o.current_liquidity.map(|x| !x.is_finite() || x < 0.0).unwrap_or(false) {
        return Err(ExitError::InvalidObservation);
    }
    if o.quote_age_ms>c.max_quote_age_ms { return Err(ExitError::StaleQuote); }
    let pnl=o.current_price/o.entry_price-1.0;
    let rec=|reason,close_fraction|ExitRecommendation{reason:Some(reason),close_fraction,quote_required:true};
    if o.creator_sold { return Ok(rec(ExitReason::CreatorSell,1.0)); }
    if let (Some(entry_liquidity), Some(current_liquidity)) = (o.entry_liquidity, o.current_liquidity) {
        if current_liquidity / entry_liquidity < c.minimum_liquidity_ratio { return Ok(rec(ExitReason::LiquidityFloor,1.0)); }
    }
    if pnl<=-c.hard_stop_fraction { return Ok(rec(ExitReason::HardStop,1.0)); }
    if o.held_seconds>=c.max_hold_seconds { return Ok(rec(ExitReason::TimeStop,1.0)); }
    if pnl>=c.final_take_profit_fraction { return Ok(rec(ExitReason::FinalTakeProfit,1.0)); }
    if !o.first_take_profit_already_taken && pnl>=c.first_take_profit_fraction {
        return Ok(rec(ExitReason::FirstTakeProfit,c.first_take_profit_close_fraction));
    }
    let peak_gain=o.peak_price/o.entry_price-1.0;
    let drawdown=1.0-o.current_price/o.peak_price;
    if peak_gain>=c.trailing_activation_fraction && drawdown>=c.trailing_drawdown_fraction {
        return Ok(rec(ExitReason::TrailingStop,1.0));
    }
    Ok(ExitRecommendation{reason:None,close_fraction:0.0,quote_required:false})
}
#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> ExitConfig {
        ExitConfig {
            hard_stop_fraction: 0.20,
            first_take_profit_fraction: 0.35,
            first_take_profit_close_fraction: 0.50,
            final_take_profit_fraction: 1.00,
            trailing_activation_fraction: 0.20,
            trailing_drawdown_fraction: 0.15,
            max_hold_seconds: 600,
            minimum_liquidity_ratio: 0.70,
            max_quote_age_ms: 2_000,
        }
    }

    fn observation() -> ExitObservation {
        ExitObservation {
            entry_price: 1.0,
            current_price: 1.0,
            peak_price: 1.0,
            entry_liquidity: Some(100.0),
            current_liquidity: Some(100.0),
            held_seconds: 10,
            quote_age_ms: 100,
            creator_sold: false,
            first_take_profit_already_taken: false,
        }
    }

    fn reason(value: Result<ExitRecommendation, ExitError>) -> Option<ExitReason> {
        value.expect("valid observation").reason
    }

    #[test]
    fn first_take_profit_recommends_half_but_does_not_claim_a_fill() {
        let mut value = observation();
        value.current_price = 1.36;
        value.peak_price = 1.36;
        let recommendation = recommend(config(), value).unwrap();
        assert_eq!(recommendation.reason, Some(ExitReason::FirstTakeProfit));
        assert_eq!(recommendation.close_fraction, 0.5);
        assert!(recommendation.quote_required);
    }

    #[test]
    fn persisted_first_take_profit_flag_prevents_repeating_partial_take() {
        let mut value = observation();
        value.current_price = 1.40;
        value.peak_price = 1.40;
        value.first_take_profit_already_taken = true;
        assert_eq!(reason(recommend(config(), value)), None);
    }

    #[test]
    fn hard_stop_and_stale_quote_are_distinct() {
        let mut value = observation();
        value.current_price = 0.79;
        assert_eq!(reason(recommend(config(), value)), Some(ExitReason::HardStop));
        value.quote_age_ms = 2_001;
        assert_eq!(recommend(config(), value), Err(ExitError::StaleQuote));
    }

    #[test]
    fn stale_quote_blocks_even_creator_sell_recommendation() {
        let mut value = observation();
        value.creator_sold = true;
        value.quote_age_ms = config().max_quote_age_ms + 1;
        assert_eq!(recommend(config(), value), Err(ExitError::StaleQuote));
    }

    #[test]
    fn creator_sell_has_priority_over_price_and_liquidity_rules() {
        let mut value = observation();
        value.creator_sold = true;
        value.current_price = 0.50;
        value.current_liquidity = Some(0.0);
        assert_eq!(reason(recommend(config(), value)), Some(ExitReason::CreatorSell));
    }

    #[test]
    fn liquidity_floor_triggers_only_below_threshold() {
        let mut value = observation();
        value.current_liquidity = Some(69.999);
        assert_eq!(reason(recommend(config(), value)), Some(ExitReason::LiquidityFloor));
        value.current_liquidity = Some(70.0);
        assert_eq!(reason(recommend(config(), value)), None);
    }

    #[test]
    fn zero_current_liquidity_is_real_evidence_of_floor_breach() {
        let mut value = observation();
        value.current_liquidity = Some(0.0);
        assert_eq!(reason(recommend(config(), value)), Some(ExitReason::LiquidityFloor));
    }

    #[test]
    fn missing_or_one_sided_liquidity_is_unknown_not_a_floor_breach() {
        let mut value = observation();
        value.entry_liquidity = None;
        value.current_liquidity = None;
        assert_eq!(reason(recommend(config(), value)), None);
        value.entry_liquidity = Some(100.0);
        value.current_liquidity = None;
        assert_eq!(reason(recommend(config(), value)), None);
        value.entry_liquidity = None;
        value.current_liquidity = Some(0.0);
        assert_eq!(reason(recommend(config(), value)), None);
    }

    #[test]
    fn trailing_stop_uses_persisted_peak_after_activation() {
        let mut value = observation();
        value.peak_price = 1.50;
        value.current_price = 1.27;
        assert_eq!(reason(recommend(config(), value)), Some(ExitReason::TrailingStop));
    }

    #[test]
    fn time_stop_triggers_at_exact_hold_boundary() {
        let mut value = observation();
        value.held_seconds = config().max_hold_seconds;
        assert_eq!(reason(recommend(config(), value)), Some(ExitReason::TimeStop));
    }

    #[test]
    fn final_take_profit_precedes_partial_take_profit() {
        let mut value = observation();
        value.current_price = 2.0;
        value.peak_price = 2.0;
        assert_eq!(reason(recommend(config(), value)), Some(ExitReason::FinalTakeProfit));
    }

    #[test]
    fn invalid_config_and_non_finite_observations_fail_closed() {
        let mut invalid_config = config();
        invalid_config.minimum_liquidity_ratio = f64::NAN;
        assert_eq!(recommend(invalid_config, observation()), Err(ExitError::InvalidConfig));
        let mut value = observation();
        value.current_price = f64::INFINITY;
        assert_eq!(recommend(config(), value), Err(ExitError::InvalidObservation));
    }

    #[test]
    fn invalid_liquidity_values_fail_closed() {
        let mut value = observation();
        value.entry_liquidity = Some(0.0);
        assert_eq!(recommend(config(), value), Err(ExitError::InvalidObservation));
        value = observation();
        value.current_liquidity = Some(f64::NAN);
        assert_eq!(recommend(config(), value), Err(ExitError::InvalidObservation));
    }

    #[test]
    fn no_exit_returns_no_quote_requirement() {
        let recommendation = recommend(config(), observation()).unwrap();
        assert_eq!(recommendation.reason, None);
        assert_eq!(recommendation.close_fraction, 0.0);
        assert!(!recommendation.quote_required);
    }
}
