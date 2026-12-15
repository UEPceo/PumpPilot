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
mod tests{
 use super::*;
 fn cfg()->ExitConfig{ExitConfig{hard_stop_fraction:0.20,first_take_profit_fraction:0.35,first_take_profit_close_fraction:0.5,
 final_take_profit_fraction:1.0,trailing_activation_fraction:0.20,trailing_drawdown_fraction:0.15,
 max_hold_seconds:600,minimum_liquidity_ratio:0.70,max_quote_age_ms:2_000}}
 fn obs()->ExitObservation{ExitObservation{entry_price:1.0,current_price:1.0,peak_price:1.0,entry_liquidity:Some(100.0),
 current_liquidity:Some(100.0),held_seconds:10,quote_age_ms:100,creator_sold:false,first_take_profit_already_taken:false}}
 #[test]fn takes_half_at_first_tp(){let mut o=obs();o.current_price=1.36;o.peak_price=1.36;let r=recommend(cfg(),o).unwrap();assert_eq!(r.reason,Some(ExitReason::FirstTakeProfit));assert_eq!(r.close_fraction,0.5);}
 #[test]fn hard_stop_and_stale_quote(){let mut o=obs();o.current_price=0.79;assert_eq!(recommend(cfg(),o).unwrap().reason,Some(ExitReason::HardStop));let mut o=obs();o.quote_age_ms=2_001;assert_eq!(recommend(cfg(),o),Err(ExitError::StaleQuote));}
    #[test]
    fn missing_absolute_liquidity_does_not_trigger_liquidity_floor() {
        let mut observation = obs();
        observation.entry_liquidity = None;
        observation.current_liquidity = None;
        observation.current_price = 0.99;
        assert_eq!(recommend(cfg(), observation).unwrap().reason, None);
    }
 #[test]
 fn first_take_profit_is_not_repeated_after_persisted_flag() {
     let mut observation = obs();
     observation.current_price = 1.40;
     observation.peak_price = 1.40;
     observation.first_take_profit_already_taken = true;
     assert_eq!(recommend(cfg(), observation).unwrap().reason, None);
 }
 #[test]
 fn trailing_stop_uses_persisted_peak_after_activation() {
     let mut observation = obs();
     observation.peak_price = 1.50;
     observation.current_price = 1.27;
     let recommendation = recommend(cfg(), observation).unwrap();
     assert_eq!(recommendation.reason, Some(ExitReason::TrailingStop));
     assert_eq!(recommendation.close_fraction, 1.0);
 }
 #[test]
 fn incomplete_absolute_liquidity_pair_is_unknown_not_a_floor_trigger() {
     let mut observation = obs();
     observation.entry_liquidity = Some(100.0);
     observation.current_liquidity = None;
     observation.current_price = 0.99;
     assert_eq!(recommend(cfg(), observation).unwrap().reason, None);
 }
 #[test]fn creator_sell_exits_all(){let mut o=obs();o.creator_sold=true;assert_eq!(recommend(cfg(),o).unwrap().close_fraction,1.0);}
}
