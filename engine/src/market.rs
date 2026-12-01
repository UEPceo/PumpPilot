//! OHLCV analysis and cost-aware risk sizing. Signals are context, never guarantees.
#[derive(Clone, Copy, Debug)]
pub struct Candle { pub open:f64, pub high:f64, pub low:f64, pub close:f64, pub volume:f64 }
impl Candle {
    pub fn is_valid(&self)->bool {
        [self.open,self.high,self.low,self.close,self.volume].iter().all(|v|v.is_finite())
        && self.low>0.0 && self.volume>=0.0
        && self.high>=self.open.max(self.close) && self.low<=self.open.min(self.close)
    }
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Pattern { BullishBreakout, BearishBreakdown, BullishPullback, BearishPullback, Range, InsufficientData, InvalidData }

pub fn ema(values:&[f64],period:usize)->Option<f64>{
    if period==0||values.len()<period||values.iter().any(|v|!v.is_finite()){return None;}
    let alpha=2.0/(period as f64+1.0);
    let mut value=values[..period].iter().sum::<f64>()/period as f64;
    for x in &values[period..]{value=alpha*x+(1.0-alpha)*value;}
    Some(value)
}
pub fn rsi(closes:&[f64],period:usize)->Option<f64>{
    if period==0||closes.len()<=period||closes.iter().any(|v|!v.is_finite()){return None;}
    let(mut gains,mut losses)=(0.0,0.0);
    for w in closes.windows(2).take(period){let d=w[1]-w[0];if d>0.0{gains+=d}else{losses-=d}}
    let(mut avg_gain,mut avg_loss)=(gains/period as f64,losses/period as f64);
    for w in closes.windows(2).skip(period){let d=w[1]-w[0];avg_gain=(avg_gain*(period as f64-1.0)+d.max(0.0))/period as f64;avg_loss=(avg_loss*(period as f64-1.0)+(-d).max(0.0))/period as f64;}
    if avg_loss==0.0{return Some(100.0);}
    Some(100.0-100.0/(1.0+avg_gain/avg_loss))
}
pub fn atr_percent(candles:&[Candle],period:usize)->Option<f64>{
    if period==0||candles.len()<=period||candles.iter().any(|c|!c.is_valid()){return None;}
    let start=candles.len()-period;let mut sum=0.0;
    for i in start..candles.len(){let prev=candles[i-1].close;let c=candles[i];sum+=(c.high-c.low).max((c.high-prev).abs()).max((c.low-prev).abs());}
    Some(sum/period as f64/candles.last()?.close*100.0)
}
pub fn volume_ratio(candles:&[Candle],period:usize)->Option<f64>{
    if period==0||candles.len()<=period||candles.iter().any(|c|!c.is_valid()){return None;}
    let prior=&candles[candles.len()-period-1..candles.len()-1];
    let avg=prior.iter().map(|c|c.volume).sum::<f64>()/period as f64;
    if avg<=0.0{return None;}Some(candles.last()?.volume/avg)
}
/// Requires a close outside the prior range and at least 1.5x mean prior volume.
pub fn detect_pattern(candles:&[Candle],lookback:usize)->Pattern{
    if lookback<2||candles.len()<=lookback{return Pattern::InsufficientData;}
    if candles.iter().any(|c|!c.is_valid()){return Pattern::InvalidData;}
    let last=*candles.last().unwrap();
    let prior=&candles[candles.len()-lookback-1..candles.len()-1];
    let resistance=prior.iter().map(|c|c.high).fold(f64::MIN,f64::max);
    let support=prior.iter().map(|c|c.low).fold(f64::MAX,f64::min);
    let avg_volume=prior.iter().map(|c|c.volume).sum::<f64>()/lookback as f64;
    if avg_volume<=0.0{return Pattern::Range;}
    if last.close>resistance&&last.volume>=avg_volume*1.5{return Pattern::BullishBreakout;}
    if last.close<support&&last.volume>=avg_volume*1.5{return Pattern::BearishBreakdown;}
    let closes:Vec<f64>=candles.iter().map(|c|c.close).collect();
    if closes.len()>=8 {
        let fast=ema(&closes,5).unwrap_or(last.close);
        let slow=ema(&closes,8).unwrap_or(last.close);
        if fast>slow&&last.close<fast&&last.close>slow{return Pattern::BullishPullback;}
        if fast<slow&&last.close>fast&&last.close<slow{return Pattern::BearishPullback;}
    }
    Pattern::Range
}
/// Returns SOL size bounded by risk budget, stop distance, costs and remaining exposure.
pub fn position_size_with_costs(equity:f64,risk_fraction:f64,entry:f64,stop:f64,round_trip_cost_fraction:f64,max_position:f64,current_exposure:f64,max_exposure:f64,daily_loss_fraction:f64)->f64{
    let v=[equity,risk_fraction,entry,stop,round_trip_cost_fraction,max_position,current_exposure,max_exposure,daily_loss_fraction];
    if v.iter().any(|x|!x.is_finite())||equity<=0.0||risk_fraction<=0.0||risk_fraction>0.02||entry<=0.0||stop<=0.0||stop>=entry||round_trip_cost_fraction<0.0||round_trip_cost_fraction>=1.0||max_position<=0.0||current_exposure<0.0||max_exposure<=0.0||current_exposure>=max_exposure||daily_loss_fraction<0.0||daily_loss_fraction>=0.03{return 0.0;}
    let loss_fraction=(entry-stop)/entry+round_trip_cost_fraction;
    if loss_fraction<=0.0{return 0.0;}
    ((equity*risk_fraction)/loss_fraction).min(max_position).min(max_exposure-current_exposure)
}

#[cfg(test)]
mod tests{
 use super::*;
 fn candle(close:f64,volume:f64)->Candle{Candle{open:close-0.1,high:close+0.2,low:close-0.2,close,volume}}
 #[test]fn ema_uses_seed_sma_and_smoothing(){assert!((ema(&[1.0,2.0,3.0,4.0],3).unwrap()-3.0).abs()<1e-9);}
 #[test]fn rsi_detects_monotonic_gain(){assert_eq!(rsi(&[1.0,2.0,3.0,4.0],3),Some(100.0));}
 #[test]fn atr_is_positive(){let c=vec![candle(10.0,10.0),candle(10.2,10.0),candle(10.1,10.0)];assert!(atr_percent(&c,2).unwrap()>0.0);}
 #[test]fn breakout_requires_volume_confirmation(){let mut c=vec![candle(10.0,10.0),candle(10.2,10.0),candle(10.1,10.0),candle(10.3,10.0)];c.push(candle(11.0,20.0));assert_eq!(detect_pattern(&c,4),Pattern::BullishBreakout);}
 #[test]fn breakout_without_volume_is_only_range(){let mut c=vec![candle(10.0,10.0),candle(10.2,10.0),candle(10.1,10.0),candle(10.3,10.0)];c.push(candle(11.0,11.0));assert_eq!(detect_pattern(&c,4),Pattern::Range);}
 #[test]fn malformed_ohlcv_is_rejected(){let mut c=vec![candle(10.0,10.0);4];c[2].volume=f64::NAN;assert_eq!(detect_pattern(&c,3),Pattern::InvalidData);}
 #[test]fn sizing_includes_costs_and_exposure_cap(){let q=position_size_with_costs(10.0,0.01,2.0,1.8,0.01,1.0,0.2,0.5,0.0);assert!((q-0.3).abs()<1e-9);}
 #[test]fn daily_loss_limit_blocks_new_risk(){assert_eq!(position_size_with_costs(10.0,0.01,2.0,1.8,0.01,1.0,0.0,1.0,0.03),0.0);}
 #[test]fn rejects_risk_above_two_percent(){assert_eq!(position_size_with_costs(10.0,0.05,2.0,1.8,0.01,1.0,0.0,1.0,0.0),0.0);}
}
