//! Screening primitives: deterministic and testable, not predictive or financial advice.
#[derive(Clone, Debug)]
pub struct TokenSnapshot {
 pub age_seconds:u64, pub liquidity_sol:Option<f64>, pub market_cap_sol:Option<f64>,
 pub mint_authority_active:Option<bool>, pub freeze_authority_active:Option<bool>,
 pub top10_holder_pct:Option<f64>, pub creator_rug_rate:Option<f64>,
 pub buy_sell_ratio:Option<f64>, pub volume_5m_sol:Option<f64>, pub volume_1h_sol:Option<f64>, pub source_lag_ms:u64
}
#[derive(Clone,Debug,PartialEq,Eq)]
pub enum RejectReason { StaleEvent,MissingCriticalData,MintAuthorityActive,FreezeAuthorityActive,InsufficientLiquidity,HolderConcentration,CreatorRisk,InvalidMarketData }
#[derive(Clone,Debug)]
pub struct Assessment { pub accepted:bool,pub score:u8,pub reasons:Vec<RejectReason>,pub notes:Vec<&'static str> }

pub fn assess(t:&TokenSnapshot)->Assessment {
 let mut reasons=Vec::new(); let mut notes=Vec::new();
 if t.source_lag_ms>75_000 {reasons.push(RejectReason::StaleEvent);}
 let (Some(liq),Some(cap),Some(mint),Some(freeze),Some(holders),Some(creator))=(t.liquidity_sol,t.market_cap_sol,t.mint_authority_active,t.freeze_authority_active,t.top10_holder_pct,t.creator_rug_rate)
 else {reasons.push(RejectReason::MissingCriticalData);return Assessment{accepted:false,score:0,reasons,notes};};
 if !liq.is_finite()||!cap.is_finite()||!holders.is_finite()||!creator.is_finite()||liq<0.0||cap<=0.0||!(0.0..=100.0).contains(&holders)||!(0.0..=1.0).contains(&creator){reasons.push(RejectReason::InvalidMarketData);}
 if mint {reasons.push(RejectReason::MintAuthorityActive);}
 if freeze {reasons.push(RejectReason::FreezeAuthorityActive);}
 if liq<10.0 {reasons.push(RejectReason::InsufficientLiquidity);}
 if holders>45.0 {reasons.push(RejectReason::HolderConcentration);}
 if creator>0.25 {reasons.push(RejectReason::CreatorRisk);}
 if t.age_seconds<3 {notes.push("Launch extremely recent: price discovery incomplete");}
 if t.buy_sell_ratio.unwrap_or(0.0)>3.0 {notes.push("Buy spike: investigate wash trading and sell-side depth");}
 if t.volume_5m_sol.unwrap_or(0.0)>t.volume_1h_sol.unwrap_or(0.0)*0.8 {notes.push("Recent volume unusually concentrated");}
 let score=if reasons.is_empty(){let mut s=100_i32;if liq<25.0{s-=15;}if holders>30.0{s-=15;}if creator>0.10{s-=20;}if t.source_lag_ms>500{s-=10;}s.clamp(0,100) as u8}else{0};
 Assessment{accepted:reasons.is_empty(),score,reasons,notes}
}

/// Returns SOL position size. Zero means reject. Stop distance, fees and slippage need calibration.
pub fn position_size_sol(equity:f64,risk_fraction:f64,entry:f64,stop:f64,max_position:f64,daily_loss_fraction:f64)->f64{
 let v=[equity,risk_fraction,entry,stop,max_position,daily_loss_fraction];
 if v.iter().any(|x|!x.is_finite())||equity<=0.0||risk_fraction<=0.0||risk_fraction>0.02||entry<=0.0||stop<=0.0||stop>=entry||max_position<=0.0||daily_loss_fraction<0.0||daily_loss_fraction>=0.03{return 0.0;}
 let loss=(entry-stop)/entry;if loss<=0.0{return 0.0;}((equity*risk_fraction)/loss).min(max_position)
}
pub fn ema(v:&[f64],p:usize)->Option<f64>{if p==0||v.len()<p||v.iter().any(|x|!x.is_finite()){return None;}let k=2.0/(p as f64+1.0);let mut e=v[..p].iter().sum::<f64>()/p as f64;for x in &v[p..]{e=x*k+e*(1.0-k);}Some(e)}
pub fn rsi(c:&[f64],p:usize)->Option<f64>{if p==0||c.len()<=p||c.iter().any(|x|!x.is_finite()){return None;}let(mut g,mut l)=(0.0,0.0);for w in c.windows(2).take(p){let d=w[1]-w[0];if d>0.0{g+=d}else{l-=d}}let(mut ag,mut al)=(g/p as f64,l/p as f64);for w in c.windows(2).skip(p){let d=w[1]-w[0];ag=(ag*(p as f64-1.0)+d.max(0.0))/p as f64;al=(al*(p as f64-1.0)+(-d).max(0.0))/p as f64;}if al==0.0{return Some(100.0);}Some(100.0-100.0/(1.0+ag/al))}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Pattern{HigherHighHigherLow,LowerHighLowerLow,Range,InsufficientData}
pub fn market_structure(h:&[f64],l:&[f64])->Pattern{if h.len()<2||l.len()<2{return Pattern::InsufficientData;}let(n,m)=(h.len(),l.len());if h[n-1]>h[n-2]&&l[m-1]>l[m-2]{Pattern::HigherHighHigherLow}else if h[n-1]<h[n-2]&&l[m-1]<l[m-2]{Pattern::LowerHighLowerLow}else{Pattern::Range}}

#[cfg(test)] mod tests{
 use super::*;
 fn good()->TokenSnapshot{TokenSnapshot{age_seconds:90,liquidity_sol:Some(50.0),market_cap_sol:Some(500.0),mint_authority_active:Some(false),freeze_authority_active:Some(false),top10_holder_pct:Some(20.0),creator_rug_rate:Some(0.0),buy_sell_ratio:Some(1.2),volume_5m_sol:Some(10.0),volume_1h_sol:Some(100.0),source_lag_ms:100}}
 #[test]fn rejects_stale_feed(){let mut t=good();t.source_lag_ms=75_001;assert!(assess(&t).reasons.contains(&RejectReason::StaleEvent));}
 #[test]fn rejects_unknown_critical_data(){let mut t=good();t.freeze_authority_active=None;assert_eq!(assess(&t).reasons,vec![RejectReason::MissingCriticalData]);}
 #[test]fn rejects_active_authorities(){let mut t=good();t.mint_authority_active=Some(true);t.freeze_authority_active=Some(true);let a=assess(&t);assert!(a.reasons.contains(&RejectReason::MintAuthorityActive));assert!(a.reasons.contains(&RejectReason::FreezeAuthorityActive));}
 #[test]fn rejects_low_liquidity_and_concentration(){let mut t=good();t.liquidity_sol=Some(2.0);t.top10_holder_pct=Some(80.0);let a=assess(&t);assert!(!a.accepted);assert!(a.reasons.contains(&RejectReason::InsufficientLiquidity));assert!(a.reasons.contains(&RejectReason::HolderConcentration));}
 #[test]fn rejects_creator_risk(){let mut t=good();t.creator_rug_rate=Some(0.4);assert!(assess(&t).reasons.contains(&RejectReason::CreatorRisk));}
 #[test]fn accepts_complete_fixture(){assert!(assess(&good()).accepted);}
 #[test]fn sizes_by_risk_and_caps(){assert!((position_size_sol(10.0,0.01,2.0,1.8,0.4,0.0)-0.4).abs()<1e-9);}
 #[test]fn stops_after_daily_loss_cap(){assert_eq!(position_size_sol(10.0,0.01,2.0,1.8,1.0,0.03),0.0);}
 #[test]fn rejects_excessive_risk(){assert_eq!(position_size_sol(10.0,0.05,2.0,1.8,1.0,0.0),0.0);}
 #[test]fn ema_expected_value(){assert!((ema(&[1.0,2.0,3.0,4.0],3).unwrap()-3.0).abs()<1e-9);}
 #[test]fn rsi_monotonic_rise(){assert_eq!(rsi(&[1.0,2.0,3.0,4.0],3),Some(100.0));}
 #[test]fn detects_uptrend(){assert_eq!(market_structure(&[10.0,12.0],&[7.0,8.0]),Pattern::HigherHighHigherLow);}
 #[test]fn insufficient_pattern_data(){assert_eq!(market_structure(&[1.0],&[1.0]),Pattern::InsufficientData);}
}
pub mod adaptive;
pub mod bootstrap;
pub mod edge_optimizer;
pub mod edge_prior;
pub mod learning_recalibration;
pub mod strategy;
pub mod strategy_input_builder;
pub mod strategy_runtime;
pub mod strategy_lab;
pub mod paper_execution;
pub mod paper_ledger_client;
pub mod paper_snapshot;
pub mod adaptive_lab;
pub mod market;
pub mod launch_features;
pub mod behavior;
pub mod event_replay;
pub mod rugpull;
pub mod collector;
pub mod collector_strategy_input;
pub mod wallet_graph;
pub mod lab;

pub mod indicator_intelligence;

pub mod statistics;
pub mod portfolio_allocator;
pub mod live_risk;


/// Narrow JNI bridge for Android. Missing evidence is represented by NaN / -1 and
/// therefore remains missing in the evaluator; the bridge never invents defaults.
#[cfg(target_os = "android")]
mod android_jni {
    use core::ffi::c_void;
    use crate::{assess, TokenSnapshot};

    fn optional(value: f64) -> Option<f64> {
        if value.is_finite() { Some(value) } else { None }
    }

    fn optional_bool(value: i32) -> Option<bool> {
        match value {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_com_uepceo_pumppilot_NativeEngine_nativeEngineVersion(
        _env: *mut c_void,
        _receiver: *mut c_void,
    ) -> i32 {
        1
    }

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
    pub extern "system" fn Java_com_uepceo_pumppilot_NativeEngine_nativeAssess(
        _env: *mut c_void,
        _receiver: *mut c_void,
        age_seconds: i64,
        liquidity_sol: f64,
        market_cap_sol: f64,
        mint_authority_active: i32,
        freeze_authority_active: i32,
        top10_holder_pct: f64,
        creator_rug_rate: f64,
        buy_sell_ratio: f64,
        volume_5m_sol: f64,
        volume_1h_sol: f64,
        source_lag_ms: i64,
    ) -> i32 {
        let snapshot = TokenSnapshot {
            age_seconds: age_seconds.max(0) as u64,
            liquidity_sol: optional(liquidity_sol),
            market_cap_sol: optional(market_cap_sol),
            mint_authority_active: optional_bool(mint_authority_active),
            freeze_authority_active: optional_bool(freeze_authority_active),
            top10_holder_pct: optional(top10_holder_pct),
            creator_rug_rate: optional(creator_rug_rate),
            buy_sell_ratio: optional(buy_sell_ratio),
            volume_5m_sol: optional(volume_5m_sol),
            volume_1h_sol: optional(volume_1h_sol),
            source_lag_ms: source_lag_ms.max(0) as u64,
        };
        let result = assess(&snapshot);
        ((if result.accepted { 1 } else { 0 }) << 24)
            | ((result.score as i32) << 16)
            | (result.reasons.len().min(0xFFFF) as i32)
    }
}

pub mod cost_model;
pub mod execution_router;

pub mod paper_execution_evidence;

pub mod execution_backend;
pub mod live_execution;

pub mod pump_trade_event;
pub mod curve_mirror;
pub mod sizing_policy;
pub mod exit_engine;
pub mod decision_funnel;
pub mod discounted_bandit;
pub mod change_detector;
pub mod pump_curve_net_quote;
pub mod ftrl_proximal;
pub mod latency;
