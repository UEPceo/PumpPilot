//! Bounded decision funnel counters for observability; never changes strategy gates.
use std::collections::BTreeMap;
const MAX_BLOCKERS: usize = 128;
#[derive(Clone,Copy,Debug,PartialEq,Eq,PartialOrd,Ord)]
pub enum FunnelStage { Received, EvidenceValidated, StrategyEvaluated, QuoteValidated, RiskBudgetPassed, SizingAccepted, EntryAuthorized, ExitEvaluated, FillPersisted }
#[derive(Clone,Debug,Default,PartialEq,Eq)]
pub struct DecisionFunnel { stages:BTreeMap<FunnelStage,u64>, blockers:BTreeMap<String,u64>, quote_age_buckets:[u64;6], decision_ms_buckets:[u64;6] }
// Audit v2: Quote/Decision histograms were missing, so the share of
// decisions served with quote age <=1.5 s was not calculable.
pub const QUOTE_AGE_BUCKET_BOUNDS_MS:[u64;5]=[500,1000,1500,3000,10000];
pub const DECISION_MS_BUCKET_BOUNDS:[u64;5]=[100,500,1000,3000,10000];
fn bucket(bounds:&[u64;5],value:u64)->usize{bounds.iter().position(|b|value<=*b).unwrap_or(5)}
fn buckets_json(bounds:&[u64;5],counts:&[u64;6])->String{
 let mut parts:Vec<String>=bounds.iter().zip(counts.iter()).map(|(b,c)|format!("\"le_{}\":{}",b,c)).collect();
 parts.push(format!("\"gt_{}\":{}",bounds[4],counts[5]));
 format!("{{{}}}",parts.join(","))
}
impl DecisionFunnel {
 pub fn record_stage(&mut self,stage:FunnelStage){let count=self.stages.entry(stage).or_insert(0); *count=count.saturating_add(1);}
 pub fn record_blocker(&mut self,reason:&str){
   let key=reason.trim();
   if key.is_empty(){return;}
   let key:String=key.chars().take(96).filter(|c|c.is_ascii_alphanumeric()||*c=='_'||*c=='-').collect();
   if !key.is_empty(){if let Some(count)=self.blockers.get_mut(&key){*count=count.saturating_add(1);}else if self.blockers.len()<MAX_BLOCKERS{self.blockers.insert(key,1);}}
 }
 pub fn merge(&mut self,other:&DecisionFunnel){
   for (stage,count) in &other.stages{let e=self.stages.entry(*stage).or_insert(0); *e=e.saturating_add(*count);}
   for (name,count) in &other.blockers{
     if let Some(e)=self.blockers.get_mut(name){*e=e.saturating_add(*count);}
     else if self.blockers.len()<MAX_BLOCKERS{self.blockers.insert(name.clone(),*count);}
   }
   for i in 0..6{self.quote_age_buckets[i]=self.quote_age_buckets[i].saturating_add(other.quote_age_buckets[i]);self.decision_ms_buckets[i]=self.decision_ms_buckets[i].saturating_add(other.decision_ms_buckets[i]);}
 }
 pub fn record_quote_age_ms(&mut self,age_ms:u64){let i=bucket(&QUOTE_AGE_BUCKET_BOUNDS_MS,age_ms);self.quote_age_buckets[i]=self.quote_age_buckets[i].saturating_add(1);}
 pub fn record_decision_ms(&mut self,ms:u64){let i=bucket(&DECISION_MS_BUCKET_BOUNDS,ms);self.decision_ms_buckets[i]=self.decision_ms_buckets[i].saturating_add(1);}
 pub fn quote_age_le_1500(&self)->(u64,u64){(self.quote_age_buckets[..3].iter().sum(),self.quote_age_buckets.iter().sum())}
 pub fn stage_count(&self,stage:FunnelStage)->u64{*self.stages.get(&stage).unwrap_or(&0)}
 pub fn blocker_count(&self,reason:&str)->u64{*self.blockers.get(reason).unwrap_or(&0)}
 pub fn unique_blockers(&self)->usize{self.blockers.len()}
 pub fn snapshot_json(&self)->String{
  let stages=[
   (FunnelStage::Received,"received"),
   (FunnelStage::EvidenceValidated,"evidence_validated"),
   (FunnelStage::StrategyEvaluated,"strategy_evaluated"),
   (FunnelStage::QuoteValidated,"quote_validated"),
   (FunnelStage::RiskBudgetPassed,"risk_budget_passed"),
   (FunnelStage::SizingAccepted,"sizing_accepted"),
   (FunnelStage::EntryAuthorized,"entry_authorized"),
   (FunnelStage::ExitEvaluated,"exit_evaluated"),
   (FunnelStage::FillPersisted,"fill_persisted"),
  ];
  let stage_json=stages.iter().map(|(stage,name)|format!("\"{}\":{}",name,self.stage_count(*stage))).collect::<Vec<_>>().join(",");
  let blocker_json=self.blockers.iter().map(|(name,count)|format!("\"{}\":{}",name,count)).collect::<Vec<_>>().join(",");
  let (le1500,total)=self.quote_age_le_1500();
  let pct=if total>0{format!("{:.2}",100.0*le1500 as f64/total as f64)}else{"null".to_string()};
  format!("{{\"stages\":{{{}}},\"blockers\":{{{}}},\"unique_blockers\":{},\"quote_age_ms_histogram\":{},\"decision_ms_histogram\":{},\"pct_quote_age_le_1500ms\":{}}}",stage_json,blocker_json,self.unique_blockers(),buckets_json(&QUOTE_AGE_BUCKET_BOUNDS_MS,&self.quote_age_buckets),buckets_json(&DECISION_MS_BUCKET_BOUNDS,&self.decision_ms_buckets),pct)
 }
}
#[cfg(test)]mod tests{
 use super::*;
 #[test]fn counts_stages_and_sanitized_blockers(){let mut f=DecisionFunnel::default();f.record_stage(FunnelStage::Received);f.record_stage(FunnelStage::Received);f.record_blocker("missing_quote_age");f.record_blocker("missing_quote_age");f.record_blocker("");assert_eq!(f.stage_count(FunnelStage::Received),2);assert_eq!(f.blocker_count("missing_quote_age"),2);assert_eq!(f.unique_blockers(),1);}
 #[test]fn merge_aggregates_cycle_funnel(){let mut a=DecisionFunnel::default();a.record_stage(FunnelStage::Received);a.record_blocker("missing_quote_age");let mut b=DecisionFunnel::default();b.record_stage(FunnelStage::Received);b.record_stage(FunnelStage::StrategyEvaluated);b.record_blocker("missing_quote_age");a.merge(&b);assert_eq!(a.stage_count(FunnelStage::Received),2);assert_eq!(a.stage_count(FunnelStage::StrategyEvaluated),1);assert_eq!(a.blocker_count("missing_quote_age"),2);}
 #[test]fn snapshot_json_is_deterministic_and_keeps_unreached_stages_zero(){let mut f=DecisionFunnel::default();f.record_stage(FunnelStage::Received);f.record_blocker("missing_quote_age");let json=f.snapshot_json();assert!(json.contains("\"received\":1"));assert!(json.contains("\"sizing_accepted\":0"));assert!(json.contains("\"missing_quote_age\":1"));}
}

#[cfg(test)]mod bounded_tests{
 use super::*;
 #[test]fn quote_age_and_decision_histograms(){let mut f=DecisionFunnel::default();f.record_quote_age_ms(400);f.record_quote_age_ms(1500);f.record_quote_age_ms(9000);f.record_decision_ms(50);f.record_decision_ms(20000);assert_eq!(f.quote_age_le_1500(),(2,3));let json=f.snapshot_json();assert!(json.contains("\"pct_quote_age_le_1500ms\":66.67"));assert!(json.contains("\"le_1500\":1"));let mut g=DecisionFunnel::default();g.merge(&f);assert_eq!(g.quote_age_le_1500(),(2,3));}
 #[test]fn unique_blocker_cardinality_is_bounded(){let mut f=DecisionFunnel::default();for i in 0..(MAX_BLOCKERS+50){f.record_blocker(&format!("reason_{i}"));}assert_eq!(f.unique_blockers(),MAX_BLOCKERS);}
}
