//! Bounded decision funnel counters for observability; never changes strategy gates.
use std::collections::BTreeMap;
const MAX_BLOCKERS: usize = 128;
#[derive(Clone,Copy,Debug,PartialEq,Eq,PartialOrd,Ord)]
pub enum FunnelStage { Received, EvidenceValidated, StrategyEvaluated, QuoteValidated, RiskBudgetPassed, SizingAccepted, EntryAuthorized, ExitEvaluated, FillPersisted }
#[derive(Clone,Debug,Default,PartialEq,Eq)]
pub struct DecisionFunnel { stages:BTreeMap<FunnelStage,u64>, blockers:BTreeMap<String,u64> }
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
 }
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
  format!("{{\"stages\":{{{}}},\"blockers\":{{{}}},\"unique_blockers\":{}}}",stage_json,blocker_json,self.unique_blockers())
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
 #[test]fn unique_blocker_cardinality_is_bounded(){let mut f=DecisionFunnel::default();for i in 0..(MAX_BLOCKERS+50){f.record_blocker(&format!("reason_{i}"));}assert_eq!(f.unique_blockers(),MAX_BLOCKERS);}
}
