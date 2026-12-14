//! Page-Hinkley-style detector for deteriorating realized net returns.
//! Feed only reconciled, closed outcomes; an alarm is a risk signal, not an execution command.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DriftConfig { pub delta:f64, pub threshold:f64, pub minimum_samples:u64 }
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DriftSnapshot { pub samples:u64, pub reference_mean:f64, pub cumulative:f64, pub minimum_cumulative:f64, pub alarm:bool }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriftError { InvalidConfig, Unreconciled, InvalidReturn, Duplicate, TimeRegression }
pub struct BucketDriftMonitor { config:DriftConfig, samples:u64, mean:f64, cumulative:f64, minimum_cumulative:f64, alarm:bool, seen_positions:std::collections::HashSet<String> }
impl BucketDriftMonitor {
 pub fn new(config:DriftConfig)->Result<Self,DriftError>{
  if !config.delta.is_finite()||!config.threshold.is_finite()||config.delta<0.0||config.threshold<=0.0||config.minimum_samples<2{return Err(DriftError::InvalidConfig);}
  Ok(Self{config,samples:0,mean:0.0,cumulative:0.0,minimum_cumulative:0.0,alarm:false,seen_positions:std::collections::HashSet::new()})
 }
 pub fn observe(&mut self,position_id:&str,net_return:f64,reconciled:bool)->Result<DriftSnapshot,DriftError>{
  if !reconciled{return Err(DriftError::Unreconciled);}
  if position_id.trim().is_empty()||!net_return.is_finite()||!(-1.0..=10.0).contains(&net_return){return Err(DriftError::InvalidReturn);}
  if self.seen_positions.contains(position_id){return Err(DriftError::Duplicate);}
  self.samples+=1;
  if self.samples==1{self.mean=net_return;}else{
   let prior=self.mean;
   self.cumulative+=net_return-prior+self.config.delta;
   self.minimum_cumulative=self.minimum_cumulative.min(self.cumulative);
   self.mean+= (net_return-self.mean)/(self.samples as f64);
   if self.samples>=self.config.minimum_samples && self.minimum_cumulative-self.cumulative>self.config.threshold {self.alarm=true;}
  }
  self.seen_positions.insert(position_id.to_string());
  Ok(self.snapshot())
 }
 pub fn snapshot(&self)->DriftSnapshot{DriftSnapshot{samples:self.samples,reference_mean:self.mean,cumulative:self.cumulative,minimum_cumulative:self.minimum_cumulative,alarm:self.alarm}}
}
#[cfg(test)]mod tests{
 use super::*;
 #[test]fn refuses_unreconciled_and_duplicate(){let mut d=BucketDriftMonitor::new(DriftConfig{delta:0.005,threshold:0.5,minimum_samples:3}).unwrap();assert_eq!(d.observe("p1",0.1,false),Err(DriftError::Unreconciled));d.observe("p1",0.1,true).unwrap();assert_eq!(d.observe("p1",0.1,true),Err(DriftError::Duplicate));}
 #[test]fn detects_sustained_net_edge_degradation(){let mut d=BucketDriftMonitor::new(DriftConfig{delta:0.005,threshold:0.10,minimum_samples:5}).unwrap();for i in 0..5{d.observe(&format!("good{i}"),0.05,true).unwrap();}for i in 0..20{d.observe(&format!("bad{i}"),-0.10,true).unwrap();}assert!(d.snapshot().alarm);}
}
