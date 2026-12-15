//! FTRL-Proximal logistic win-probability learner.
//! It is prequential and may consume only reconciled closed outcomes with entry-time features.
//! Its probability is an auxiliary research signal, never an execution or readiness gate.
use std::collections::{HashMap, HashSet};

const SNAPSHOT_VERSION:u32=1;
const MAX_FEATURES_PER_OUTCOME:usize=256;

#[derive(Clone,Copy,Debug,PartialEq)]
pub struct FtrlConfig { pub alpha:f64, pub beta:f64, pub l1:f64, pub l2:f64, pub max_features:usize, pub max_seen_positions:usize }
impl FtrlConfig {
 pub fn validate(self)->Result<Self,FtrlError>{
  let values=[self.alpha,self.beta,self.l1,self.l2];
  if values.iter().any(|v|!v.is_finite()||*v>100.0)||self.alpha<=0.0||self.beta<0.0||self.l1<0.0||self.l2<0.0
   ||self.max_features==0||self.max_seen_positions==0{return Err(FtrlError::InvalidConfig);}
  Ok(self)
 }
}
#[derive(Clone,Copy,Debug,PartialEq)]
pub struct FtrlFeature { pub hash:u64, pub value:f64, pub observed_at_ms:u64 }
#[derive(Clone,Debug,PartialEq)]
pub struct FtrlOutcome {
 pub position_id:String, pub opened_at_ms:u64, pub closed_at_ms:u64,
 pub net_return_fraction:f64, pub reconciled:bool, pub entry_features:Vec<FtrlFeature>,
}
#[derive(Clone,Copy,Debug,PartialEq)]
pub struct FtrlObservation { pub predicted_win_probability:f64, pub realized_win:bool, pub prequential_log_loss:f64, pub samples:u64 }
#[derive(Clone,Copy,Debug,PartialEq)]
pub struct FtrlWeightSnapshot { pub feature_hash:u64, pub z:f64, pub n:f64 }
#[derive(Clone,Debug,PartialEq)]
pub struct FtrlSnapshot {
 pub version:u32, pub config:FtrlConfig, pub weights:Vec<FtrlWeightSnapshot>,
 pub seen_position_ids:Vec<String>, pub samples:u64, pub prequential_log_loss_sum:f64,
 pub baseline_log_loss_sum:f64,
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum FtrlError { InvalidConfig, Unreconciled, InvalidOutcome, FutureFeature, FutureOutcome,
 DuplicatePosition, Capacity, SnapshotVersionUnsupported, SnapshotInvalid }
#[derive(Clone,Copy,Debug,Default)]
struct Weight { z:f64, n:f64 }
#[derive(Clone, Debug)]
pub struct FtrlProximal {
 config:FtrlConfig, weights:HashMap<u64,Weight>, seen:HashSet<String>,
 samples:u64, prequential_log_loss_sum:f64, baseline_log_loss_sum:f64,
}
impl FtrlProximal {
 pub fn new(config:FtrlConfig)->Result<Self,FtrlError>{
  let config=config.validate()?;
  Ok(Self{config,weights:HashMap::new(),seen:HashSet::new(),samples:0,
   prequential_log_loss_sum:0.0,baseline_log_loss_sum:0.0})
 }
 fn weight(&self,state:Weight)->f64{
  if state.z.abs()<=self.config.l1{return 0.0;}
  let sign=if state.z<0.0{-1.0}else{1.0};
  -(state.z-sign*self.config.l1)/((self.config.beta+state.n.sqrt())/self.config.alpha+self.config.l2)
 }
 fn predict_probability(&self,features:&[FtrlFeature])->Result<f64,FtrlError>{
  let mut score=0.0f64;
  for feature in features{
   let contribution=self.weight(*self.weights.get(&feature.hash).unwrap_or(&Weight::default()))*feature.value;
   if !contribution.is_finite(){return Err(FtrlError::InvalidOutcome);}
   score=(score+contribution).clamp(-35.0,35.0);
  }
  Ok(1.0/(1.0+(-score).exp()))
 }
 pub fn observe(&mut self,outcome:FtrlOutcome,now_ms:u64)->Result<FtrlObservation,FtrlError>{
  if !outcome.reconciled{return Err(FtrlError::Unreconciled);}
  if outcome.position_id.trim().is_empty()||!outcome.net_return_fraction.is_finite()
   ||!(-1.0..=10.0).contains(&outcome.net_return_fraction)||outcome.closed_at_ms<outcome.opened_at_ms
   ||outcome.closed_at_ms>now_ms||outcome.entry_features.is_empty()
   ||outcome.entry_features.len()>MAX_FEATURES_PER_OUTCOME{return Err(FtrlError::InvalidOutcome);}
  if self.seen.contains(&outcome.position_id){return Err(FtrlError::DuplicatePosition);}
  let mut event_hashes=HashSet::new();
  for feature in &outcome.entry_features{
   if !feature.value.is_finite()||feature.value.abs()>10.0{return Err(FtrlError::InvalidOutcome);}
   if feature.observed_at_ms>outcome.opened_at_ms{return Err(FtrlError::FutureFeature);}
   if !event_hashes.insert(feature.hash){return Err(FtrlError::InvalidOutcome);}
  }
  let new_features=event_hashes.iter().filter(|h|!self.weights.contains_key(*h)).count();
  if self.weights.len().saturating_add(new_features)>self.config.max_features
   ||self.seen.len()>=self.config.max_seen_positions{return Err(FtrlError::Capacity);}
  let p=self.predict_probability(&outcome.entry_features)?.clamp(1e-12,1.0-1e-12);
  let y=outcome.net_return_fraction>0.0;
  let target=if y{1.0}else{0.0};
  let loss=-(if y{p.ln()}else{(1.0-p).ln()});
  let baseline=std::f64::consts::LN_2;
  let mut updates=Vec::with_capacity(outcome.entry_features.len());
  for feature in &outcome.entry_features{
   let old=*self.weights.get(&feature.hash).unwrap_or(&Weight::default());
   let w=self.weight(old);
   let g=(p-target)*feature.value;
   let sigma=((old.n+g*g).sqrt()-old.n.sqrt())/self.config.alpha;
   let next=Weight{z:old.z+g-sigma*w,n:old.n+g*g};
   if !next.z.is_finite()||!next.n.is_finite(){return Err(FtrlError::InvalidOutcome);}
   updates.push((feature.hash,next));
  }
  for (hash,weight) in updates{self.weights.insert(hash,weight);}
  self.seen.insert(outcome.position_id);
  self.samples=self.samples.saturating_add(1);
  self.prequential_log_loss_sum+=loss;
  self.baseline_log_loss_sum+=baseline;
  Ok(FtrlObservation{predicted_win_probability:p,realized_win:y,prequential_log_loss:loss,samples:self.samples})
 }
 pub fn snapshot(&self)->FtrlSnapshot{
  let mut weights:Vec<_>=self.weights.iter().map(|(h,w)|FtrlWeightSnapshot{feature_hash:*h,z:w.z,n:w.n}).collect();
  weights.sort_by_key(|w|w.feature_hash);
  let mut seen_position_ids:Vec<_>=self.seen.iter().cloned().collect();seen_position_ids.sort();
  FtrlSnapshot{version:SNAPSHOT_VERSION,config:self.config,weights,seen_position_ids,samples:self.samples,
   prequential_log_loss_sum:self.prequential_log_loss_sum,baseline_log_loss_sum:self.baseline_log_loss_sum}
 }
 pub fn restore(snapshot:FtrlSnapshot)->Result<Self,FtrlError>{
  if snapshot.version!=SNAPSHOT_VERSION{return Err(FtrlError::SnapshotVersionUnsupported);}
  let config=snapshot.config.validate().map_err(|_|FtrlError::SnapshotInvalid)?;
  if snapshot.weights.len()>config.max_features||snapshot.seen_position_ids.len()>config.max_seen_positions
   ||snapshot.samples as usize!=snapshot.seen_position_ids.len()
   ||!snapshot.prequential_log_loss_sum.is_finite()||snapshot.prequential_log_loss_sum<0.0
   ||!snapshot.baseline_log_loss_sum.is_finite()||snapshot.baseline_log_loss_sum<0.0 {
   return Err(FtrlError::SnapshotInvalid);
  }
  let mut weights=HashMap::new();
  for row in snapshot.weights{
   if !row.z.is_finite()||!row.n.is_finite()||row.n<0.0||weights.contains_key(&row.feature_hash){
    return Err(FtrlError::SnapshotInvalid);
   }
   weights.insert(row.feature_hash,Weight{z:row.z,n:row.n});
  }
  let mut seen=HashSet::new();
  for id in snapshot.seen_position_ids{
   if id.trim().is_empty()||!seen.insert(id){return Err(FtrlError::SnapshotInvalid);}
  }
  Ok(Self{config,weights,seen,samples:snapshot.samples,prequential_log_loss_sum:snapshot.prequential_log_loss_sum,
   baseline_log_loss_sum:snapshot.baseline_log_loss_sum})
 }
 pub fn sample_count(&self)->u64{self.samples}
 pub fn mean_prequential_log_loss(&self)->Option<f64>{if self.samples==0{None}else{Some(self.prequential_log_loss_sum/self.samples as f64)}}
 pub fn mean_baseline_log_loss(&self)->Option<f64>{if self.samples==0{None}else{Some(self.baseline_log_loss_sum/self.samples as f64)}}
 pub fn feature_count(&self)->usize{self.weights.len()}
}
/// Stable FNV-1a feature hash; callers must supply only entry-time feature names.
pub fn hash_feature(name:&str)->u64{
 let mut hash=0xcbf29ce484222325u64;
 for byte in name.as_bytes(){hash^=*byte as u64;hash=hash.wrapping_mul(0x100000001b3);}
 hash
}
#[cfg(test)]mod tests{
 use super::*;
 fn config()->FtrlConfig{FtrlConfig{alpha:0.1,beta:1.0,l1:0.0,l2:1.0,max_features:32,max_seen_positions:100}}
 fn outcome(id:&str,ret:f64)->FtrlOutcome{FtrlOutcome{position_id:id.into(),opened_at_ms:100,closed_at_ms:200,net_return_fraction:ret,reconciled:true,
 entry_features:vec![FtrlFeature{hash:hash_feature("early_buy_pressure"),value:1.0,observed_at_ms:90},
 FtrlFeature{hash:hash_feature("unique_buyers_3s"),value:0.5,observed_at_ms:95}]}}
 #[test]fn learns_prequentially_only_after_reconciled_close(){
  let mut m=FtrlProximal::new(config()).unwrap();let first=m.observe(outcome("p1",0.05),200).unwrap();
  assert_eq!(first.predicted_win_probability,0.5);assert!(first.realized_win);assert_eq!(m.sample_count(),1);
  let second=m.observe(outcome("p2",0.05),300).unwrap();assert!(second.predicted_win_probability>0.5);
 }
 #[test]fn rejects_unreconciled_future_features_and_duplicates(){
  let mut m=FtrlProximal::new(config()).unwrap();let mut x=outcome("p1",0.1);x.reconciled=false;
  assert_eq!(m.observe(x,200),Err(FtrlError::Unreconciled));
  let mut x=outcome("p1",0.1);x.entry_features[0].observed_at_ms=101;
  assert_eq!(m.observe(x,200),Err(FtrlError::FutureFeature));
  m.observe(outcome("p1",0.1),200).unwrap();assert_eq!(m.observe(outcome("p1",0.1),300),Err(FtrlError::DuplicatePosition));
 }
 #[test]fn snapshot_restore_is_versioned_and_durable_shape_is_stable(){
  let mut m=FtrlProximal::new(config()).unwrap();m.observe(outcome("p1",0.1),200).unwrap();
  let snapshot=m.snapshot();let restored=FtrlProximal::restore(snapshot.clone()).unwrap();
  assert_eq!(restored.snapshot(),snapshot);
  let mut bad=snapshot;bad.version=99;assert!(matches!(FtrlProximal::restore(bad),Err(FtrlError::SnapshotVersionUnsupported)));
 }
 #[test]fn bounds_model_and_outcome_cardinality(){
  let mut m=FtrlProximal::new(FtrlConfig{max_features:1,..config()}).unwrap();
  assert_eq!(m.observe(outcome("p1",0.1),200),Err(FtrlError::Capacity));
 }
}
