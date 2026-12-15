//! Discounted Normal-Gamma Thompson posterior fed only by explicitly reconciled closed outcomes.
//! Random draws are supplied by the caller so the module has no hidden RNG or execution side effects.
use crate::edge_optimizer::SetupKey;
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, PartialEq)]
pub struct ReconciledOutcome {
    pub position_id: String,
    pub key: SetupKey,
    pub net_return_fraction: f64,
    pub closed_at_ms: u64,
    pub reconciled: bool,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Posterior {
    pub mean: f64,
    pub kappa: f64,
    pub alpha: f64,
    pub beta: f64,
    pub effective_samples: f64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BanditError { Unreconciled, InvalidOutcome, FutureOutcome, Duplicate, InvalidDraw, TimeRegression }
#[derive(Clone, Debug)]
struct Bucket { weight:f64, mean:f64, m2:f64, last_update_ms:u64, samples:u64 }
#[derive(Clone, Debug, Default)]
pub struct DiscountedThompson { buckets:HashMap<SetupKey,Bucket>, seen:HashSet<String>, half_life_ms:u64 }
impl DiscountedThompson {
    pub fn new(half_life_ms:u64)->Result<Self,BanditError>{
        if half_life_ms==0{return Err(BanditError::InvalidOutcome);}
        Ok(Self{buckets:HashMap::new(),seen:HashSet::new(),half_life_ms})
    }
    fn decay(&self,b:&mut Bucket,now:u64)->Result<(),BanditError>{
        if now<b.last_update_ms{return Err(BanditError::TimeRegression);}
        let elapsed=now-b.last_update_ms;
        let factor=2f64.powf(-(elapsed as f64)/(self.half_life_ms as f64));
        b.weight*=factor; b.m2*=factor; b.last_update_ms=now; Ok(())
    }
    pub fn update(&mut self,o:ReconciledOutcome,now:u64)->Result<(),BanditError>{
        if !o.reconciled{return Err(BanditError::Unreconciled);}
        if o.position_id.trim().is_empty() || !o.net_return_fraction.is_finite()
            || !(-1.0..=10.0).contains(&o.net_return_fraction){return Err(BanditError::InvalidOutcome);}
        if o.closed_at_ms>now{return Err(BanditError::FutureOutcome);}
        if self.seen.contains(&o.position_id){return Err(BanditError::Duplicate);}
        let half=self.half_life_ms;
        let b=self.buckets.entry(o.key).or_insert(Bucket{weight:0.0,mean:0.0,m2:0.0,last_update_ms:now,samples:0});
        if now<b.last_update_ms{return Err(BanditError::TimeRegression);}
        let factor=2f64.powf(-((now-b.last_update_ms) as f64)/(half as f64));
        b.weight*=factor; b.m2*=factor; b.last_update_ms=now;
        let new_weight=b.weight+1.0;
        let delta=o.net_return_fraction-b.mean;
        b.mean+=delta/new_weight;
        b.m2+=delta*(o.net_return_fraction-b.mean);
        b.weight=new_weight; b.samples=b.samples.saturating_add(1);
        self.seen.insert(o.position_id);
        Ok(())
    }
    pub fn posterior(&mut self,key:SetupKey,now:u64)->Result<Posterior,BanditError>{
        let b=self.buckets.get_mut(&key).ok_or(BanditError::InvalidOutcome)?;
        if now<b.last_update_ms{return Err(BanditError::TimeRegression);}
        let factor=2f64.powf(-((now-b.last_update_ms) as f64)/(self.half_life_ms as f64));
        b.weight*=factor;b.m2*=factor;b.last_update_ms=now;
        // Skeptical prior: -3% mean, kappa=2, alpha=2, beta=0.01.
        let mu0=-0.03;let k0=2.0;let k=k0+b.weight;
        let mean=(k0*mu0+b.weight*b.mean)/k;
        let alpha=2.0+b.weight/2.0;
        let beta=0.01+0.5*b.m2+(k0*b.weight*(b.mean-mu0).powi(2))/(2.0*k);
        Ok(Posterior{mean,kappa:k,alpha,beta,effective_samples:b.weight})
    }
    /// Return a Thompson draw. precision_draw must be a positive Gamma(alpha, rate=beta) draw.
    pub fn sample(&mut self,key:SetupKey,now:u64,standard_normal_draw:f64,precision_draw:f64)->Result<f64,BanditError>{
        if !standard_normal_draw.is_finite()||!precision_draw.is_finite()||precision_draw<=0.0{return Err(BanditError::InvalidDraw);}
        let p=self.posterior(key,now)?;
        Ok(p.mean+standard_normal_draw/(p.kappa*precision_draw).sqrt())
    }
    pub fn unique_positions(&self)->usize{self.seen.len()}
}
#[cfg(test)]mod tests{
 use super::*;
 fn key()->SetupKey{SetupKey{regime:1,setup:2}}
 fn outcome(id:&str,ret:f64)->ReconciledOutcome{ReconciledOutcome{position_id:id.into(),key:key(),net_return_fraction:ret,closed_at_ms:100,reconciled:true}}
 #[test]fn accepts_only_reconciled_idempotent_closed_results(){let mut b=DiscountedThompson::new(1_000).unwrap();let mut x=outcome("p1",0.05);x.reconciled=false;assert_eq!(b.update(x,100),Err(BanditError::Unreconciled));b.update(outcome("p1",0.05),100).unwrap();assert_eq!(b.update(outcome("p1",0.05),100),Err(BanditError::Duplicate));}
 #[test]fn posterior_decays_and_uses_skeptical_prior(){let mut b=DiscountedThompson::new(1_000).unwrap();b.update(outcome("p1",0.05),100).unwrap();let p1=b.posterior(key(),100).unwrap();let p2=b.posterior(key(),1_100).unwrap();assert!(p1.mean> -0.03);assert!(p2.effective_samples<p1.effective_samples);}
 #[test]fn invalid_sampling_draw_is_rejected(){let mut b=DiscountedThompson::new(1_000).unwrap();b.update(outcome("p1",0.01),100).unwrap();assert_eq!(b.sample(key(),100,0.0,0.0),Err(BanditError::InvalidDraw));}
}
