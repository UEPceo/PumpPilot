//! Integer-exact port of collector.pumpfun_curve_quotes.quote_curve_net_round_trip.
//! This produces a fee-aware curve estimate, not execution evidence: no transaction simulation,
//! ATA/rent accounting, signature, or exact account-delta reconciliation is performed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransferFee { pub epoch:u64, pub maximum_fee_raw:u64, pub basis_points:u16 }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransferFeeConfig { pub older:TransferFee, pub newer:TransferFee }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PumpCurveState {
    pub slot:u64, pub created_at_slot:Option<u64>, pub tax_exempt_creator:Option<String>,
    pub virtual_token_reserves:u64, pub virtual_quote_reserves:u64, pub real_token_reserves:u64,
    pub complete:bool, pub quote_mint:Option<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PumpFeeSchedule {
    pub complete:bool, pub source_slot:u64, pub observed_slot:u64, pub max_slot_age:u64,
    pub fee_epoch:Option<u64>, pub protocol_fee_bps:u16, pub creator_fee_bps:u16,
    pub lp_fee_bps:u16, pub block0_fee_bps:u16, pub token_transfer_fee_complete:bool,
    pub transfer_fee_config:Option<TransferFeeConfig>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChainCosts {
    pub buy_network_fee_lamports:Option<u64>, pub sell_network_fee_lamports:Option<u64>,
    pub buy_priority_fee_lamports:Option<u64>, pub sell_priority_fee_lamports:Option<u64>,
    pub buy_jito_tip_lamports:Option<u64>, pub sell_jito_tip_lamports:Option<u64>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeeBreakdown { pub protocol:u64, pub creator:u64, pub lp:u64, pub block0:u64 }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PumpCurveNetQuote {
    pub quote_input_lamports:u64, pub buy_tokens_gross_raw:u64,
    pub buy_transfer_fee_tokens_raw:u64, pub tokens_received_raw:u64,
    pub sell_transfer_fee_tokens_raw:u64, pub tokens_delivered_to_curve_raw:u64,
    pub sell_quote_gross_lamports:u64, pub buy_fees:FeeBreakdown,
    pub sell_fees:FeeBreakdown, pub sell_quote_net_lamports:u64,
    pub trading_net_pnl_lamports:i128, pub trading_net_return_bps:i64,
    pub chain_cost_total_lamports:Option<u64>, pub net_pnl_after_chain_costs_lamports:Option<i128>,
    pub fee_schedule_complete:bool, pub chain_costs_complete:bool, pub cash_requirements_complete:bool,
    /// Always false: this is not a transaction simulation or account-delta proof.
    pub execution_ready:bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuoteError {
    FeeScheduleIncomplete, FeeEvidenceStale, TransferFeeIncomplete, Block0ContextMissing,
    GraduatedCurve, NonSolQuote, InvalidAmount, InvalidReserves, InvalidFeeRate,
    BuyFeesExceedInput, InsufficientRealTokens, BuyTransferFeeExceedsOutput,
    SellTransferFeeExceedsInput, SellOutputZero, SellFeesExceedOutput, ArithmeticOverflow,
}
fn fee_raw(amount:u128,bps:u16)->Result<u128,QuoteError>{
    if bps>10_000{return Err(QuoteError::InvalidFeeRate);}
    if amount==0||bps==0{return Ok(0);}
    amount.checked_mul(bps as u128).and_then(|v|v.checked_add(9_999))
        .map(|v|v/10_000).ok_or(QuoteError::ArithmeticOverflow)
}
fn transfer_fee(amount:u128,fee:TransferFee)->Result<u128,QuoteError>{
    if fee.basis_points>10_000{return Err(QuoteError::InvalidFeeRate);}
    Ok(fee_raw(amount,fee.basis_points)?.min(fee.maximum_fee_raw as u128))
}
fn as_u64(value:u128)->Result<u64,QuoteError>{u64::try_from(value).map_err(|_|QuoteError::ArithmeticOverflow)}
fn fee_breakdown(amount:u128,rates:[u16;4])->Result<FeeBreakdown,QuoteError>{
    Ok(FeeBreakdown{protocol:as_u64(fee_raw(amount,rates[0])?)?,creator:as_u64(fee_raw(amount,rates[1])?)?,
        lp:as_u64(fee_raw(amount,rates[2])?)?,block0:as_u64(fee_raw(amount,rates[3])?)?})
}
fn sum_fees(f:FeeBreakdown)->u128{f.protocol as u128+f.creator as u128+f.lp as u128+f.block0 as u128}

/// Port of the Python fee-aware Pump curve quote. Missing chain costs remain None.
pub fn quote_curve_net_round_trip(
    state:&PumpCurveState, quote_lamports:u64, schedule:&PumpFeeSchedule,
    trader_pubkey:Option<&str>, costs:ChainCosts,
)->Result<PumpCurveNetQuote,QuoteError>{
    if !schedule.complete{return Err(QuoteError::FeeScheduleIncomplete);}
    if !schedule.token_transfer_fee_complete{return Err(QuoteError::TransferFeeIncomplete);}
    if schedule.source_slot==0 || schedule.observed_slot<schedule.source_slot
        || state.slot.max(schedule.observed_slot).saturating_sub(schedule.source_slot)>schedule.max_slot_age {
        return Err(QuoteError::FeeEvidenceStale);
    }
    if schedule.block0_fee_bps>0 && state.created_at_slot.is_none(){return Err(QuoteError::Block0ContextMissing);}
    if state.complete{return Err(QuoteError::GraduatedCurve);}
    if state.quote_mint.is_some(){return Err(QuoteError::NonSolQuote);}
    if quote_lamports==0||state.virtual_token_reserves==0||state.virtual_quote_reserves==0 {
        return Err(QuoteError::InvalidAmount);
    }
    let rates=[schedule.protocol_fee_bps,schedule.creator_fee_bps,schedule.lp_fee_bps,
        if state.created_at_slot==Some(state.slot)&&trader_pubkey!=state.tax_exempt_creator.as_deref(){schedule.block0_fee_bps}else{0}];
    if rates.iter().any(|r|*r>10_000)||rates.iter().map(|r|*r as u32).sum::<u32>()>10_000 {
        return Err(QuoteError::InvalidFeeRate);
    }
    let input=quote_lamports as u128;
    let buy_fees=fee_breakdown(input,rates)?;
    let buy_fee_total=sum_fees(buy_fees);
    if buy_fee_total>=input{return Err(QuoteError::BuyFeesExceedInput);}
    let pool_quote_in=input-buy_fee_total;
    let vt=state.virtual_token_reserves as u128;
    let vq=state.virtual_quote_reserves as u128;
    let k=vt.checked_mul(vq).ok_or(QuoteError::ArithmeticOverflow)?;
    let post_buy_quote=vq.checked_add(pool_quote_in).ok_or(QuoteError::ArithmeticOverflow)?;
    let post_buy_token=k.checked_add(post_buy_quote-1).ok_or(QuoteError::ArithmeticOverflow)?/post_buy_quote;
    let gross_tokens=vt.checked_sub(post_buy_token).ok_or(QuoteError::InvalidReserves)?;
    if gross_tokens==0||gross_tokens>state.real_token_reserves as u128{return Err(QuoteError::InsufficientRealTokens);}
    let chosen_transfer_fee=if let Some(config)=schedule.transfer_fee_config {
        let epoch=schedule.fee_epoch.ok_or(QuoteError::TransferFeeIncomplete)?;
        Some(if epoch>=config.newer.epoch{config.newer}else{config.older})
    }else{None};
    let buy_transfer=if let Some(f)=chosen_transfer_fee{transfer_fee(gross_tokens,f)?}else{0};
    let received=gross_tokens.checked_sub(buy_transfer).ok_or(QuoteError::BuyTransferFeeExceedsOutput)?;
    if received==0{return Err(QuoteError::BuyTransferFeeExceedsOutput);}
    let sell_transfer=if let Some(f)=chosen_transfer_fee{transfer_fee(received,f)?}else{0};
    let pool_token_in=received.checked_sub(sell_transfer).ok_or(QuoteError::SellTransferFeeExceedsInput)?;
    if pool_token_in==0{return Err(QuoteError::SellTransferFeeExceedsInput);}
    let post_sell_token=post_buy_token.checked_add(pool_token_in).ok_or(QuoteError::ArithmeticOverflow)?;
    let post_sell_quote=k.checked_add(post_sell_token-1).ok_or(QuoteError::ArithmeticOverflow)?/post_sell_token;
    let gross_sell=post_buy_quote.checked_sub(post_sell_quote).ok_or(QuoteError::InvalidReserves)?;
    if gross_sell==0{return Err(QuoteError::SellOutputZero);}
    let sell_fees=fee_breakdown(gross_sell,rates)?;
    let sell_fee_total=sum_fees(sell_fees);
    if sell_fee_total>=gross_sell{return Err(QuoteError::SellFeesExceedOutput);}
    let net_sell=gross_sell-sell_fee_total;
    let trading_pnl=net_sell as i128-input as i128;
    let return_bps=trading_pnl.checked_mul(10_000).ok_or(QuoteError::ArithmeticOverflow)?.div_euclid(input as i128);
    let cost_values=[costs.buy_network_fee_lamports,costs.sell_network_fee_lamports,
        costs.buy_priority_fee_lamports,costs.sell_priority_fee_lamports,
        costs.buy_jito_tip_lamports,costs.sell_jito_tip_lamports];
    let chain_costs_complete=cost_values.iter().all(Option::is_some);
    let chain_total=if chain_costs_complete {
        Some(cost_values.iter().map(|v|v.unwrap() as u128).sum::<u128>())
    }else{None};
    let chain_total_u64=chain_total.map(as_u64).transpose()?;
    let all_in=chain_total.map(|v|trading_pnl-v as i128);
    Ok(PumpCurveNetQuote{
        quote_input_lamports:quote_lamports, buy_tokens_gross_raw:as_u64(gross_tokens)?,
        buy_transfer_fee_tokens_raw:as_u64(buy_transfer)?,tokens_received_raw:as_u64(received)?,
        sell_transfer_fee_tokens_raw:as_u64(sell_transfer)?,tokens_delivered_to_curve_raw:as_u64(pool_token_in)?,
        sell_quote_gross_lamports:as_u64(gross_sell)?,buy_fees,sell_fees,
        sell_quote_net_lamports:as_u64(net_sell)?,trading_net_pnl_lamports:trading_pnl,
        trading_net_return_bps:i64::try_from(return_bps).map_err(|_|QuoteError::ArithmeticOverflow)?,
        chain_cost_total_lamports:chain_total_u64,net_pnl_after_chain_costs_lamports:all_in,
        fee_schedule_complete:true,chain_costs_complete:chain_costs_complete,
        cash_requirements_complete:false,execution_ready:false,
    })
}

#[cfg(test)]
mod tests{
 use super::*;
 fn state()->PumpCurveState{PumpCurveState{slot:100,created_at_slot:Some(90),tax_exempt_creator:None,
 virtual_token_reserves:1_000_000,virtual_quote_reserves:1_000_000,real_token_reserves:1_000_000,
 complete:false,quote_mint:None}}
 fn schedule()->PumpFeeSchedule{PumpFeeSchedule{complete:true,source_slot:99,observed_slot:100,max_slot_age:10,
 fee_epoch:Some(5),protocol_fee_bps:95,creator_fee_bps:30,lp_fee_bps:0,block0_fee_bps:0,
 token_transfer_fee_complete:true,transfer_fee_config:None}}
 #[test]fn matches_python_fee_aware_reference_vector(){
  let q=quote_curve_net_round_trip(&state(),100_000,&schedule(),Some("trader"),ChainCosts::default()).unwrap();
  assert_eq!(q.buy_fees,FeeBreakdown{protocol:950,creator:300,lp:0,block0:0});
  assert_eq!(q.buy_tokens_gross_raw,89_874);
  assert_eq!(q.sell_quote_gross_lamports,98_750);
  assert_eq!(q.sell_fees,FeeBreakdown{protocol:939,creator:297,lp:0,block0:0});
  assert_eq!(q.sell_quote_net_lamports,97_514);
  assert_eq!(q.trading_net_pnl_lamports,-2_486);
  assert!(!q.execution_ready);assert!(!q.chain_costs_complete);
 }
 #[test]fn matches_python_legacy_fee_schedule_reference_vector(){
  let mut s=state();s.virtual_token_reserves=1_000_000_000;s.virtual_quote_reserves=10_000_000_000;
  s.real_token_reserves=900_000_000;s.created_at_slot=None;
  let mut f=schedule();f.protocol_fee_bps=100;f.creator_fee_bps=50;f.lp_fee_bps=20;
  let q=quote_curve_net_round_trip(&s,100_000_000,&f,None,ChainCosts::default()).unwrap();
  assert_eq!(q.buy_fees,FeeBreakdown{protocol:1_000_000,creator:500_000,lp:200_000,block0:0});
  assert_eq!(q.buy_tokens_gross_raw,9_734_311);
  assert_eq!(q.sell_quote_gross_lamports,98_300_000);
  assert_eq!(q.sell_fees,FeeBreakdown{protocol:983_000,creator:491_500,lp:196_600,block0:0});
  assert_eq!(q.sell_quote_net_lamports,96_628_900);
  assert_eq!(q.trading_net_pnl_lamports,-3_371_100);
  assert_eq!(q.trading_net_return_bps,-338);
 }
 #[test]fn matches_python_token2022_epoch_and_cap_reference_vector(){
  let mut s=state();s.virtual_token_reserves=1_000_000_000;s.virtual_quote_reserves=10_000_000_000;
  s.real_token_reserves=900_000_000;s.created_at_slot=None;
  let mut f=schedule();f.protocol_fee_bps=50;f.creator_fee_bps=25;f.lp_fee_bps=20;
  f.fee_epoch=Some(20);f.transfer_fee_config=Some(TransferFeeConfig{
   older:TransferFee{epoch:0,maximum_fee_raw:100_000,basis_points:100},
   newer:TransferFee{epoch:15,maximum_fee_raw:100_000,basis_points:200},
  });
  let q=quote_curve_net_round_trip(&s,100_000_000,&f,None,ChainCosts::default()).unwrap();
  assert_eq!(q.buy_tokens_gross_raw,9_807_853);
  assert_eq!(q.buy_transfer_fee_tokens_raw,100_000);
  assert_eq!(q.tokens_received_raw,9_707_853);
  assert_eq!(q.sell_transfer_fee_tokens_raw,100_000);
  assert_eq!(q.tokens_delivered_to_curve_raw,9_607_853);
  assert_eq!(q.sell_quote_gross_lamports,97_049_599);
  assert_eq!(q.sell_quote_net_lamports,96_127_627);
  assert_eq!(q.trading_net_pnl_lamports,-3_872_373);
 }
 #[test]fn charges_block0_only_in_creation_slot_and_non_exempt_wallet(){
  let mut s=state();s.created_at_slot=Some(100);
  let mut f=schedule();f.block0_fee_bps=100;
  let charged=quote_curve_net_round_trip(&s,100_000,&f,Some("trader"),ChainCosts::default()).unwrap();
  let exempt=quote_curve_net_round_trip(&s,100_000,&f,None,ChainCosts::default()).unwrap();
  assert_eq!(charged.buy_fees.block0,1_000);assert_eq!(exempt.buy_fees.block0,0);
 }
 #[test]fn token2022_transfer_fee_uses_epoch_and_cap(){
  let mut f=schedule();f.transfer_fee_config=Some(TransferFeeConfig{
   older:TransferFee{epoch:1,maximum_fee_raw:100,basis_points:100},
   newer:TransferFee{epoch:5,maximum_fee_raw:1_000,basis_points:200},
  });
  let q=quote_curve_net_round_trip(&state(),100_000,&f,Some("trader"),ChainCosts::default()).unwrap();
  assert!(q.buy_transfer_fee_tokens_raw>0);assert!(q.sell_transfer_fee_tokens_raw>0);
 }
 #[test]fn incomplete_or_stale_evidence_never_quotes(){
  let mut f=schedule();f.complete=false;
  assert_eq!(quote_curve_net_round_trip(&state(),100_000,&f,Some("trader"),ChainCosts::default()),Err(QuoteError::FeeScheduleIncomplete));
  let mut f=schedule();f.source_slot=80;f.max_slot_age=5;
  assert_eq!(quote_curve_net_round_trip(&state(),100_000,&f,Some("trader"),ChainCosts::default()),Err(QuoteError::FeeEvidenceStale));
 }
 #[test]fn missing_execution_costs_never_promote_readiness(){
  let q=quote_curve_net_round_trip(&state(),100_000,&schedule(),Some("trader"),ChainCosts::default()).unwrap();
  assert_eq!(q.net_pnl_after_chain_costs_lamports,None);assert!(!q.chain_costs_complete);assert!(!q.cash_requirements_complete);assert!(!q.execution_ready);
  let costs=ChainCosts{buy_network_fee_lamports:Some(500),sell_network_fee_lamports:Some(500),
   buy_priority_fee_lamports:Some(100),sell_priority_fee_lamports:Some(100),
   buy_jito_tip_lamports:Some(0),sell_jito_tip_lamports:Some(0)};
  let q=quote_curve_net_round_trip(&state(),100_000,&schedule(),Some("trader"),costs).unwrap();
  assert_eq!(q.chain_cost_total_lamports,Some(1_200));assert_eq!(q.net_pnl_after_chain_costs_lamports,Some(-3_686));assert!(q.chain_costs_complete);assert!(!q.cash_requirements_complete);
  assert!(!q.execution_ready);
 }
}
