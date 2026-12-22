//! Bounded, ordered Pump curve state mirror.
//! This model is for replay/research only. Its indicative quotes are NOT execution quotes
//! and must never be converted into execution_ready or PAPER fills.
use crate::pump_trade_event::PumpTradeEvent;
use std::collections::{BTreeSet, HashMap};

pub const MAX_CURVES: usize = 50_000;
pub const MAX_REBUILD_EVENTS: usize = 200_000;
pub const WRAPPED_SOL_MINT: &str = "So11111111111111111111111111111111111111112";
pub const NATIVE_SOL_MINT: &str = "11111111111111111111111111111111";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurveEvent {
    pub signature: String,
    pub slot: u64,
    pub transaction_index: Option<u64>,
    pub event_index: u32,
    pub provider_agreement_count: u8,
    pub confirmed: bool,
    pub quote_mint: Option<String>,
    pub event: PumpTradeEvent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurveState {
    pub virtual_sol_reserves: u64,
    pub virtual_token_reserves: u64,
    pub real_sol_reserves: u64,
    pub real_token_reserves: u64,
    pub fee_basis_points: u64,
    pub creator_fee_basis_points: u64,
    pub slot: u64,
    pub transaction_index: u64,
    pub event_index: u32,
    pub signature: String,
    pub observed_events: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MirrorError {
    InvalidMint, InvalidSignature, Unconfirmed, ProviderQuorumMissing,
    TransactionIndexMissing, UnsupportedQuoteMint, InvalidReserves,
    InvalidFeeSchedule, OutOfOrder, ReplayConflict, Capacity, ArithmeticOverflow, InvalidAmount,
    StateFromFuture, StaleState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndicativeQuote {
    pub input_lamports: u64,
    pub output_raw: u64,
    pub fee_lamports: u64,
    /// Always false: this model has not simulated a transaction or verified account deltas.
    pub execution_ready: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndicativeRoundTripQuote {
    pub input_lamports: u64,
    pub tokens_out_raw: u64,
    pub gross_sell_lamports: u64,
    pub net_sell_lamports: u64,
    pub buy_fee_lamports: u64,
    pub sell_fee_lamports: u64,
    pub round_trip_cost_bps: u64,
    pub execution_ready: bool,
    pub indicative_only: bool,
    pub token_transfer_fee_complete: bool,
    pub network_costs_complete: bool,
    pub cash_requirements_complete: bool,
}

#[derive(Clone, Default)]
pub struct CurveMirror {
    curves: HashMap<[u8; 32], CurveState>,
    eviction_order: BTreeSet<(u64, u64, u32, [u8; 32])>,
}

#[derive(Clone)]
struct MirrorUndoStep {
    mint: [u8; 32],
    previous_state: Option<CurveState>,
    evicted_state: Option<([u8; 32], CurveState)>,
}

/// Undo token for a transactional in-memory batch. Drop it to commit the
/// in-memory state; call `rollback_batch` if the durable journal write fails.
#[must_use = "rollback the mirror batch if its durable journal write fails"]
pub struct CurveMirrorBatchUndo {
    steps: Vec<MirrorUndoStep>,
}

impl CurveMirror {
    pub fn new() -> Self { Self::default() }
    pub fn len(&self) -> usize { self.curves.len() }
    pub fn is_empty(&self) -> bool { self.curves.is_empty() }
    pub fn get(&self, mint: &[u8; 32]) -> Option<&CurveState> { self.curves.get(mint) }

    /// Clear all derived state. The append-only journal remains the only replay source.
    pub fn clear(&mut self) {
        self.curves.clear();
        self.eviction_order.clear();
    }

    /// Invalidate latest-per-mint states whose newest event is at or after a fork boundary.
    /// Affected mints are removed entirely because the snapshot does not retain their
    /// pre-fork versions; callers must rebuild from a verified journal prefix before use.
    pub fn invalidate_from_slot(&mut self, rollback_slot: u64) -> usize {
        let affected: Vec<[u8; 32]> = self.curves.iter()
            .filter_map(|(mint, state)| (state.slot >= rollback_slot).then_some(*mint))
            .collect();
        for mint in &affected {
            if let Some(state) = self.curves.remove(mint) {
                self.eviction_order.remove(&(
                    state.slot, state.transaction_index, state.event_index, *mint,
                ));
            }
        }
        affected.len()
    }

    /// Rebuild in one linear pass from an already verified, globally ordered journal prefix.
    ///
    /// The caller must supply journal order (slot, transaction_index, event_index).
    /// We deliberately do not sort or silently deduplicate: either operation could
    /// conceal a broken journal/coverage contract and manufacture a plausible state.
    /// Any duplicate position, out-of-order event or invalid event leaves the mirror
    /// empty rather than partially rebuilt.
    pub fn rebuild_from_verified_prefix(
        &mut self, events: &[CurveEvent],
    ) -> Result<usize, MirrorError> {
        self.clear();
        if events.len() > MAX_REBUILD_EVENTS {
            return Err(MirrorError::Capacity);
        }
        let mut previous_key: Option<(u64, u64, u32)> = None;
        for event in events {
            let tx_index = match event.transaction_index {
                Some(index) => index,
                None => {
                    self.clear();
                    return Err(MirrorError::TransactionIndexMissing);
                }
            };
            let key = (event.slot, tx_index, event.event_index);
            if let Some(previous) = previous_key {
                if key == previous {
                    self.clear();
                    return Err(MirrorError::ReplayConflict);
                }
                if key < previous {
                    self.clear();
                    return Err(MirrorError::OutOfOrder);
                }
            }
            if let Err(error) = self.apply(event.clone()) {
                self.clear();
                return Err(error);
            }
            previous_key = Some(key);
        }
        Ok(self.len())
    }

    /// Apply a globally ordered batch without cloning the full 50k-mint mirror.
    ///
    /// The bounded undo log stores only touched mint states and any states evicted
    /// during the batch. The caller must roll it back if the durable journal commit
    /// fails; dropping the token after a successful commit keeps the new state.
    pub fn apply_batch_transactional(
        &mut self, events: &[CurveEvent],
    ) -> Result<(usize, CurveMirrorBatchUndo), MirrorError> {
        if events.len() > MAX_REBUILD_EVENTS {
            return Err(MirrorError::Capacity);
        }
        let mut undo = CurveMirrorBatchUndo {
            steps: Vec::with_capacity(events.len()),
        };
        let mut previous_key: Option<(u64, u64, u32)> = None;
        let mut applied = 0usize;

        for input in events {
            let tx_index = match input.transaction_index {
                Some(index) => index,
                None => {
                    self.rollback_batch(undo);
                    return Err(MirrorError::TransactionIndexMissing);
                }
            };
            let key = (input.slot, tx_index, input.event_index);
            if let Some(previous) = previous_key {
                if key == previous {
                    self.rollback_batch(undo);
                    return Err(MirrorError::ReplayConflict);
                }
                if key < previous {
                    self.rollback_batch(undo);
                    return Err(MirrorError::OutOfOrder);
                }
            }
            previous_key = Some(key);

            let mint = input.event.mint;
            let previous_state = self.curves.get(&mint).cloned();
            let evicted_state = if previous_state.is_none() && self.curves.len() >= MAX_CURVES {
                let Some(oldest) = self.eviction_order.iter().next().copied() else {
                    self.rollback_batch(undo);
                    return Err(MirrorError::Capacity);
                };
                let Some(state) = self.curves.get(&oldest.3).cloned() else {
                    self.rollback_batch(undo);
                    return Err(MirrorError::Capacity);
                };
                Some((oldest.3, state))
            } else {
                None
            };

            match self.apply(input.clone()) {
                Ok(true) => {
                    undo.steps.push(MirrorUndoStep {
                        mint, previous_state, evicted_state,
                    });
                    applied += 1;
                }
                Ok(false) => {}
                Err(error) => {
                    self.rollback_batch(undo);
                    return Err(error);
                }
            }
        }
        Ok((applied, undo))
    }

    /// Restore the exact pre-batch mirror after a failed durable journal commit.
    pub fn rollback_batch(&mut self, undo: CurveMirrorBatchUndo) {
        for step in undo.steps.into_iter().rev() {
            if let Some(current) = self.curves.remove(&step.mint) {
                self.eviction_order.remove(&(
                    current.slot, current.transaction_index, current.event_index, step.mint,
                ));
            }
            if let Some(previous) = step.previous_state {
                self.eviction_order.insert((
                    previous.slot, previous.transaction_index, previous.event_index, step.mint,
                ));
                self.curves.insert(step.mint, previous);
            }
            if let Some((evicted_mint, evicted)) = step.evicted_state {
                self.eviction_order.insert((
                    evicted.slot, evicted.transaction_index, evicted.event_index, evicted_mint,
                ));
                self.curves.insert(evicted_mint, evicted);
            }
        }
    }

    pub fn apply(&mut self, input: CurveEvent) -> Result<bool, MirrorError> {
        if input.event.mint.iter().all(|b| *b == 0) { return Err(MirrorError::InvalidMint); }
        if input.signature.is_empty() { return Err(MirrorError::InvalidSignature); }
        if !input.confirmed { return Err(MirrorError::Unconfirmed); }
        if input.provider_agreement_count < 2 { return Err(MirrorError::ProviderQuorumMissing); }
        if input.transaction_index.is_none() { return Err(MirrorError::TransactionIndexMissing); }
        if !matches!(input.quote_mint.as_deref(), None | Some(WRAPPED_SOL_MINT) | Some(NATIVE_SOL_MINT)) {
            return Err(MirrorError::UnsupportedQuoteMint);
        }
        let tx_index = input.transaction_index.unwrap();
        let e = &input.event;
        if e.virtual_sol_reserves == 0 || e.virtual_token_reserves == 0
            || e.real_sol_reserves > e.virtual_sol_reserves
            || e.real_token_reserves > e.virtual_token_reserves {
            return Err(MirrorError::InvalidReserves);
        }
        if e.fee_basis_points.saturating_add(e.creator_fee_basis_points) > 10_000 {
            return Err(MirrorError::InvalidFeeSchedule);
        }
        let mint = e.mint;
        let old_state = self.curves.get(&mint);
        let old_order = old_state.map(|old| (
            old.slot, old.transaction_index, old.event_index, mint,
        ));
        let observed_events = if let Some(old) = old_state {
            let old_key = (old.slot, old.transaction_index, old.event_index);
            let new_key = (input.slot, tx_index, input.event_index);
            if new_key == old_key && input.signature == old.signature {
                let same = old.virtual_sol_reserves == e.virtual_sol_reserves
                    && old.virtual_token_reserves == e.virtual_token_reserves
                    && old.real_sol_reserves == e.real_sol_reserves
                    && old.real_token_reserves == e.real_token_reserves
                    && old.fee_basis_points == e.fee_basis_points
                    && old.creator_fee_basis_points == e.creator_fee_basis_points;
                return if same { Ok(false) } else { Err(MirrorError::ReplayConflict) };
            }
            if new_key <= old_key { return Err(MirrorError::OutOfOrder); }
            old.observed_events.saturating_add(1)
        } else {
            1
        };
        if let Some(old_order) = old_order {
            self.eviction_order.remove(&old_order);
        } else if self.curves.len() >= MAX_CURVES {
            // Ordered index keeps eviction O(log N), even under high launch churn.
            let oldest = self.eviction_order.iter().next().copied()
                .ok_or(MirrorError::Capacity)?;
            self.eviction_order.remove(&oldest);
            self.curves.remove(&oldest.3);
        }
        let state = CurveState {
            virtual_sol_reserves: e.virtual_sol_reserves,
            virtual_token_reserves: e.virtual_token_reserves,
            real_sol_reserves: e.real_sol_reserves,
            real_token_reserves: e.real_token_reserves,
            fee_basis_points: e.fee_basis_points,
            creator_fee_basis_points: e.creator_fee_basis_points,
            slot: input.slot, transaction_index: tx_index, event_index: input.event_index,
            signature: input.signature,
            observed_events,
        };
        self.eviction_order.insert((input.slot, tx_index, input.event_index, mint));
        self.curves.insert(mint, state);
        Ok(true)
    }

    /// Conservative constant-product approximation for replay diagnostics only.
    pub fn indicative_buy(&self, mint: &[u8; 32], input_lamports: u64) -> Result<IndicativeQuote, MirrorError> {
        if input_lamports == 0 { return Err(MirrorError::InvalidAmount); }
        let s = self.curves.get(mint).ok_or(MirrorError::InvalidMint)?;
        let bps = s.fee_basis_points.checked_add(s.creator_fee_basis_points).ok_or(MirrorError::ArithmeticOverflow)?;
        let fee = mul_div_ceil(input_lamports as u128, bps as u128, 10_000)?;
        let net = (input_lamports as u128).checked_sub(fee).ok_or(MirrorError::ArithmeticOverflow)?;
        let out = (s.virtual_token_reserves as u128).checked_mul(net)
            .ok_or(MirrorError::ArithmeticOverflow)?
            .checked_div((s.virtual_sol_reserves as u128).checked_add(net).ok_or(MirrorError::ArithmeticOverflow)?)
            .ok_or(MirrorError::InvalidReserves)?;
        Ok(IndicativeQuote { input_lamports, output_raw: u64::try_from(out).map_err(|_| MirrorError::ArithmeticOverflow)?,
            fee_lamports: u64::try_from(fee).map_err(|_| MirrorError::ArithmeticOverflow)?, execution_ready: false })
    }

    /// Freshness-bounded indicative round trip.
    ///
    /// The caller supplies the latest independently observed finalized/current slot.
    /// This prevents a valid-but-old mirror state from being mistaken for a current
    /// market quote. It remains research-only and never authorizes execution.
    pub fn indicative_round_trip_at_slot(
        &self,
        mint: &[u8; 32],
        input_lamports: u64,
        current_slot: u64,
        max_slot_age: u64,
    ) -> Result<IndicativeRoundTripQuote, MirrorError> {
        let state = self.curves.get(mint).ok_or(MirrorError::InvalidMint)?;
        if current_slot < state.slot {
            return Err(MirrorError::StateFromFuture);
        }
        if current_slot - state.slot > max_slot_age {
            return Err(MirrorError::StaleState);
        }
        self.indicative_round_trip(mint, input_lamports)
    }

    /// Indicative constant-product round trip using the latest confirmed mirror state.
    /// `round_trip_cost_bps` covers only observed protocol/creator fees; it excludes
    /// Block0 tax, token transfer fees, network/priority fees, Jito and rent.
    /// Token-2022, rent, network/priority fees, Jito tips and transaction simulation
    /// are deliberately incomplete, so this result can never authorize execution.
    pub fn indicative_round_trip(
        &self, mint: &[u8; 32], input_lamports: u64,
    ) -> Result<IndicativeRoundTripQuote, MirrorError> {
        if input_lamports == 0 { return Err(MirrorError::InvalidAmount); }
        let state = self.curves.get(mint).ok_or(MirrorError::InvalidMint)?;
        let bps = state.fee_basis_points.checked_add(state.creator_fee_basis_points)
            .ok_or(MirrorError::ArithmeticOverflow)?;
        if bps > 10_000 { return Err(MirrorError::InvalidFeeSchedule); }
        let buy_fee = mul_div_ceil(input_lamports as u128, bps as u128, 10_000)?;
        let net_buy = (input_lamports as u128).checked_sub(buy_fee)
            .ok_or(MirrorError::ArithmeticOverflow)?;
        let k = (state.virtual_sol_reserves as u128)
            .checked_mul(state.virtual_token_reserves as u128)
            .ok_or(MirrorError::ArithmeticOverflow)?;
        let post_buy_sol = (state.virtual_sol_reserves as u128)
            .checked_add(net_buy).ok_or(MirrorError::ArithmeticOverflow)?;
        let post_buy_token = k.checked_add(post_buy_sol - 1)
            .ok_or(MirrorError::ArithmeticOverflow)? / post_buy_sol;
        let tokens_out = (state.virtual_token_reserves as u128)
            .checked_sub(post_buy_token).ok_or(MirrorError::InvalidReserves)?;
        if tokens_out == 0 || tokens_out > state.real_token_reserves as u128 {
            return Err(MirrorError::InvalidAmount);
        }
        let post_sell_token = post_buy_token.checked_add(tokens_out)
            .ok_or(MirrorError::ArithmeticOverflow)?;
        let post_sell_sol = k.checked_add(post_sell_token - 1)
            .ok_or(MirrorError::ArithmeticOverflow)? / post_sell_token;
        let gross_sell = post_buy_sol.checked_sub(post_sell_sol)
            .ok_or(MirrorError::InvalidReserves)?;
        let sell_fee = mul_div_ceil(gross_sell, bps as u128, 10_000)?;
        let net_sell = gross_sell.checked_sub(sell_fee)
            .ok_or(MirrorError::ArithmeticOverflow)?;
        let real_sol_after_buy = (state.real_sol_reserves as u128)
            .checked_add(net_buy).ok_or(MirrorError::ArithmeticOverflow)?;
        if gross_sell > real_sol_after_buy { return Err(MirrorError::InvalidReserves); }
        if net_sell > input_lamports as u128 {
            return Err(MirrorError::InvalidReserves);
        }
        let cost = (input_lamports as u128).checked_sub(net_sell)
            .ok_or(MirrorError::ArithmeticOverflow)?;
        let cost_bps = mul_div_ceil(cost, 10_000, input_lamports as u128)?;
        Ok(IndicativeRoundTripQuote {
            input_lamports,
            tokens_out_raw: u64::try_from(tokens_out).map_err(|_| MirrorError::ArithmeticOverflow)?,
            gross_sell_lamports: u64::try_from(gross_sell).map_err(|_| MirrorError::ArithmeticOverflow)?,
            net_sell_lamports: u64::try_from(net_sell).map_err(|_| MirrorError::ArithmeticOverflow)?,
            buy_fee_lamports: u64::try_from(buy_fee).map_err(|_| MirrorError::ArithmeticOverflow)?,
            sell_fee_lamports: u64::try_from(sell_fee).map_err(|_| MirrorError::ArithmeticOverflow)?,
            round_trip_cost_bps: u64::try_from(cost_bps).map_err(|_| MirrorError::ArithmeticOverflow)?,
            execution_ready: false,
            indicative_only: true,
            token_transfer_fee_complete: false,
            network_costs_complete: false,
            cash_requirements_complete: false,
        })
    }

    pub fn indicative_sell(&self, mint: &[u8; 32], token_amount_raw: u64) -> Result<IndicativeQuote, MirrorError> {
        if token_amount_raw == 0 { return Err(MirrorError::InvalidAmount); }
        let s = self.curves.get(mint).ok_or(MirrorError::InvalidMint)?;
        if token_amount_raw > s.real_token_reserves { return Err(MirrorError::InvalidAmount); }
        let gross = (s.virtual_sol_reserves as u128).checked_mul(token_amount_raw as u128)
            .ok_or(MirrorError::ArithmeticOverflow)?
            .checked_div((s.virtual_token_reserves as u128).checked_add(token_amount_raw as u128).ok_or(MirrorError::ArithmeticOverflow)?)
            .ok_or(MirrorError::InvalidReserves)?;
        let bps = s.fee_basis_points.checked_add(s.creator_fee_basis_points).ok_or(MirrorError::ArithmeticOverflow)?;
        let fee = mul_div_ceil(gross, bps as u128, 10_000)?;
        let net = gross.checked_sub(fee).ok_or(MirrorError::ArithmeticOverflow)?;
        Ok(IndicativeQuote { input_lamports: 0, output_raw: u64::try_from(net).map_err(|_| MirrorError::ArithmeticOverflow)?,
            fee_lamports: u64::try_from(fee).map_err(|_| MirrorError::ArithmeticOverflow)?, execution_ready: false })
    }
}

fn mul_div_ceil(a: u128, b: u128, d: u128) -> Result<u128, MirrorError> {
    if d == 0 { return Err(MirrorError::InvalidReserves); }
    let product = a.checked_mul(b).ok_or(MirrorError::ArithmeticOverflow)?;
    product.checked_add(d - 1).ok_or(MirrorError::ArithmeticOverflow).map(|v| v / d)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn event() -> PumpTradeEvent {
        PumpTradeEvent { mint:[1;32], sol_amount:100, token_amount:200, is_buy:true, user:[2;32], timestamp:1,
            virtual_sol_reserves:1_000_000, virtual_token_reserves:2_000_000, real_sol_reserves:300_000,
            real_token_reserves:1_500_000, fee_recipient:[3;32], fee_basis_points:95, fee:1,
            creator:[4;32], creator_fee_basis_points:30, creator_fee:1, opaque_tail:vec![] }
    }
    fn input() -> CurveEvent { CurveEvent { signature:"sig".into(), slot:10, transaction_index:Some(2), event_index:1,
        provider_agreement_count:2, confirmed:true, quote_mint:None, event:event() } }
    #[test] fn requires_confirmed_dual_provider_and_transaction_order() {
        let mut m=CurveMirror::new(); let mut x=input(); x.confirmed=false;
        assert_eq!(m.apply(x),Err(MirrorError::Unconfirmed));
        let mut x=input(); x.provider_agreement_count=1;
        assert_eq!(m.apply(x),Err(MirrorError::ProviderQuorumMissing));
        let mut x=input(); x.transaction_index=None;
        assert_eq!(m.apply(x),Err(MirrorError::TransactionIndexMissing));
        assert_eq!(m.len(),0);
    }
    #[test]
    fn transactional_batch_matches_sequential_apply_and_commits_on_drop() {
        let mut events = Vec::new();
        let mut first = input();
        first.event.mint = [5; 32];
        first.slot = 11;
        first.transaction_index = Some(0);
        first.event_index = 0;
        first.signature = "batch-first".into();
        events.push(first);

        let mut second = input();
        second.event.mint = [6; 32];
        second.slot = 11;
        second.transaction_index = Some(0);
        second.event_index = 1;
        second.signature = "batch-second".into();
        events.push(second);

        let mut third = input();
        third.event.mint = [5; 32];
        third.slot = 11;
        third.transaction_index = Some(0);
        third.event_index = 2;
        third.signature = "batch-third".into();
        third.event.virtual_sol_reserves += 100;
        events.push(third);

        let mut actual = CurveMirror::new();
        let mut expected = CurveMirror::new();
        let (applied, undo) = actual.apply_batch_transactional(&events).unwrap();
        assert_eq!(applied, 3);
        drop(undo);
        for event in events {
            expected.apply(event).unwrap();
        }
        assert_eq!(actual.curves, expected.curves);
        assert_eq!(actual.eviction_order, expected.eviction_order);
    }

    #[test]
    fn transactional_batch_rolls_back_on_validation_or_durable_commit_failure() {
        let mut mirror = CurveMirror::new();
        mirror.apply(input()).unwrap();
        let before = mirror.clone();

        let mut first = input();
        first.event.mint = [8; 32];
        first.slot = 11;
        first.transaction_index = Some(0);
        first.event_index = 0;
        first.signature = "rollback-first".into();
        let mut invalid = first.clone();
        invalid.event.mint = [9; 32];
        invalid.event_index = 1;
        invalid.signature = "rollback-invalid".into();
        invalid.provider_agreement_count = 1;
        assert!(matches!(
            mirror.apply_batch_transactional(&[first.clone(), invalid]),
            Err(MirrorError::ProviderQuorumMissing),
        ));
        assert_eq!(mirror.curves, before.curves);
        assert_eq!(mirror.eviction_order, before.eviction_order);

        let (_applied, undo) = mirror.apply_batch_transactional(&[first]).unwrap();
        mirror.rollback_batch(undo);
        assert_eq!(mirror.curves, before.curves);
        assert_eq!(mirror.eviction_order, before.eviction_order);
    }

    #[test] fn applies_ordered_state_and_refuses_replay() {
        let mut m=CurveMirror::new(); assert!(m.apply(input()).unwrap());
        assert_eq!(m.get(&[1;32]).unwrap().observed_events,1);
        let mut old=input(); old.slot=9;
        assert_eq!(m.apply(old),Err(MirrorError::OutOfOrder));
    }
    #[test] fn bounded_mirror_evicts_oldest_curve_and_keeps_recent_state() {
        let mut mirror = CurveMirror::new();
        let mut oldest_mint = [0u8; 32];
        let mut newest_mint = [0u8; 32];
        for index in 1..=(MAX_CURVES as u64 + 1) {
            let mut input = input();
            input.event.mint = [0u8; 32];
            input.event.mint[..8].copy_from_slice(&index.to_le_bytes());
            input.slot = index;
            input.signature = format!("sig-{index}");
            if index == 1 { oldest_mint = input.event.mint; }
            if index == MAX_CURVES as u64 + 1 { newest_mint = input.event.mint; }
            mirror.apply(input).unwrap();
        }
        assert_eq!(mirror.len(), MAX_CURVES);
        assert!(mirror.get(&oldest_mint).is_none());
        assert!(mirror.get(&newest_mint).is_some());
    }

    #[test] fn updating_curve_moves_its_eviction_key_without_duplicate_entries() {
        let mut mirror = CurveMirror::new();
        mirror.apply(input()).unwrap();
        let mut later = input();
        later.slot = 11;
        later.signature = "later-signature".into();
        mirror.apply(later).unwrap();
        assert_eq!(mirror.eviction_order.len(), 1);
        assert!(mirror.eviction_order.contains(&(11, 2, 1, [1u8; 32])));
        assert!(!mirror.eviction_order.contains(&(10, 2, 1, [1u8; 32])));
    }


    #[test]
    fn fork_invalidation_removes_affected_latest_states_and_preserves_safe_prefix() {
        let mut mirror = CurveMirror::new();
        let mut safe = input();
        safe.event.mint = [1; 32];
        safe.slot = 9;
        safe.signature = "safe".into();
        mirror.apply(safe).unwrap();
        let mut affected = input();
        affected.event.mint = [2; 32];
        affected.slot = 12;
        affected.signature = "forked".into();
        mirror.apply(affected).unwrap();
        assert_eq!(mirror.invalidate_from_slot(10), 1);
        assert!(mirror.get(&[1; 32]).is_some());
        assert!(mirror.get(&[2; 32]).is_none());
        assert_eq!(mirror.len(), 1);
    }

    #[test]
    fn rebuild_is_linear_ordered_and_clears_on_invalid_prefix() {
        let mut first = input();
        first.event.mint = [2; 32];
        first.slot = 10;
        first.signature = "earlier".into();
        let mut second = first.clone();
        second.slot = 12;
        second.signature = "later".into();
        let mut mirror = CurveMirror::new();
        assert_eq!(mirror.rebuild_from_verified_prefix(&[first.clone(), second.clone()]), Ok(1));
        assert_eq!(mirror.get(&[2; 32]).unwrap().slot, 12);

        let mut invalid = second;
        invalid.provider_agreement_count = 1;
        assert_eq!(mirror.rebuild_from_verified_prefix(&[first.clone(), invalid]), Err(MirrorError::ProviderQuorumMissing));
        assert!(mirror.is_empty());
        assert!(mirror.eviction_order.is_empty());
    }

    #[test]
    fn rebuild_rejects_out_of_order_and_duplicate_global_event_positions() {
        let mut earlier = input();
        earlier.slot = 10;
        earlier.signature = "earlier".into();
        let mut later = input();
        later.slot = 12;
        later.signature = "later".into();
        let mut mirror = CurveMirror::new();

        assert_eq!(mirror.rebuild_from_verified_prefix(&[later.clone(), earlier.clone()]), Err(MirrorError::OutOfOrder));
        assert!(mirror.is_empty());

        // The journal primary key is global to (runtime, slot, tx, event), not mint.
        // Repeating a position under a different mint must not be normalized away.
        let mut conflicting_mint = earlier.clone();
        conflicting_mint.event.mint = [9; 32];
        assert_eq!(mirror.rebuild_from_verified_prefix(&[earlier.clone(), conflicting_mint]), Err(MirrorError::ReplayConflict));
        assert!(mirror.is_empty());
        assert!(mirror.eviction_order.is_empty());

        let mut missing_index = input();
        missing_index.slot = 13;
        missing_index.transaction_index = None;
        assert_eq!(mirror.rebuild_from_verified_prefix(&[earlier, missing_index]), Err(MirrorError::TransactionIndexMissing));
        assert!(mirror.is_empty());
        assert!(mirror.eviction_order.is_empty());
    }

    #[test]
    fn duplicate_event_key_with_changed_payload_is_a_replay_conflict() {
        let mut mirror = CurveMirror::new();
        mirror.apply(input()).unwrap();
        let mut conflict = input();
        conflict.event.virtual_sol_reserves += 1;
        assert_eq!(mirror.apply(conflict), Err(MirrorError::ReplayConflict));
    }

    #[test]
    fn rebuild_rejects_work_above_hard_bound_and_leaves_no_state() {
        let mut mirror = CurveMirror::new();
        mirror.apply(input()).unwrap();
        let events = vec![input(); MAX_REBUILD_EVENTS + 1];
        assert_eq!(mirror.rebuild_from_verified_prefix(&events), Err(MirrorError::Capacity));
        assert!(mirror.is_empty());
    }

    #[test]
    fn freshness_bounded_round_trip_rejects_stale_and_future_mirror_state() {
        let mut mirror = CurveMirror::new();
        mirror.apply(input()).unwrap();

        let current = mirror.indicative_round_trip_at_slot(&[1; 32], 10_000, 10, 0).unwrap();
        assert!(!current.execution_ready);

        let within_bound = mirror.indicative_round_trip_at_slot(&[1; 32], 10_000, 12, 2).unwrap();
        assert!(!within_bound.execution_ready);

        assert_eq!(
            mirror.indicative_round_trip_at_slot(&[1; 32], 10_000, 13, 2),
            Err(MirrorError::StaleState),
        );
        assert_eq!(
            mirror.indicative_round_trip_at_slot(&[1; 32], 10_000, 9, 2),
            Err(MirrorError::StateFromFuture),
        );
    }

    #[test] fn indicative_round_trip_is_sequential_and_fails_closed_for_execution() {
        let mut mirror = CurveMirror::new();
        mirror.apply(input()).unwrap();
        let quote = mirror.indicative_round_trip(&[1; 32], 10_000).unwrap();
        assert!(quote.tokens_out_raw > 0);
        assert!(quote.net_sell_lamports < quote.input_lamports);
        assert!(quote.round_trip_cost_bps > 0);
        assert!(!quote.execution_ready);
        assert!(quote.indicative_only);
        assert!(!quote.token_transfer_fee_complete);
        assert!(!quote.network_costs_complete);
        assert!(!quote.cash_requirements_complete);
    }

    #[test] fn quotes_are_explicitly_not_execution_ready() {
        let mut m=CurveMirror::new(); m.apply(input()).unwrap();
        let q=m.indicative_buy(&[1;32],10_000).unwrap();
        assert!(q.output_raw>0); assert!(!q.execution_ready);
        let s=m.indicative_sell(&[1;32],10_000).unwrap();
        assert!(s.output_raw>0); assert!(!s.execution_ready);
    }
}
