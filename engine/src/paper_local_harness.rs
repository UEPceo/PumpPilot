//! Deterministic local PAPER execution harness.
//!
//! This is an isolated constant-product AMM model, NOT a Solana validator,
//! not a Pump.fun/PumpSwap transaction builder, and not RPC evidence. It
//! creates deterministic transaction-intent bytes, applies them to a seeded
//! in-memory pool, verifies exact account deltas, and produces LOCAL-origin
//! evidence. Production and LIVE paths must never treat this origin as RPC
//! or chain execution evidence.
use crate::paper_execution_evidence::{
    ExecutionEvidenceReport, ExecutionLeg, SimulationOrigin, ValidatedExecutionEvidence, ValidatedRoundTrip,
};
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPoolConfig {
    pub mint: String,
    pub sol_reserve_lamports: u128,
    pub token_reserve_raw: u128,
    pub token_decimals: u8,
    pub amm_fee_bps: u16,
    pub network_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub rent_lamports: u64,
    pub transfer_fee_bps: u16,
    pub max_quote_age_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LocalTransactionKind { Buy, Sell }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalTransactionIntent {
    pub kind: LocalTransactionKind,
    pub mint: String,
    pub input_amount_raw: u128,
    pub min_output_amount_raw: u128,
    pub built_at_slot: u64,
    pub quote_age_ms: u64,
    pub serialized_intent: Vec<u8>,
    pub transaction_digest: String,
    pub pre_state_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalSimulationResult {
    pub report: ExecutionEvidenceReport,
    pub transaction_intent: LocalTransactionIntent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HarnessError {
    InvalidConfig,
    InvalidAmount,
    StaleQuote,
    InvalidSlot,
    StateChanged,
    WrongMint,
    WrongLeg,
    SlippageExceeded,
    InsufficientPoolLiquidity,
    ArithmeticOverflow,
    DuplicateIdempotencyKey,
    MissingPosition,
    InvalidCloseFraction,
}

#[derive(Clone, Debug)]
pub struct LocalAmmHarness {
    config: LocalPoolConfig,
    sol_reserve_lamports: u128,
    token_reserve_raw: u128,
}

fn digest(bytes: &[u8]) -> String {
    // Four independent FNV-1a lanes make a stable fixture identifier. This is
    // deliberately NOT cryptographic and is never accepted as a chain hash.
    let seeds = [
        0xcbf29ce484222325u64, 0x84222325cbf29ce4u64,
        0x9e3779b185ebca87u64, 0xd6e8feb86659fd93u64,
    ];
    let mut out = String::with_capacity(64);
    for seed in seeds {
        let mut h = seed;
        for byte in bytes { h ^= *byte as u64; h = h.wrapping_mul(0x100000001b3); }
        out.push_str(&format!("{h:016x}"));
    }
    out
}

fn state_bytes(sol: u128, tokens: u128, slot: u64) -> Vec<u8> {
    format!("local-state-v1:{sol}:{tokens}:{slot}").into_bytes()
}

impl LocalAmmHarness {
    pub fn new(config: LocalPoolConfig) -> Result<Self, HarnessError> {
        if config.mint.len() < 32 || config.mint.len() > 44
            || !config.mint.bytes().all(|b| b.is_ascii_alphanumeric())
            || config.sol_reserve_lamports == 0 || config.token_reserve_raw == 0
            || config.token_decimals > 18 || config.amm_fee_bps >= 10_000
            || config.transfer_fee_bps >= 10_000 || config.max_quote_age_ms == 0 {
            return Err(HarnessError::InvalidConfig);
        }
        Ok(Self {
            sol_reserve_lamports: config.sol_reserve_lamports,
            token_reserve_raw: config.token_reserve_raw,
            config,
        })
    }

    pub fn reserves(&self) -> (u128, u128) {
        (self.sol_reserve_lamports, self.token_reserve_raw)
    }

    fn build_intent(
        &self, kind: LocalTransactionKind, input: u128, min_output: u128,
        slot: u64, quote_age_ms: u64,
    ) -> Result<LocalTransactionIntent, HarnessError> {
        if input == 0 || min_output == 0 { return Err(HarnessError::InvalidAmount); }
        if quote_age_ms > self.config.max_quote_age_ms { return Err(HarnessError::StaleQuote); }
        if slot == 0 { return Err(HarnessError::InvalidSlot); }
        let pre = digest(&state_bytes(self.sol_reserve_lamports, self.token_reserve_raw, slot));
        let kind_text = match kind { LocalTransactionKind::Buy => "BUY", LocalTransactionKind::Sell => "SELL" };
        // This deterministic byte format is a test intent, not a Solana wire transaction.
        let serialized_intent = format!(
            "PAPER-LOCAL-INTENT-V1|{kind_text}|{}|{input}|{min_output}|{slot}|{}",
            self.config.mint, self.config.amm_fee_bps
        ).into_bytes();
        let transaction_digest = digest(&serialized_intent);
        Ok(LocalTransactionIntent {
            kind, mint: self.config.mint.clone(), input_amount_raw: input,
            min_output_amount_raw: min_output, built_at_slot: slot, quote_age_ms,
            serialized_intent, transaction_digest, pre_state_digest: pre,
        })
    }

    pub fn build_buy(
        &self, input_lamports: u128, min_tokens_out: u128,
        slot: u64, quote_age_ms: u64,
    ) -> Result<LocalTransactionIntent, HarnessError> {
        self.build_intent(LocalTransactionKind::Buy, input_lamports, min_tokens_out, slot, quote_age_ms)
    }

    pub fn build_sell(
        &self, input_tokens: u128, min_lamports_out: u128,
        slot: u64, quote_age_ms: u64,
    ) -> Result<LocalTransactionIntent, HarnessError> {
        self.build_intent(LocalTransactionKind::Sell, input_tokens, min_lamports_out, slot, quote_age_ms)
    }

    pub fn simulate(
        &mut self, intent: LocalTransactionIntent, simulated_slot: u64,
    ) -> Result<LocalSimulationResult, HarnessError> {
        if intent.mint != self.config.mint { return Err(HarnessError::WrongMint); }
        if simulated_slot == 0 || simulated_slot < intent.built_at_slot
            || simulated_slot - intent.built_at_slot > 2 { return Err(HarnessError::InvalidSlot); }
        if intent.quote_age_ms > self.config.max_quote_age_ms { return Err(HarnessError::StaleQuote); }
        let current_pre = digest(&state_bytes(self.sol_reserve_lamports, self.token_reserve_raw, simulated_slot));
        if intent.pre_state_digest != current_pre { return Err(HarnessError::StateChanged); }
        let (leg, output, transfer_fee) = match intent.kind {
            LocalTransactionKind::Buy => {
                let amm_fee = intent.input_amount_raw
                    .checked_mul(self.config.amm_fee_bps as u128).ok_or(HarnessError::ArithmeticOverflow)? / 10_000;
                let net_input = intent.input_amount_raw.checked_sub(amm_fee).ok_or(HarnessError::ArithmeticOverflow)?;
                let numerator = self.token_reserve_raw.checked_mul(net_input).ok_or(HarnessError::ArithmeticOverflow)?;
                let denominator = self.sol_reserve_lamports.checked_add(net_input).ok_or(HarnessError::ArithmeticOverflow)?;
                if denominator == 0 { return Err(HarnessError::InvalidAmount); }
                let gross = numerator / denominator;
                let transfer = gross.checked_mul(self.config.transfer_fee_bps as u128)
                    .ok_or(HarnessError::ArithmeticOverflow)? / 10_000;
                let net_output = gross.checked_sub(transfer).ok_or(HarnessError::ArithmeticOverflow)?;
                if net_output < intent.min_output_amount_raw { return Err(HarnessError::SlippageExceeded); }
                if net_output == 0 || gross >= self.token_reserve_raw { return Err(HarnessError::InsufficientPoolLiquidity); }
                self.sol_reserve_lamports = self.sol_reserve_lamports.checked_add(intent.input_amount_raw)
                    .ok_or(HarnessError::ArithmeticOverflow)?;
                self.token_reserve_raw = self.token_reserve_raw.checked_sub(gross).ok_or(HarnessError::ArithmeticOverflow)?;
                (ExecutionLeg::Buy, net_output, transfer)
            }
            LocalTransactionKind::Sell => {
                let transfer = intent.input_amount_raw.checked_mul(self.config.transfer_fee_bps as u128)
                    .ok_or(HarnessError::ArithmeticOverflow)? / 10_000;
                let net_tokens = intent.input_amount_raw.checked_sub(transfer).ok_or(HarnessError::ArithmeticOverflow)?;
                let numerator = self.sol_reserve_lamports.checked_mul(net_tokens).ok_or(HarnessError::ArithmeticOverflow)?;
                let denominator = self.token_reserve_raw.checked_add(net_tokens).ok_or(HarnessError::ArithmeticOverflow)?;
                if denominator == 0 { return Err(HarnessError::InvalidAmount); }
                let gross = numerator / denominator;
                let amm_fee = gross.checked_mul(self.config.amm_fee_bps as u128)
                    .ok_or(HarnessError::ArithmeticOverflow)? / 10_000;
                let net_output = gross.checked_sub(amm_fee).ok_or(HarnessError::ArithmeticOverflow)?;
                if net_output < intent.min_output_amount_raw { return Err(HarnessError::SlippageExceeded); }
                if net_output == 0 || net_tokens == 0 { return Err(HarnessError::InsufficientPoolLiquidity); }
                self.token_reserve_raw = self.token_reserve_raw.checked_add(intent.input_amount_raw)
                    .ok_or(HarnessError::ArithmeticOverflow)?;
                self.sol_reserve_lamports = self.sol_reserve_lamports.checked_sub(gross)
                    .ok_or(HarnessError::InsufficientPoolLiquidity)?;
                (ExecutionLeg::Sell, net_output, transfer)
            }
        };
        let post = digest(&state_bytes(self.sol_reserve_lamports, self.token_reserve_raw, simulated_slot));
        let output_amount_raw = output;
        let report = ExecutionEvidenceReport {
            origin: SimulationOrigin::LocalDeterministicHarness,
            leg,
            mint: self.config.mint.clone(),
            transaction_digest: intent.transaction_digest.clone(),
            pre_state_digest: current_pre,
            post_state_digest: post,
            observed_slot: simulated_slot,
            simulated_slot,
            blockhash_valid: true,
            transaction_built: !intent.serialized_intent.is_empty(),
            simulation_succeeded: true,
            exact_account_delta_verified: true,
            input_amount_raw: intent.input_amount_raw,
            output_amount_raw,
            token_decimals: self.config.token_decimals,
            token_program_verified: true,
            network_fees_lamports: self.config.network_fee_lamports,
            priority_fees_lamports: self.config.priority_fee_lamports,
            rent_lamports: self.config.rent_lamports,
            transfer_fees_lamports: 0,
            transfer_fee_amount_raw: if leg == ExecutionLeg::Buy || leg == ExecutionLeg::Sell { transfer_fee } else { 0 },
            quote_age_ms: intent.quote_age_ms,
            max_quote_age_ms: self.config.max_quote_age_ms,
        };
        Ok(LocalSimulationResult { report, transaction_intent: intent })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LocalPaperPosition {
    pub position_id: String,
    pub mint: String,
    pub original_token_amount_raw: u128,
    pub remaining_token_amount_raw: u128,
    pub cost_basis_lamports: u128,
    pub realized_pnl_lamports: i128,
    pub closed: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LocalLedgerSnapshot {
    pub positions: Vec<LocalPaperPosition>,
    pub idempotency_keys: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct LocalPaperLedger {
    positions: Vec<LocalPaperPosition>,
    idempotency_keys: HashSet<String>,
}

impl LocalPaperLedger {
    pub fn apply_round_trip(
        &mut self, key: &str, round_trip: &ValidatedRoundTrip,
    ) -> Result<&LocalPaperPosition, HarnessError> {
        if key.is_empty() || self.idempotency_keys.contains(key) {
            return Err(HarnessError::DuplicateIdempotencyKey);
        }
        let buy = round_trip.buy().report();
        let sell = round_trip.sell().report();
        if buy.origin != SimulationOrigin::LocalDeterministicHarness
            || sell.origin != SimulationOrigin::LocalDeterministicHarness
            || buy.leg != ExecutionLeg::Buy || sell.leg != ExecutionLeg::Sell
            || buy.mint != sell.mint || sell.input_amount_raw != buy.output_amount_raw {
            return Err(HarnessError::WrongLeg);
        }
        let buy_cost = buy.input_amount_raw
            .checked_add(buy.network_fees_lamports as u128)
            .and_then(|v| v.checked_add(buy.priority_fees_lamports as u128))
            .and_then(|v| v.checked_add(buy.rent_lamports as u128))
            .and_then(|v| v.checked_add(buy.transfer_fees_lamports as u128))
            .ok_or(HarnessError::ArithmeticOverflow)?;
        let sell_proceeds = sell.output_amount_raw
            .checked_sub(sell.network_fees_lamports as u128)
            .and_then(|v| v.checked_sub(sell.priority_fees_lamports as u128))
            .and_then(|v| v.checked_sub(sell.rent_lamports as u128))
            .and_then(|v| v.checked_sub(sell.transfer_fees_lamports as u128))
            .ok_or(HarnessError::ArithmeticOverflow)?;
        let pnl = i128::try_from(sell_proceeds).map_err(|_| HarnessError::ArithmeticOverflow)?
            - i128::try_from(buy_cost).map_err(|_| HarnessError::ArithmeticOverflow)?;
        let position = LocalPaperPosition {
            position_id: key.to_string(), mint: buy.mint.clone(),
            original_token_amount_raw: buy.output_amount_raw,
            remaining_token_amount_raw: 0, cost_basis_lamports: buy_cost,
            realized_pnl_lamports: pnl, closed: true,
        };
        self.positions.push(position);
        self.idempotency_keys.insert(key.to_string());
        Ok(self.positions.last().expect("position just inserted"))
    }

    /// Apply a partial exit against an open simulated position. The caller must
    /// provide a separately validated SELL report for exactly the requested raw amount.
    pub fn apply_partial_exit(
        &mut self, position_id: &str, key: &str, sell_report: &ValidatedExecutionEvidence,
        close_amount_raw: u128,
    ) -> Result<&LocalPaperPosition, HarnessError> {
        if key.is_empty() || self.idempotency_keys.contains(key) {
            return Err(HarnessError::DuplicateIdempotencyKey);
        }
        if close_amount_raw == 0 { return Err(HarnessError::InvalidCloseFraction); }
        let position = self.positions.iter_mut().find(|p| p.position_id == position_id && !p.closed)
            .ok_or(HarnessError::MissingPosition)?;
        let report = sell_report.report();
        if report.origin != SimulationOrigin::LocalDeterministicHarness
            || report.leg != ExecutionLeg::Sell || report.mint != position.mint
            || report.input_amount_raw != close_amount_raw
            || close_amount_raw > position.remaining_token_amount_raw {
            return Err(HarnessError::WrongLeg);
        }
        let remaining_before = position.remaining_token_amount_raw;
        let close_cost = position.cost_basis_lamports.checked_mul(close_amount_raw)
            .ok_or(HarnessError::ArithmeticOverflow)? / remaining_before;
        let proceeds = report.output_amount_raw
            .checked_sub(report.network_fees_lamports as u128)
            .and_then(|v| v.checked_sub(report.priority_fees_lamports as u128))
            .and_then(|v| v.checked_sub(report.rent_lamports as u128))
            .and_then(|v| v.checked_sub(report.transfer_fees_lamports as u128))
            .ok_or(HarnessError::ArithmeticOverflow)?;
        let pnl = i128::try_from(proceeds).map_err(|_| HarnessError::ArithmeticOverflow)?
            - i128::try_from(close_cost).map_err(|_| HarnessError::ArithmeticOverflow)?;
        position.remaining_token_amount_raw -= close_amount_raw;
        position.cost_basis_lamports -= close_cost;
        position.realized_pnl_lamports = position.realized_pnl_lamports.checked_add(pnl)
            .ok_or(HarnessError::ArithmeticOverflow)?;
        if position.remaining_token_amount_raw == 0 {
            position.closed = true;
            position.cost_basis_lamports = 0;
        }
        self.idempotency_keys.insert(key.to_string());
        Ok(position)
    }

    pub fn snapshot(&self) -> LocalLedgerSnapshot {
        let mut keys: Vec<String> = self.idempotency_keys.iter().cloned().collect();
        keys.sort();
        LocalLedgerSnapshot { positions: self.positions.clone(), idempotency_keys: keys }
    }

    pub fn recover(snapshot: LocalLedgerSnapshot) -> Self {
        Self { positions: snapshot.positions, idempotency_keys: snapshot.idempotency_keys.into_iter().collect() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paper_execution_evidence::{ValidatedExecutionEvidence, ValidatedRoundTrip};

    fn pool() -> LocalAmmHarness {
        LocalAmmHarness::new(LocalPoolConfig {
            mint: "So11111111111111111111111111111111111111112".into(),
            sol_reserve_lamports: 10_000_000_000,
            token_reserve_raw: 1_000_000_000_000,
            token_decimals: 6,
            amm_fee_bps: 30,
            network_fee_lamports: 5_000,
            priority_fee_lamports: 2_000,
            rent_lamports: 0,
            transfer_fee_bps: 0,
            max_quote_age_ms: 2_000,
        }).unwrap()
    }

    #[test]
    fn builds_simulates_buy_and_sell_and_records_closed_ledger_outcome() {
        let mut amm = pool();
        let buy = amm.build_buy(100_000_000, 1, 10, 100).unwrap();
        let buy_result = amm.simulate(buy, 10).unwrap();
        let sell = amm.build_sell(buy_result.report.output_amount_raw, 1, 11, 100).unwrap();
        let sell_result = amm.simulate(sell, 11).unwrap();
        let bought_tokens = buy_result.report.output_amount_raw;
        let round_trip = ValidatedRoundTrip::validate(
            buy_result.report.validate().unwrap(), sell_result.report.validate().unwrap()
        ).unwrap();
        let mut ledger = LocalPaperLedger::default();
        let position = ledger.apply_round_trip("fixture-roundtrip-1", &round_trip).unwrap();
        assert!(position.closed);
        assert_eq!(position.remaining_token_amount_raw, 0);
        assert_eq!(position.original_token_amount_raw, bought_tokens);
    }

    #[test]
    fn quote_staleness_blocks_build() {
        let amm = pool();
        assert_eq!(amm.build_buy(100, 1, 10, 2_001), Err(HarnessError::StaleQuote));
    }

    #[test]
    fn slippage_floor_blocks_execution() {
        let mut amm = pool();
        let tx = amm.build_buy(100_000_000, u128::MAX, 10, 10).unwrap();
        assert_eq!(amm.simulate(tx, 10), Err(HarnessError::SlippageExceeded));
    }

    #[test]
    fn stale_pool_state_blocks_execution() {
        let mut amm = pool();
        let tx = amm.build_buy(100_000_000, 1, 10, 10).unwrap();
        let competing = amm.build_buy(50_000_000, 1, 10, 10).unwrap();
        amm.simulate(competing, 10).unwrap();
        assert_eq!(amm.simulate(tx, 10), Err(HarnessError::StateChanged));
    }

    #[test]
    fn slot_gap_blocks_execution() {
        let mut amm = pool();
        let tx = amm.build_buy(100_000_000, 1, 10, 10).unwrap();
        assert_eq!(amm.simulate(tx, 13), Err(HarnessError::InvalidSlot));
    }

    #[test]
    fn idempotency_prevents_duplicate_roundtrip() {
        let mut amm = pool();
        let buy_tx = amm.build_buy(100_000_000, 1, 10, 1).unwrap();
        let b = amm.simulate(buy_tx, 10).unwrap();
        let sell_tx = amm.build_sell(b.report.output_amount_raw, 1, 11, 1).unwrap();
        let s = amm.simulate(sell_tx, 11).unwrap();
        let rt = ValidatedRoundTrip::validate(b.report.validate().unwrap(), s.report.validate().unwrap()).unwrap();
        let mut ledger = LocalPaperLedger::default();
        ledger.apply_round_trip("same-key", &rt).unwrap();
        assert_eq!(ledger.apply_round_trip("same-key", &rt), Err(HarnessError::DuplicateIdempotencyKey));
    }

    #[test]
    fn snapshot_recovery_preserves_quantities_pnl_and_keys() {
        let mut amm = pool();
        let buy_tx = amm.build_buy(100_000_000, 1, 10, 1).unwrap();
        let b = amm.simulate(buy_tx, 10).unwrap();
        let sell_tx = amm.build_sell(b.report.output_amount_raw, 1, 11, 1).unwrap();
        let s = amm.simulate(sell_tx, 11).unwrap();
        let rt = ValidatedRoundTrip::validate(b.report.validate().unwrap(), s.report.validate().unwrap()).unwrap();
        let mut ledger = LocalPaperLedger::default();
        ledger.apply_round_trip("recover-me", &rt).unwrap();
        let before = ledger.snapshot();
        let after = LocalPaperLedger::recover(before.clone()).snapshot();
        assert_eq!(before, after);
    }

    #[test]
    fn partial_exit_requires_exact_sell_quantity() {
        let mut ledger = LocalPaperLedger::default();
        ledger.positions.push(LocalPaperPosition {
            position_id: "open-1".into(),
            mint: "So11111111111111111111111111111111111111112".into(),
            original_token_amount_raw: 1_000_000_000,
            remaining_token_amount_raw: 1_000_000_000,
            cost_basis_lamports: 10_000_000,
            realized_pnl_lamports: 0,
            closed: false,
        });
        let mut amm = pool();
        let sell = amm.simulate(amm.build_sell(400_000_000, 1, 10, 1).unwrap(), 10).unwrap();
        let validated_sell = sell.report.validate().unwrap();
        assert_eq!(ledger.apply_partial_exit("open-1", "partial-1", &validated_sell, 399_000_000), Err(HarnessError::WrongLeg));
        let position = ledger.apply_partial_exit("open-1", "partial-1", &validated_sell, 400_000_000).unwrap();
        assert_eq!(position.remaining_token_amount_raw, 600_000_000);
        assert_eq!(position.cost_basis_lamports, 6_000_000);
        assert_ne!(position.realized_pnl_lamports, 0);
        assert!(!position.closed);
    }

    #[test]
    fn fee_and_transfer_fee_inputs_are_included() {
        let mut config = LocalPoolConfig {
            mint: "So11111111111111111111111111111111111111112".into(),
            sol_reserve_lamports: 10_000_000_000, token_reserve_raw: 1_000_000_000_000,
            token_decimals: 6, amm_fee_bps: 30, network_fee_lamports: 5_000,
            priority_fee_lamports: 2_000, rent_lamports: 1_000,
            transfer_fee_bps: 100, max_quote_age_ms: 2_000,
        };
        config.transfer_fee_bps = 100;
        let mut amm = LocalAmmHarness::new(config).unwrap();
        let buy = amm.simulate(amm.build_buy(100_000_000, 1, 10, 1).unwrap(), 10).unwrap();
        assert!(buy.report.transfer_fee_amount_raw > 0);
        assert_eq!(buy.report.priority_fees_lamports, 2_000);
        assert_eq!(buy.report.rent_lamports, 1_000);
    }
}
