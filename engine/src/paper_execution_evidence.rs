//! Fail-closed contract for PAPER execution evidence.
//!
//! This module validates provenance metadata. It does not build transactions,
//! simulate them, call RPC, sign, broadcast, or create fills. Only a trusted
//! local-validator adapter may supply a report after independently checking
//! the validator result and account deltas.
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionLeg { Buy, Sell }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimulationOrigin {
    /// Deterministic in-memory simulator; useful for fixtures, never importable as a fill.
    LocalDeterministicValidator,
    /// Stateful loopback solana-test-validator execution, signed by an ephemeral test payer,
    /// submitted with preflight and reconciled after finalized confirmation.
    LocalValidatorConfirmedExecution,
    IndependentRpc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionEvidenceReport {
    pub origin: SimulationOrigin,
    pub leg: ExecutionLeg,
    pub mint: String,
    pub quote_mint: String,
    pub quote_decimals: u8,
    pub transaction_digest: String,
    pub pre_state_digest: String,
    pub post_state_digest: String,
    pub observed_slot: u64,
    pub simulated_slot: u64,
    pub blockhash_valid: bool,
    pub transaction_built: bool,
    pub simulation_succeeded: bool,
    pub exact_account_delta_verified: bool,
    pub input_amount_raw: u128,
    pub output_amount_raw: u128,
    pub token_decimals: u8,
    pub token_program_verified: bool,
    pub network_fees_lamports: u64,
    pub priority_fees_lamports: u64,
    pub rent_lamports: u64,
    pub jito_tip_lamports: u64,
    pub protocol_fees_lamports: u64,
    pub creator_fees_lamports: u64,
    pub lp_fees_lamports: u64,
    pub block0_fees_lamports: u64,
    /// Token-2022 transfer fee in the token's raw units, not lamports.
    pub transfer_fee_raw: u128,
    pub quote_age_ms: u64,
    pub max_quote_age_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedExecutionEvidence {
    report: ExecutionEvidenceReport,
}

impl ValidatedExecutionEvidence {
    pub fn report(&self) -> &ExecutionEvidenceReport { &self.report }
    pub fn leg(&self) -> ExecutionLeg { self.report.leg }
    pub fn input_amount_raw(&self) -> u128 { self.report.input_amount_raw }
    pub fn output_amount_raw(&self) -> u128 { self.report.output_amount_raw }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvidenceError {
    InvalidMint,
    MissingTransactionDigest,
    MissingStateDigest,
    SlotMismatch,
    TransactionNotBuilt,
    SimulationFailed,
    BlockhashExpired,
    AccountDeltaNotVerified,
    ZeroAmount,
    TokenProgramUnverified,
    InvalidTokenDecimals,
    TransferFeeExceedsAmount,
    UnsupportedOrigin,
    UnsupportedQuoteAsset,
    QuoteStale,
    FeeOverflow,
    StateContinuityMismatch,
}

impl fmt::Display for EvidenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for EvidenceError {}

impl ExecutionEvidenceReport {
    /// Validate one execution leg. A route quote by itself is never sufficient.
    pub fn validate(self) -> Result<ValidatedExecutionEvidence, EvidenceError> {
        if self.mint.len() < 32 || self.mint.len() > 44
            || !self.mint.bytes().all(|b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'O' | b'I' | b'l')) {
            return Err(EvidenceError::InvalidMint);
        }
        if self.quote_mint.len() < 32 || self.quote_mint.len() > 44
            || !self.quote_mint.bytes().all(|b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'O' | b'I' | b'l'))
            || self.quote_decimals > 18 {
            return Err(EvidenceError::UnsupportedQuoteAsset);
        }
        if self.transaction_digest.len() != 64
            || !self.transaction_digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(EvidenceError::MissingTransactionDigest);
        }
        if self.pre_state_digest.len() != 64 || self.post_state_digest.len() != 64
            || !self.pre_state_digest.bytes().all(|b| b.is_ascii_hexdigit())
            || !self.post_state_digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(EvidenceError::MissingStateDigest);
        }
        let max_slot_gap = match self.origin {
            SimulationOrigin::LocalValidatorConfirmedExecution => 32,
            _ => 2,
        };
        if self.observed_slot == 0 || self.simulated_slot == 0
            || self.simulated_slot > self.observed_slot
            || self.observed_slot - self.simulated_slot > max_slot_gap {
            return Err(EvidenceError::SlotMismatch);
        }
        if !self.transaction_built { return Err(EvidenceError::TransactionNotBuilt); }
        if !self.simulation_succeeded { return Err(EvidenceError::SimulationFailed); }
        if !self.blockhash_valid { return Err(EvidenceError::BlockhashExpired); }
        if !self.exact_account_delta_verified { return Err(EvidenceError::AccountDeltaNotVerified); }
        if self.input_amount_raw == 0 || self.output_amount_raw == 0 {
            return Err(EvidenceError::ZeroAmount);
        }
        if !self.token_program_verified { return Err(EvidenceError::TokenProgramUnverified); }
        if self.token_decimals > 18 { return Err(EvidenceError::InvalidTokenDecimals); }
        let token_amount = match self.leg {
            ExecutionLeg::Buy => self.output_amount_raw,
            ExecutionLeg::Sell => self.input_amount_raw,
        };
        if self.transfer_fee_raw >= token_amount {
            return Err(EvidenceError::TransferFeeExceedsAmount);
        }
        if self.max_quote_age_ms == 0 || self.quote_age_ms > self.max_quote_age_ms {
            return Err(EvidenceError::QuoteStale);
        }
        self.network_fees_lamports.checked_add(self.priority_fees_lamports)
            .and_then(|v| v.checked_add(self.rent_lamports))
            .and_then(|v| v.checked_add(self.jito_tip_lamports))
            .and_then(|v| v.checked_add(self.protocol_fees_lamports))
            .and_then(|v| v.checked_add(self.creator_fees_lamports))
            .and_then(|v| v.checked_add(self.lp_fees_lamports))
            .and_then(|v| v.checked_add(self.block0_fees_lamports))
            .ok_or(EvidenceError::FeeOverflow)?;
        Ok(ValidatedExecutionEvidence { report: self })
    }
}

/// A complete round trip requires separately validated BUY and SELL legs.
/// SELL input must exactly equal the BUY output; no quote-derived token amount.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedRoundTrip {
    buy: ValidatedExecutionEvidence,
    sell: ValidatedExecutionEvidence,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PaperRoundTripAmounts {
    pub buy_input_sol: f64,
    /// Realized network, priority and Jito costs; excludes refundable rent.
    pub buy_fees_sol: f64,
    pub buy_rent_locked_sol: f64,
    pub bought_token_quantity: f64,
    pub sell_proceeds_sol: f64,
    /// Realized network, priority and Jito costs; excludes refundable rent.
    pub sell_fees_sol: f64,
    pub sell_rent_locked_sol: f64,
    pub total_rent_locked_sol: f64,
    pub sold_token_quantity: f64,
    pub net_pnl_sol: f64,
}

impl ValidatedRoundTrip {
    /// Convert validated raw deltas to PAPER units. Token transfer fees remain in
    /// token raw units and are not incorrectly added to lamport-denominated costs.
    pub fn paper_amounts(&self) -> Result<PaperRoundTripAmounts, EvidenceError> {
        // Account deltas are the actual quote debit/credit and therefore
        // already include Pump protocol/creator/LP/Block0 fees. Deduct only
        // costs charged outside those token-account deltas to avoid double counting.
        fn external_lamport_costs(report: &ExecutionEvidenceReport) -> Result<u64, EvidenceError> {
            report.network_fees_lamports.checked_add(report.priority_fees_lamports)
                .and_then(|v| v.checked_add(report.jito_tip_lamports))
                .ok_or(EvidenceError::FeeOverflow)
        }
        let buy = self.buy.report();
        let sell = self.sell.report();
        const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";
        if buy.quote_mint != WSOL_MINT || sell.quote_mint != WSOL_MINT
            || buy.quote_decimals != 9 || sell.quote_decimals != 9 {
            return Err(EvidenceError::UnsupportedQuoteAsset);
        }
        let token_scale = 10_f64.powi(buy.token_decimals as i32);
        let buy_input_sol = buy.input_amount_raw as f64 / 1_000_000_000.0;
        let buy_fees_sol = external_lamport_costs(buy)? as f64 / 1_000_000_000.0;
        let buy_rent_locked_sol = buy.rent_lamports as f64 / 1_000_000_000.0;
        let bought_token_quantity = buy.output_amount_raw as f64 / token_scale;
        let sell_proceeds_sol = sell.output_amount_raw as f64 / 1_000_000_000.0;
        let sell_fees_sol = external_lamport_costs(sell)? as f64 / 1_000_000_000.0;
        let sell_rent_locked_sol = sell.rent_lamports as f64 / 1_000_000_000.0;
        let total_rent_locked_sol = buy_rent_locked_sol + sell_rent_locked_sol;
        let sold_token_quantity = sell.input_amount_raw as f64 / token_scale;
        // Rent-exempt deposits remain wallet capital while the accounts exist.
        // They are reported separately and are not realized PnL costs until a
        // proven account close shows that some rent was not refunded.
        let net_pnl_sol = sell_proceeds_sol - sell_fees_sol - buy_input_sol - buy_fees_sol;
        let values = [buy_input_sol, buy_fees_sol, buy_rent_locked_sol,
                      bought_token_quantity, sell_proceeds_sol, sell_fees_sol,
                      sell_rent_locked_sol, total_rent_locked_sol,
                      sold_token_quantity, net_pnl_sol];
        if values.iter().any(|value| !value.is_finite())
            || buy_input_sol <= 0.0 || bought_token_quantity <= 0.0
            || sell_proceeds_sol <= 0.0 || sold_token_quantity <= 0.0 {
            return Err(EvidenceError::ZeroAmount);
        }
        Ok(PaperRoundTripAmounts {
            buy_input_sol, buy_fees_sol, buy_rent_locked_sol, bought_token_quantity,
            sell_proceeds_sol, sell_fees_sol, sell_rent_locked_sol, total_rent_locked_sol,
            sold_token_quantity, net_pnl_sol,
        })
    }

    pub fn validate(
        buy: ValidatedExecutionEvidence,
        sell: ValidatedExecutionEvidence,
    ) -> Result<Self, EvidenceError> {
        if buy.leg() != ExecutionLeg::Buy || sell.leg() != ExecutionLeg::Sell
            || buy.report.mint != sell.report.mint
            || sell.input_amount_raw() != buy.output_amount_raw()
            || buy.report.token_decimals != sell.report.token_decimals
            || buy.report.quote_mint != sell.report.quote_mint
            || buy.report.quote_decimals != sell.report.quote_decimals {
            return Err(EvidenceError::AccountDeltaNotVerified);
        }
        if buy.report.origin != sell.report.origin {
            return Err(EvidenceError::AccountDeltaNotVerified);
        }
        if buy.report.post_state_digest != sell.report.pre_state_digest
            || sell.report.simulated_slot < buy.report.simulated_slot {
            return Err(EvidenceError::StateContinuityMismatch);
        }
        if !matches!(buy.report.origin,
            SimulationOrigin::LocalDeterministicValidator |
            SimulationOrigin::LocalValidatorConfirmedExecution) {
            return Err(EvidenceError::UnsupportedOrigin);
        }
        Ok(Self { buy, sell })
    }
    pub fn buy(&self) -> &ValidatedExecutionEvidence { &self.buy }
    pub fn sell(&self) -> &ValidatedExecutionEvidence { &self.sell }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(leg: ExecutionLeg) -> ExecutionEvidenceReport {
        ExecutionEvidenceReport {
            origin: SimulationOrigin::LocalDeterministicValidator,
            leg,
            mint: "So11111111111111111111111111111111111111112".into(),
            quote_mint: "So11111111111111111111111111111111111111112".into(),
            quote_decimals: 9,
            transaction_digest: "a".repeat(64),
            pre_state_digest: if leg == ExecutionLeg::Buy { "b" } else { "c" }.repeat(64),
            post_state_digest: if leg == ExecutionLeg::Buy { "c" } else { "d" }.repeat(64),
            observed_slot: 100,
            simulated_slot: 100,
            blockhash_valid: true,
            transaction_built: true,
            simulation_succeeded: true,
            exact_account_delta_verified: true,
            input_amount_raw: if leg == ExecutionLeg::Buy { 5_000_000 } else { 123_456 },
            output_amount_raw: if leg == ExecutionLeg::Buy { 123_456 } else { 4_900_000 },
            token_decimals: 6,
            token_program_verified: true,
            network_fees_lamports: 5_000,
            priority_fees_lamports: 1_000,
            rent_lamports: 0,
            jito_tip_lamports: 0,
            protocol_fees_lamports: 0,
            creator_fees_lamports: 0,
            lp_fees_lamports: 0,
            block0_fees_lamports: 0,
            transfer_fee_raw: 0,
            quote_age_ms: 100,
            max_quote_age_ms: 2_000,
        }
    }

    #[test]
    fn validates_one_built_and_simulated_leg() {
        assert!(report(ExecutionLeg::Buy).validate().is_ok());
    }

    #[test]
    fn quote_only_cannot_become_execution_evidence() {
        let mut r = report(ExecutionLeg::Buy);
        r.transaction_built = false;
        assert_eq!(r.validate(), Err(EvidenceError::TransactionNotBuilt));
    }

    #[test]
    fn failed_simulation_fails_closed() {
        let mut r = report(ExecutionLeg::Buy);
        r.simulation_succeeded = false;
        assert_eq!(r.validate(), Err(EvidenceError::SimulationFailed));
    }

    #[test]
    fn unverified_token_delta_fails_closed() {
        let mut r = report(ExecutionLeg::Sell);
        r.exact_account_delta_verified = false;
        assert_eq!(r.validate(), Err(EvidenceError::AccountDeltaNotVerified));
    }

    #[test]
    fn stale_quote_fails_closed() {
        let mut r = report(ExecutionLeg::Buy);
        r.quote_age_ms = 2_001;
        assert_eq!(r.validate(), Err(EvidenceError::QuoteStale));
    }

    #[test]
    fn expired_blockhash_fails_closed() {
        let mut r = report(ExecutionLeg::Buy);
        r.blockhash_valid = false;
        assert_eq!(r.validate(), Err(EvidenceError::BlockhashExpired));
    }

    #[test]
    fn round_trip_requires_exact_buy_output_as_sell_input() {
        let buy = report(ExecutionLeg::Buy).validate().unwrap();
        let mut sell_report = report(ExecutionLeg::Sell);
        sell_report.input_amount_raw = 123_455;
        let sell = sell_report.validate().unwrap();
        assert_eq!(ValidatedRoundTrip::validate(buy, sell), Err(EvidenceError::AccountDeltaNotVerified));
    }

    #[test]
    fn round_trip_rejects_discontinuous_pool_state() {
        let buy = report(ExecutionLeg::Buy).validate().unwrap();
        let mut sell_report = report(ExecutionLeg::Sell);
        sell_report.pre_state_digest = "d".repeat(64);
        let sell = sell_report.validate().unwrap();
        assert_eq!(
            ValidatedRoundTrip::validate(buy, sell),
            Err(EvidenceError::StateContinuityMismatch)
        );
    }

    #[test]
    fn round_trip_rejects_backwards_simulation_slot() {
        let buy = report(ExecutionLeg::Buy).validate().unwrap();
        let mut sell_report = report(ExecutionLeg::Sell);
        sell_report.simulated_slot = 99;
        let sell = sell_report.validate().unwrap();
        assert_eq!(
            ValidatedRoundTrip::validate(buy, sell),
            Err(EvidenceError::StateContinuityMismatch)
        );
    }

    #[test]
    fn accepts_exact_round_trip() {
        let buy = report(ExecutionLeg::Buy).validate().unwrap();
        let sell = report(ExecutionLeg::Sell).validate().unwrap();
        assert!(ValidatedRoundTrip::validate(buy, sell).is_ok());
    }

    #[test]
    fn accepts_stateful_confirmed_local_validator_round_trip() {
        let mut buy_report = report(ExecutionLeg::Buy);
        let mut sell_report = report(ExecutionLeg::Sell);
        buy_report.origin = SimulationOrigin::LocalValidatorConfirmedExecution;
        sell_report.origin = SimulationOrigin::LocalValidatorConfirmedExecution;
        let buy = buy_report.validate().unwrap();
        let sell = sell_report.validate().unwrap();
        assert_eq!(
            ValidatedRoundTrip::validate(buy, sell).unwrap().buy().report().origin,
            SimulationOrigin::LocalValidatorConfirmedExecution,
        );
    }

    #[test]
    fn paper_round_trip_rejects_independent_rpc_only_origin() {
        let mut buy_report = report(ExecutionLeg::Buy);
        let mut sell_report = report(ExecutionLeg::Sell);
        buy_report.origin = SimulationOrigin::IndependentRpc;
        sell_report.origin = SimulationOrigin::IndependentRpc;
        let buy = buy_report.validate().unwrap();
        let sell = sell_report.validate().unwrap();
        assert_eq!(ValidatedRoundTrip::validate(buy, sell), Err(EvidenceError::UnsupportedOrigin));
    }

    #[test]
    fn token_transfer_fee_uses_raw_token_units_not_lamports() {
        let mut r = report(ExecutionLeg::Buy);
        r.transfer_fee_raw = r.output_amount_raw - 1;
        assert!(r.clone().validate().is_ok());
        r.transfer_fee_raw = u128::MAX;
        assert_eq!(r.validate(), Err(EvidenceError::TransferFeeExceedsAmount));
    }

    #[test]
    fn protocol_and_creator_fees_are_included_in_lamport_overflow_check() {
        let mut r = report(ExecutionLeg::Buy);
        r.protocol_fees_lamports = u64::MAX;
        r.creator_fees_lamports = 1;
        assert_eq!(r.validate(), Err(EvidenceError::FeeOverflow));
    }

    #[test]
    fn program_fees_are_not_double_counted_when_account_deltas_are_net() {
        let mut buy_report = report(ExecutionLeg::Buy);
        let mut sell_report = report(ExecutionLeg::Sell);
        buy_report.protocol_fees_lamports = 100_000;
        buy_report.creator_fees_lamports = 50_000;
        sell_report.lp_fees_lamports = 75_000;
        sell_report.block0_fees_lamports = 25_000;
        let round_trip = ValidatedRoundTrip::validate(
            buy_report.validate().unwrap(),
            sell_report.validate().unwrap(),
        ).unwrap();
        let amounts = round_trip.paper_amounts().unwrap();
        // Only network/priority costs (6,000 lamports per leg) are external
        // to the observed quote-account debit/credit.
        assert!((amounts.buy_fees_sol - 0.000006).abs() < 1e-12);
        assert!((amounts.sell_fees_sol - 0.000006).abs() < 1e-12);
        assert!((amounts.net_pnl_sol + 0.000112).abs() < 1e-12);
    }

    #[test]
    fn converts_validated_round_trip_into_paper_units_without_mixing_fee_units() {
        let mut buy_report = report(ExecutionLeg::Buy);
        let mut sell_report = report(ExecutionLeg::Sell);
        buy_report.transfer_fee_raw = 10;
        sell_report.transfer_fee_raw = 20;
        let round_trip = ValidatedRoundTrip::validate(
            buy_report.validate().unwrap(),
            sell_report.validate().unwrap(),
        ).unwrap();
        let amounts = round_trip.paper_amounts().unwrap();
        assert!((amounts.buy_input_sol - 0.005).abs() < 1e-12);
        assert!((amounts.buy_fees_sol - 0.000006).abs() < 1e-12);
        assert!((amounts.bought_token_quantity - 0.123456).abs() < 1e-12);
        assert!((amounts.sell_proceeds_sol - 0.0049).abs() < 1e-12);
        assert!((amounts.sell_fees_sol - 0.000006).abs() < 1e-12);
        assert!((amounts.sold_token_quantity - 0.123456).abs() < 1e-12);
        assert!((amounts.net_pnl_sol + 0.000112).abs() < 1e-12);
    }

    #[test]
    fn refundable_rent_is_reported_as_locked_capital_not_realized_loss() {
        let mut buy_report = report(ExecutionLeg::Buy);
        let sell_report = report(ExecutionLeg::Sell);
        buy_report.rent_lamports = 2_039_280;
        let round_trip = ValidatedRoundTrip::validate(
            buy_report.validate().unwrap(),
            sell_report.validate().unwrap(),
        ).unwrap();
        let amounts = round_trip.paper_amounts().unwrap();
        assert!((amounts.buy_fees_sol - 0.000006).abs() < 1e-12);
        assert!((amounts.buy_rent_locked_sol - 0.00203928).abs() < 1e-12);
        assert_eq!(amounts.sell_rent_locked_sol, 0.0);
        assert!((amounts.total_rent_locked_sol - 0.00203928).abs() < 1e-12);
        // Net PnL excludes the still-recoverable rent deposit.
        assert!((amounts.net_pnl_sol + 0.000112).abs() < 1e-12);
    }

    #[test]
    fn paper_conversion_rejects_non_wsol_quote_units() {
        let mut buy_report = report(ExecutionLeg::Buy);
        let mut sell_report = report(ExecutionLeg::Sell);
        let usdc = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
        buy_report.quote_mint = usdc.into();
        sell_report.quote_mint = usdc.into();
        buy_report.quote_decimals = 6;
        sell_report.quote_decimals = 6;
        let buy = buy_report.validate().unwrap();
        let sell = sell_report.validate().unwrap();
        let round_trip = ValidatedRoundTrip::validate(buy, sell).unwrap();
        assert_eq!(round_trip.paper_amounts(), Err(EvidenceError::UnsupportedQuoteAsset));
    }

    #[test]
    fn rejects_fee_overflow() {
        let mut r = report(ExecutionLeg::Buy);
        r.network_fees_lamports = u64::MAX;
        r.priority_fees_lamports = 1;
        assert_eq!(r.validate(), Err(EvidenceError::FeeOverflow));
    }
}
