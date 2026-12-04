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
    LocalDeterministicHarness,
    IndependentRpc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionEvidenceReport {
    pub(crate) origin: SimulationOrigin,
    pub(crate) leg: ExecutionLeg,
    pub(crate) mint: String,
    pub(crate) transaction_digest: String,
    pub(crate) pre_state_digest: String,
    pub(crate) post_state_digest: String,
    pub(crate) observed_slot: u64,
    pub(crate) simulated_slot: u64,
    pub(crate) blockhash_valid: bool,
    pub(crate) transaction_built: bool,
    pub(crate) simulation_succeeded: bool,
    pub(crate) exact_account_delta_verified: bool,
    pub(crate) input_amount_raw: u128,
    pub(crate) output_amount_raw: u128,
    pub(crate) token_decimals: u8,
    pub(crate) token_program_verified: bool,
    pub(crate) network_fees_lamports: u64,
    pub(crate) priority_fees_lamports: u64,
    pub(crate) rent_lamports: u64,
    pub(crate) transfer_fees_lamports: u64,
    /// Token-denominated transfer fee; kept separate from lamport network fees.
    pub(crate) transfer_fee_amount_raw: u128,
    pub(crate) quote_age_ms: u64,
    pub(crate) max_quote_age_ms: u64,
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
            || !self.mint.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(EvidenceError::InvalidMint);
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
        if self.observed_slot == 0 || self.simulated_slot == 0
            || self.simulated_slot > self.observed_slot
            || self.observed_slot - self.simulated_slot > 2 {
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
        if self.max_quote_age_ms == 0 || self.quote_age_ms > self.max_quote_age_ms {
            return Err(EvidenceError::QuoteStale);
        }
        self.network_fees_lamports.checked_add(self.priority_fees_lamports)
            .and_then(|v| v.checked_add(self.rent_lamports))
            .and_then(|v| v.checked_add(self.transfer_fees_lamports))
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

impl ValidatedRoundTrip {
    pub fn validate(
        buy: ValidatedExecutionEvidence,
        sell: ValidatedExecutionEvidence,
    ) -> Result<Self, EvidenceError> {
        if buy.leg() != ExecutionLeg::Buy || sell.leg() != ExecutionLeg::Sell
            || buy.report.mint != sell.report.mint
            || sell.input_amount_raw() != buy.output_amount_raw() {
            return Err(EvidenceError::AccountDeltaNotVerified);
        }
        if buy.report.origin != sell.report.origin {
            return Err(EvidenceError::AccountDeltaNotVerified);
        }
        if buy.report.post_state_digest != sell.report.pre_state_digest
            || sell.report.simulated_slot < buy.report.simulated_slot {
            return Err(EvidenceError::StateContinuityMismatch);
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
            origin: SimulationOrigin::LocalDeterministicHarness,
            leg,
            mint: "So11111111111111111111111111111111111111112".into(),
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
            transfer_fees_lamports: 0,
            transfer_fee_amount_raw: 0,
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
    fn accepts_exact_round_trip() {
        let buy = report(ExecutionLeg::Buy).validate().unwrap();
        let sell = report(ExecutionLeg::Sell).validate().unwrap();
        assert!(ValidatedRoundTrip::validate(buy, sell).is_ok());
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
    fn rejects_fee_overflow() {
        let mut r = report(ExecutionLeg::Buy);
        r.network_fees_lamports = u64::MAX;
        r.priority_fees_lamports = 1;
        assert_eq!(r.validate(), Err(EvidenceError::FeeOverflow));
    }
}
