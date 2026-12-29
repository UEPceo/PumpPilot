//! Mainnet LIVE execution contract: arming permit, fail-closed gate, phase
//! state machine and the Mainnet submission capability.
//!
//! This module is the Mainnet equivalent of the Devnet submission contract in
//! `execution_backend`. It contains no RPC, signing or broadcast code: the
//! Rust engine has no network dependencies by design. The Python collector
//! owns RPC/Turnkey work (`collector/live_execution.py`) and must present a
//! permit built from the durable gate state (`collector/live_gates.py`) for
//! every step. Nothing here can execute on its own.
//!
//! Invariants:
//! - A Mainnet intent is valid only together with a live permit
//!   (`validate_live_intent`); the plain `ExecutionIntent::validate` still
//!   rejects Mainnet, so PAPER/Devnet call sites cannot drift into LIVE.
//! - The permit binds the exact mainnet-beta genesis hash, the armed state,
//!   the released kill switch, the per-trade cap and an expiry slot.
//! - The phase machine only moves forward through
//!   planned -> signed -> simulated -> broadcast -> finalized -> reconciled,
//!   with `failed` before broadcast and `unknown` after it. A retry never
//!   re-broadcasts: it resumes from the stored phase.

use crate::execution_backend::{
    BackendError, BuiltTransaction, ExecutionCluster, ExecutionIntent, ReconciliationReceipt,
    SimulationReceipt, SubmissionReceipt,
};

/// Mainnet-beta genesis hash. Any other genesis hash is a different cluster
/// and can never satisfy a Mainnet permit.
pub const MAINNET_GENESIS_HASH: &str = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d";

/// How long a permit stays valid, in slots (~400ms each). A permit is built
/// from a fresh gate read immediately before signing; it must not outlive the
/// blockhash window it was issued for.
pub const PERMIT_MAX_VALID_SLOTS: u64 = 150;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveGateError {
    NotArmed,
    KillSwitchEngaged,
    LimitsMissing,
    ClusterMismatch,
    GenesisMismatch,
    AmountExceedsMaxTrade,
    PermitExpired,
    PermitMissing,
}

impl std::fmt::Display for LiveGateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for LiveGateError {}

/// Explicit, Mainnet-only operator permit. There is intentionally no
/// implicit/default constructor: the caller must supply every field from a
/// fresh gate read, and the permit expires by slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MainnetSubmissionPermit {
    pub operator_armed: bool,
    pub kill_switch_disengaged: bool,
    pub expected_genesis_hash: String,
    pub max_trade_lamports: u64,
    pub max_open_positions: u32,
    /// Last slot at which this permit may be used (inclusive).
    pub valid_until_slot: u64,
}

impl MainnetSubmissionPermit {
    pub fn validate(
        &self,
        cluster: ExecutionCluster,
        current_slot: u64,
    ) -> Result<(), LiveGateError> {
        if cluster != ExecutionCluster::MainnetBeta {
            return Err(LiveGateError::ClusterMismatch);
        }
        if !self.operator_armed {
            return Err(LiveGateError::NotArmed);
        }
        if !self.kill_switch_disengaged {
            return Err(LiveGateError::KillSwitchEngaged);
        }
        if self.expected_genesis_hash != MAINNET_GENESIS_HASH {
            return Err(LiveGateError::GenesisMismatch);
        }
        if self.max_trade_lamports == 0 || self.max_open_positions == 0 {
            return Err(LiveGateError::LimitsMissing);
        }
        if current_slot == 0 || current_slot > self.valid_until_slot {
            return Err(LiveGateError::PermitExpired);
        }
        Ok(())
    }
}

/// A Mainnet intent is valid only with a live permit. This is the only
/// constructor of Mainnet validity in the engine; `ExecutionIntent::validate`
/// still rejects Mainnet on its own.
pub fn validate_live_intent(
    intent: &ExecutionIntent,
    permit: &MainnetSubmissionPermit,
    current_slot: u64,
) -> Result<(), BackendError> {
    // Any permit failure means this Mainnet intent is unsupported here.
    permit
        .validate(intent.cluster, current_slot)
        .map_err(|_| BackendError::UnsupportedCluster)?;
    if intent.cluster != ExecutionCluster::MainnetBeta {
        return Err(BackendError::UnsupportedCluster);
    }
    intent.validate_fields()?;
    if intent.input_amount_raw > u128::from(permit.max_trade_lamports) {
        return Err(BackendError::InvalidIntent);
    }
    Ok(())
}

/// Pure gate evaluation over durable state, mirroring `collector/live_gates.py`.
/// Returns the first denial, or `Ok(())` when every precondition holds.
pub fn evaluate_live_gate(
    mode_armed: bool,
    armed_by_user: bool,
    cluster_mainnet: bool,
    limits_configured: bool,
    amount_lamports: u64,
    max_trade_lamports: u64,
    kill_switch_engaged: bool,
) -> Result<(), LiveGateError> {
    if !mode_armed || !armed_by_user {
        return Err(LiveGateError::NotArmed);
    }
    if !cluster_mainnet {
        return Err(LiveGateError::ClusterMismatch);
    }
    if !limits_configured || max_trade_lamports == 0 {
        return Err(LiveGateError::LimitsMissing);
    }
    if amount_lamports == 0 || amount_lamports > max_trade_lamports {
        return Err(LiveGateError::AmountExceedsMaxTrade);
    }
    if kill_switch_engaged {
        return Err(LiveGateError::KillSwitchEngaged);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveExecutionPhase {
    Planned,
    Signed,
    Simulated,
    Broadcast,
    Finalized,
    Reconciled,
    Failed,
    Unknown,
}

impl LiveExecutionPhase {
    pub fn allowed_next(self) -> &'static [LiveExecutionPhase] {
        use LiveExecutionPhase::*;
        match self {
            Planned => &[Signed, Failed, Unknown],
            Signed => &[Simulated, Failed, Unknown],
            Simulated => &[Broadcast, Failed, Unknown],
            Broadcast => &[Finalized, Failed, Unknown],
            Finalized => &[Reconciled, Unknown],
            Reconciled => &[],
            Failed => &[],
            Unknown => &[Finalized, Failed],
        }
    }

    pub fn can_transition_to(self, next: LiveExecutionPhase) -> bool {
        self.allowed_next().contains(&next)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveExecutionState {
    pub phase: LiveExecutionPhase,
    pub signature: Option<String>,
    pub failure_code: Option<String>,
}

impl LiveExecutionState {
    pub fn new() -> Self {
        Self {
            phase: LiveExecutionPhase::Planned,
            signature: None,
            failure_code: None,
        }
    }

    pub fn transition(&mut self, next: LiveExecutionPhase) -> Result<(), LiveGateError> {
        if self.phase == next {
            return Ok(());
        }
        if !self.phase.can_transition_to(next) {
            return Err(LiveGateError::PermitMissing);
        }
        self.phase = next;
        Ok(())
    }
}

impl Default for LiveExecutionState {
    fn default() -> Self {
        Self::new()
    }
}

/// Simulation validation bound to a Mainnet permit. Mirrors
/// `SimulationReceipt::validate_for`, which cannot accept Mainnet intents.
pub fn validate_live_simulation(
    intent: &ExecutionIntent,
    transaction: &BuiltTransaction,
    simulation: &SimulationReceipt,
    permit: &MainnetSubmissionPermit,
    current_slot: u64,
) -> Result<(), BackendError> {
    validate_live_intent(intent, permit, current_slot)?;
    transaction.validate_for(intent)?;
    if simulation.cluster != intent.cluster
        || simulation.message_digest != transaction.message_digest
    {
        return Err(BackendError::DigestMismatch);
    }
    if !simulation.succeeded {
        return Err(BackendError::SimulationFailed);
    }
    if !simulation.exact_account_deltas_verified
        || simulation.input_amount_raw != intent.input_amount_raw
        || simulation.output_amount_raw < intent.minimum_output_raw
    {
        return Err(BackendError::AccountDeltaUnverified);
    }
    if simulation.simulation_slot < intent.recent_state_slot
        || simulation.simulation_slot > intent.expiry_slot
    {
        return Err(BackendError::StaleSimulation);
    }
    Ok(())
}

/// Final reconciliation bound to a Mainnet permit. Mirrors
/// `ReconciliationReceipt::validate_against`.
pub fn validate_live_reconciliation(
    intent: &ExecutionIntent,
    transaction: &BuiltTransaction,
    simulation: &SimulationReceipt,
    reconciliation: &ReconciliationReceipt,
    permit: &MainnetSubmissionPermit,
    current_slot: u64,
) -> Result<(), BackendError> {
    validate_live_simulation(intent, transaction, simulation, permit, current_slot)?;
    if reconciliation.cluster != intent.cluster
        || reconciliation.message_digest != transaction.message_digest
        || reconciliation.idempotency_key != intent.idempotency_key
    {
        return Err(BackendError::DigestMismatch);
    }
    if !reconciliation.finalized {
        return Err(BackendError::ReconciliationNotFinal);
    }
    if reconciliation.input_debit_raw != simulation.input_amount_raw
        || reconciliation.output_credit_raw != simulation.output_amount_raw
        || reconciliation.network_fee_lamports != simulation.network_fee_lamports
        || reconciliation.priority_fee_lamports != simulation.priority_fee_lamports
        || reconciliation.rent_lamports != simulation.rent_lamports
        || reconciliation.transfer_fee_raw != simulation.transfer_fee_raw
    {
        return Err(BackendError::ReconciliationMismatch);
    }
    Ok(())
}

/// Submission is a separate capability from quote/build/simulate/reconcile.
/// A backend must opt into this trait and still require an explicit Mainnet
/// permit built from a fresh gate read. No implicit constructor exists.
pub trait MainnetExecutionSubmitBackend: Send + Sync {
    fn submit_mainnet(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
        simulation: &SimulationReceipt,
        permit: &MainnetSubmissionPermit,
        current_slot: u64,
    ) -> Result<SubmissionReceipt, BackendError>;

    fn reconcile_finalized_mainnet(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
        signature: &str,
    ) -> Result<ReconciliationReceipt, BackendError>;
}

impl SubmissionReceipt {
    /// Validate immediate Mainnet RPC acceptance against the exact transaction
    /// and successful simulation under a live permit. Finality is proven by a
    /// separate reconciliation. Mirrors the Devnet `validate_for`.
    pub fn validate_for_mainnet(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
        simulation: &SimulationReceipt,
        permit: &MainnetSubmissionPermit,
        current_slot: u64,
    ) -> Result<(), BackendError> {
        validate_live_intent(intent, permit, current_slot)?;
        transaction.validate_for(intent)?;
        validate_live_simulation(intent, transaction, simulation, permit, current_slot)?;
        if intent.cluster != ExecutionCluster::MainnetBeta
            || self.cluster != ExecutionCluster::MainnetBeta
            || self.message_digest != transaction.message_digest
        {
            return Err(BackendError::DigestMismatch);
        }
        if !self.accepted {
            return Err(BackendError::SubmissionRejected);
        }
        if self.finalized
            || self.signature.len() < 64
            || self.signature.len() > 88
            || !self.signature.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() && !matches!(byte, b'0' | b'O' | b'I' | b'l')
            })
        {
            return Err(BackendError::InvalidSubmissionReceipt);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution_backend::ExecutionLeg;

    fn permit() -> MainnetSubmissionPermit {
        MainnetSubmissionPermit {
            operator_armed: true,
            kill_switch_disengaged: true,
            expected_genesis_hash: MAINNET_GENESIS_HASH.into(),
            max_trade_lamports: 1_000_000,
            max_open_positions: 1,
            valid_until_slot: 1_000,
        }
    }

    fn intent() -> ExecutionIntent {
        ExecutionIntent {
            leg: ExecutionLeg::Buy,
            cluster: ExecutionCluster::MainnetBeta,
            mint: "So11111111111111111111111111111111111111112".into(),
            owner: "11111111111111111111111111111111".into(),
            input_amount_raw: 1_000_000,
            minimum_output_raw: 900_000,
            expected_program_ids: vec!["11111111111111111111111111111111".into()],
            recent_state_slot: 10,
            expiry_slot: 12,
            idempotency_key: "live-buy-test-1".into(),
        }
    }

    fn transaction(intent: &ExecutionIntent) -> BuiltTransaction {
        let serialized_transaction = vec![1, 2, 3];
        let message_digest = crate::paper_ledger_client::sha256_hex(&serialized_transaction);
        BuiltTransaction {
            cluster: intent.cluster,
            message_digest,
            serialized_transaction,
            required_signers: vec![intent.owner.clone()],
            invoked_program_ids: intent.expected_program_ids.clone(),
            last_valid_block_height: 100,
        }
    }

    fn simulation(intent: &ExecutionIntent, tx: &BuiltTransaction) -> SimulationReceipt {
        SimulationReceipt {
            cluster: intent.cluster,
            message_digest: tx.message_digest.clone(),
            simulation_slot: 11,
            succeeded: true,
            exact_account_deltas_verified: true,
            input_amount_raw: intent.input_amount_raw,
            output_amount_raw: 950_000,
            network_fee_lamports: 5_000,
            priority_fee_lamports: 1_000,
            rent_lamports: 0,
            transfer_fee_raw: 10_000,
        }
    }

    #[test]
    fn mainnet_intent_requires_a_live_permit_and_plain_validate_still_rejects() {
        let value = intent();
        assert_eq!(value.validate(), Err(BackendError::UnsupportedCluster));
        assert!(validate_live_intent(&value, &permit(), 11).is_ok());
        assert_eq!(
            validate_live_intent(&value, &permit(), 1_001),
            Err(BackendError::UnsupportedCluster)
        );
        let mut too_big = value.clone();
        too_big.input_amount_raw = 1_000_001;
        assert_eq!(
            validate_live_intent(&too_big, &permit(), 11),
            Err(BackendError::InvalidIntent)
        );
        let mut devnet = value;
        devnet.cluster = ExecutionCluster::Devnet;
        assert_eq!(
            validate_live_intent(&devnet, &permit(), 11),
            Err(BackendError::UnsupportedCluster)
        );
    }

    #[test]
    fn mainnet_permit_rejects_unarmed_killed_wrong_genesis_and_zero_limits() {
        let base = permit();
        let mut unarmed = base.clone();
        unarmed.operator_armed = false;
        assert_eq!(
            unarmed.validate(ExecutionCluster::MainnetBeta, 11),
            Err(LiveGateError::NotArmed)
        );
        let mut killed = base.clone();
        killed.kill_switch_disengaged = false;
        assert_eq!(
            killed.validate(ExecutionCluster::MainnetBeta, 11),
            Err(LiveGateError::KillSwitchEngaged)
        );
        let mut wrong_genesis = base.clone();
        wrong_genesis.expected_genesis_hash = "devnet".into();
        assert_eq!(
            wrong_genesis.validate(ExecutionCluster::MainnetBeta, 11),
            Err(LiveGateError::GenesisMismatch)
        );
        let mut no_limit = base.clone();
        no_limit.max_trade_lamports = 0;
        assert_eq!(
            no_limit.validate(ExecutionCluster::MainnetBeta, 11),
            Err(LiveGateError::LimitsMissing)
        );
        assert_eq!(
            base.validate(ExecutionCluster::Devnet, 11),
            Err(LiveGateError::ClusterMismatch)
        );
        assert!(base.validate(ExecutionCluster::MainnetBeta, 1_000).is_ok());
        assert_eq!(
            base.validate(ExecutionCluster::MainnetBeta, 1_001),
            Err(LiveGateError::PermitExpired)
        );
    }

    #[test]
    fn gate_evaluation_denies_in_order_and_accepts_armed_released_state() {
        assert_eq!(
            evaluate_live_gate(false, true, true, true, 100, 1_000, false),
            Err(LiveGateError::NotArmed)
        );
        assert_eq!(
            evaluate_live_gate(true, true, false, true, 100, 1_000, false),
            Err(LiveGateError::ClusterMismatch)
        );
        assert_eq!(
            evaluate_live_gate(true, true, true, false, 100, 0, false),
            Err(LiveGateError::LimitsMissing)
        );
        assert_eq!(
            evaluate_live_gate(true, true, true, true, 1_001, 1_000, false),
            Err(LiveGateError::AmountExceedsMaxTrade)
        );
        assert_eq!(
            evaluate_live_gate(true, true, true, true, 100, 1_000, true),
            Err(LiveGateError::KillSwitchEngaged)
        );
        assert!(evaluate_live_gate(true, true, true, true, 100, 1_000, false).is_ok());
    }

    #[test]
    fn phase_machine_only_moves_forward_and_never_rebroadcasts() {
        use LiveExecutionPhase::*;
        let mut state = LiveExecutionState::new();
        assert_eq!(state.phase, Planned);
        assert!(state.transition(Signed).is_ok());
        assert!(state.transition(Simulated).is_ok());
        assert!(state.transition(Planned).is_err());
        assert!(state.transition(Broadcast).is_ok());
        assert!(state.transition(Simulated).is_err());
        assert!(state.transition(Finalized).is_ok());
        assert!(state.transition(Reconciled).is_ok());
        assert!(state.transition(Finalized).is_err());
        let mut failed = LiveExecutionState::new();
        assert!(failed.transition(Failed).is_ok());
        assert!(failed.transition(Signed).is_err());
        let mut unknown = LiveExecutionState::new();
        assert!(unknown.transition(Unknown).is_ok());
        assert!(unknown.transition(Finalized).is_ok());
        assert!(unknown.transition(Reconciled).is_ok());
    }

    #[test]
    fn mainnet_submission_receipt_is_bound_to_permit_simulation_and_digest() {
        let value = intent();
        let tx = transaction(&value);
        let sim = simulation(&value, &tx);
        let receipt = SubmissionReceipt {
            cluster: ExecutionCluster::MainnetBeta,
            message_digest: tx.message_digest.clone(),
            signature: "1".repeat(64),
            accepted: true,
            finalized: false,
        };
        assert!(receipt
            .validate_for_mainnet(&value, &tx, &sim, &permit(), 11)
            .is_ok());
        let mut wrong_digest = receipt.clone();
        wrong_digest.message_digest = "0".repeat(64);
        assert_eq!(
            wrong_digest.validate_for_mainnet(&value, &tx, &sim, &permit(), 11),
            Err(BackendError::DigestMismatch)
        );
        let mut rejected = receipt.clone();
        rejected.accepted = false;
        assert_eq!(
            rejected.validate_for_mainnet(&value, &tx, &sim, &permit(), 11),
            Err(BackendError::SubmissionRejected)
        );
        let mut premature = receipt.clone();
        premature.finalized = true;
        assert_eq!(
            premature.validate_for_mainnet(&value, &tx, &sim, &permit(), 11),
            Err(BackendError::InvalidSubmissionReceipt)
        );
        let unarmed = MainnetSubmissionPermit {
            operator_armed: false,
            ..permit()
        };
        assert_eq!(
            receipt.validate_for_mainnet(&value, &tx, &sim, &unarmed, 11),
            Err(BackendError::UnsupportedCluster)
        );
    }

    #[test]
    fn live_simulation_and_reconciliation_require_permit_and_exact_deltas() {
        let value = intent();
        let tx = transaction(&value);
        let sim = simulation(&value, &tx);
        assert!(validate_live_simulation(&value, &tx, &sim, &permit(), 11).is_ok());
        let mut stale = sim.clone();
        stale.simulation_slot = 13;
        assert_eq!(
            validate_live_simulation(&value, &tx, &stale, &permit(), 11),
            Err(BackendError::StaleSimulation)
        );
        let reconciliation = ReconciliationReceipt {
            cluster: value.cluster,
            message_digest: tx.message_digest.clone(),
            finalized: true,
            idempotency_key: value.idempotency_key.clone(),
            input_debit_raw: sim.input_amount_raw,
            output_credit_raw: sim.output_amount_raw,
            network_fee_lamports: sim.network_fee_lamports,
            priority_fee_lamports: sim.priority_fee_lamports,
            rent_lamports: sim.rent_lamports,
            transfer_fee_raw: sim.transfer_fee_raw,
        };
        assert!(
            validate_live_reconciliation(&value, &tx, &sim, &reconciliation, &permit(), 11).is_ok()
        );
        let mut wrong = reconciliation;
        wrong.output_credit_raw -= 1;
        assert_eq!(
            validate_live_reconciliation(&value, &tx, &sim, &wrong, &permit(), 11),
            Err(BackendError::ReconciliationMismatch)
        );
    }
}
