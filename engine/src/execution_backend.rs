//! Typed execution-backend boundary shared by PAPER, local-validator and Devnet.
//!
//! The trait intentionally has no signing or broadcast method. A quote provider
//! cannot implement a validated fill: callers must obtain a built transaction,
//! a successful cluster-bound simulation and exact account-delta reconciliation.
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionCluster {
    DeterministicFixture,
    LocalValidator,
    Devnet,
    MainnetBeta,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionLeg {
    Buy,
    Sell,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionIntent {
    pub leg: ExecutionLeg,
    pub cluster: ExecutionCluster,
    pub mint: String,
    pub owner: String,
    pub input_amount_raw: u128,
    pub minimum_output_raw: u128,
    pub expected_program_ids: Vec<String>,
    pub recent_state_slot: u64,
    pub expiry_slot: u64,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuiltTransaction {
    pub cluster: ExecutionCluster,
    pub message_digest: String,
    pub serialized_transaction: Vec<u8>,
    pub required_signers: Vec<String>,
    pub invoked_program_ids: Vec<String>,
    pub last_valid_block_height: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimulationReceipt {
    pub cluster: ExecutionCluster,
    pub message_digest: String,
    pub simulation_slot: u64,
    pub succeeded: bool,
    pub exact_account_deltas_verified: bool,
    pub input_amount_raw: u128,
    pub output_amount_raw: u128,
    pub network_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub rent_lamports: u64,
    pub transfer_fee_raw: u128,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconciliationReceipt {
    pub cluster: ExecutionCluster,
    pub message_digest: String,
    pub finalized: bool,
    pub idempotency_key: String,
    pub input_debit_raw: u128,
    pub output_credit_raw: u128,
    pub network_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub rent_lamports: u64,
    pub transfer_fee_raw: u128,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackendError {
    InvalidIntent,
    UnsupportedCluster,
    TransactionNotBuilt,
    DigestMismatch,
    SimulationFailed,
    AccountDeltaUnverified,
    StaleSimulation,
    ReconciliationNotFinal,
    ReconciliationMismatch,
    DuplicateIdempotencyKey,
    BackendUnavailable,
    SubmissionRejected,
    InvalidSubmissionReceipt,
}

impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for BackendError {}

impl ExecutionIntent {
    /// Field-level validation shared by every cluster. It deliberately does
    /// not decide whether the cluster itself is supported: `validate`
    /// rejects Mainnet, while the live path validates through
    /// `live_execution::validate_live_intent` with a Mainnet permit.
    pub fn validate_fields(&self) -> Result<(), BackendError> {
        if self.mint.len() < 32 || self.mint.len() > 44
            || self.owner.len() < 32 || self.owner.len() > 44
            || self.input_amount_raw == 0 || self.minimum_output_raw == 0
            || self.expected_program_ids.is_empty()
            || self.expected_program_ids.iter().any(|id| id.len() < 32 || id.len() > 44
                || !id.bytes().all(|b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'O' | b'I' | b'l')))
            || !self.mint.bytes().all(|b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'O' | b'I' | b'l'))
            || !self.owner.bytes().all(|b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'O' | b'I' | b'l'))
            || self.recent_state_slot == 0 || self.expiry_slot < self.recent_state_slot
            || self.idempotency_key.trim().is_empty() {
            return Err(BackendError::InvalidIntent);
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), BackendError> {
        self.validate_fields()?;
        if self.cluster == ExecutionCluster::MainnetBeta {
            // Mainnet has no implementation in this contract. Do not silently
            // route it through a local or Devnet adapter.
            return Err(BackendError::UnsupportedCluster);
        }
        Ok(())
    }
}

impl BuiltTransaction {
    pub fn validate_for(&self, intent: &ExecutionIntent) -> Result<(), BackendError> {
        if self.cluster != intent.cluster || self.serialized_transaction.is_empty()
            || self.message_digest.len() != 64
            || !self.message_digest.bytes().all(|b| b.is_ascii_hexdigit())
            || self.required_signers.is_empty() || self.invoked_program_ids.is_empty()
            || self.last_valid_block_height == 0 {
            return Err(BackendError::TransactionNotBuilt);
        }
        if crate::paper_ledger_client::sha256_hex(&self.serialized_transaction) != self.message_digest {
            return Err(BackendError::DigestMismatch);
        }
        if !self.required_signers.iter().any(|signer| signer == &intent.owner)
            || self.invoked_program_ids.iter().any(|program| !intent.expected_program_ids.contains(program))
            || intent.expected_program_ids.iter().any(|program| !self.invoked_program_ids.contains(program)) {
            return Err(BackendError::InvalidIntent);
        }
        Ok(())
    }
}

impl SimulationReceipt {
    pub fn validate_for(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
    ) -> Result<(), BackendError> {
        intent.validate()?;
        transaction.validate_for(intent)?;
        if self.cluster != intent.cluster || self.message_digest != transaction.message_digest {
            return Err(BackendError::DigestMismatch);
        }
        if !self.succeeded {
            return Err(BackendError::SimulationFailed);
        }
        if !self.exact_account_deltas_verified || self.input_amount_raw != intent.input_amount_raw
            || self.output_amount_raw < intent.minimum_output_raw {
            return Err(BackendError::AccountDeltaUnverified);
        }
        if self.simulation_slot < intent.recent_state_slot
            || self.simulation_slot > intent.expiry_slot {
            return Err(BackendError::StaleSimulation);
        }
        Ok(())
    }
}

impl ReconciliationReceipt {
    pub fn validate_against(
        &self,
        intent: &ExecutionIntent,
        simulation: &SimulationReceipt,
        transaction: &BuiltTransaction,
    ) -> Result<(), BackendError> {
        intent.validate()?;
        transaction.validate_for(intent)?;
        simulation.validate_for(intent, transaction)?;
        if self.cluster != intent.cluster || self.message_digest != transaction.message_digest
            || self.idempotency_key != intent.idempotency_key {
            return Err(BackendError::DigestMismatch);
        }
        if !self.finalized {
            return Err(BackendError::ReconciliationNotFinal);
        }
        if self.input_debit_raw != simulation.input_amount_raw
            || self.output_credit_raw != simulation.output_amount_raw
            || self.network_fee_lamports != simulation.network_fee_lamports
            || self.priority_fee_lamports != simulation.priority_fee_lamports
            || self.rent_lamports != simulation.rent_lamports
            || self.transfer_fee_raw != simulation.transfer_fee_raw {
            return Err(BackendError::ReconciliationMismatch);
        }
        Ok(())
    }
}


/// Deterministic virtual-lab backend. It is intentionally restricted to
/// DeterministicFixture and cannot sign or broadcast any transaction.
#[derive(Clone, Debug)]
pub struct DeterministicFixtureBackend {
    pub simulation_slot: u64,
    pub network_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub rent_lamports: u64,
    pub transfer_fee_raw: u128,
}

impl DeterministicFixtureBackend {
    pub fn new(simulation_slot: u64) -> Result<Self, BackendError> {
        if simulation_slot == 0 { return Err(BackendError::InvalidIntent); }
        Ok(Self {
            simulation_slot,
            network_fee_lamports: 5_000,
            priority_fee_lamports: 0,
            rent_lamports: 0,
            transfer_fee_raw: 0,
        })
    }
}

impl ExecutionBackend for DeterministicFixtureBackend {
    fn cluster(&self) -> ExecutionCluster { ExecutionCluster::DeterministicFixture }

    fn build(&self, intent: &ExecutionIntent) -> Result<BuiltTransaction, BackendError> {
        intent.validate()?;
        if intent.cluster != ExecutionCluster::DeterministicFixture
            || self.simulation_slot < intent.recent_state_slot
            || self.simulation_slot > intent.expiry_slot {
            return Err(BackendError::UnsupportedCluster);
        }
        let serialized_transaction = format!("fixture-v1:{intent:?}").into_bytes();
        let message_digest = crate::paper_ledger_client::sha256_hex(&serialized_transaction);
        Ok(BuiltTransaction {
            cluster: ExecutionCluster::DeterministicFixture,
            message_digest,
            serialized_transaction,
            required_signers: vec![intent.owner.clone()],
            invoked_program_ids: intent.expected_program_ids.clone(),
            last_valid_block_height: intent.expiry_slot,
        })
    }

    fn simulate(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
    ) -> Result<SimulationReceipt, BackendError> {
        transaction.validate_for(intent)?;
        if intent.cluster != ExecutionCluster::DeterministicFixture
            || self.cluster() != transaction.cluster {
            return Err(BackendError::UnsupportedCluster);
        }
        let receipt = SimulationReceipt {
            cluster: ExecutionCluster::DeterministicFixture,
            message_digest: transaction.message_digest.clone(),
            simulation_slot: self.simulation_slot,
            succeeded: true,
            exact_account_deltas_verified: true,
            input_amount_raw: intent.input_amount_raw,
            output_amount_raw: intent.minimum_output_raw,
            network_fee_lamports: self.network_fee_lamports,
            priority_fee_lamports: self.priority_fee_lamports,
            rent_lamports: self.rent_lamports,
            transfer_fee_raw: self.transfer_fee_raw,
        };
        receipt.validate_for(intent, transaction)?;
        Ok(receipt)
    }

    fn reconcile(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
    ) -> Result<ReconciliationReceipt, BackendError> {
        let simulation = self.simulate(intent, transaction)?;
        let receipt = ReconciliationReceipt {
            cluster: ExecutionCluster::DeterministicFixture,
            message_digest: transaction.message_digest.clone(),
            finalized: true,
            idempotency_key: intent.idempotency_key.clone(),
            input_debit_raw: simulation.input_amount_raw,
            output_credit_raw: simulation.output_amount_raw,
            network_fee_lamports: simulation.network_fee_lamports,
            priority_fee_lamports: simulation.priority_fee_lamports,
            rent_lamports: simulation.rent_lamports,
            transfer_fee_raw: simulation.transfer_fee_raw,
        };
        receipt.validate_against(intent, &simulation, transaction)?;
        Ok(receipt)
    }
}

/// Backends implement construction, simulation and read-only reconciliation.
/// Broadcasting is deliberately a separate, not-yet-implemented capability.
pub trait ExecutionBackend: Send + Sync {
    fn cluster(&self) -> ExecutionCluster;
    fn build(&self, intent: &ExecutionIntent) -> Result<BuiltTransaction, BackendError>;
    fn simulate(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
    ) -> Result<SimulationReceipt, BackendError>;
    fn reconcile(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
    ) -> Result<ReconciliationReceipt, BackendError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent() -> ExecutionIntent {
        ExecutionIntent {
            leg: ExecutionLeg::Buy,
            cluster: ExecutionCluster::LocalValidator,
            mint: "So11111111111111111111111111111111111111112".into(),
            owner: "11111111111111111111111111111111".into(),
            input_amount_raw: 1_000_000,
            minimum_output_raw: 900_000,
            expected_program_ids: vec!["11111111111111111111111111111111".into()],
            recent_state_slot: 10,
            expiry_slot: 12,
            idempotency_key: "paper-buy-test-1".into(),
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

    fn simulation(intent: &ExecutionIntent) -> SimulationReceipt {
        SimulationReceipt {
            cluster: intent.cluster,
            message_digest: crate::paper_ledger_client::sha256_hex(&[1, 2, 3]),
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
    fn deterministic_fixture_backend_completes_typed_build_simulate_reconcile() {
        let mut value = intent();
        value.cluster = ExecutionCluster::DeterministicFixture;
        let backend = DeterministicFixtureBackend::new(11).unwrap();
        let tx = backend.build(&value).unwrap();
        let simulation = backend.simulate(&value, &tx).unwrap();
        let reconciliation = backend.reconcile(&value, &tx).unwrap();
        assert_eq!(simulation.output_amount_raw, value.minimum_output_raw);
        assert!(simulation.exact_account_deltas_verified);
        assert!(reconciliation.finalized);
        assert_eq!(reconciliation.idempotency_key, value.idempotency_key);
        assert_eq!(reconciliation.message_digest, tx.message_digest);
    }

    #[test]
    fn deterministic_fixture_backend_rejects_localnet_devnet_and_mainnet_intents() {
        let backend = DeterministicFixtureBackend::new(11).unwrap();
        for cluster in [ExecutionCluster::LocalValidator, ExecutionCluster::Devnet, ExecutionCluster::MainnetBeta] {
            let mut value = intent();
            value.cluster = cluster;
            assert_eq!(backend.build(&value), Err(BackendError::UnsupportedCluster));
        }
    }

    #[test]
    fn intent_rejects_mainnet_and_invalid_amounts() {
        let mut value = intent();
        assert_eq!(value.validate(), Ok(()));
        value.cluster = ExecutionCluster::MainnetBeta;
        assert_eq!(value.validate(), Err(BackendError::UnsupportedCluster));
        value.cluster = ExecutionCluster::LocalValidator;
        value.input_amount_raw = 0;
        assert_eq!(value.validate(), Err(BackendError::InvalidIntent));
    }

    #[test]
    fn built_transaction_is_bound_to_cluster_digest_and_owner() {
        let value = intent();
        let mut tx = transaction(&value);
        assert!(tx.validate_for(&value).is_ok());
        tx.required_signers.clear();
        assert_eq!(tx.validate_for(&value), Err(BackendError::TransactionNotBuilt));
        let mut tx = transaction(&value);
        tx.invoked_program_ids = vec!["So11111111111111111111111111111111111111112".into()];
        assert_eq!(tx.validate_for(&value), Err(BackendError::InvalidIntent));
        let mut tx = transaction(&value);
        tx.serialized_transaction.push(0xff);
        assert_eq!(tx.validate_for(&value), Err(BackendError::DigestMismatch));
    }

    #[test]
    fn simulation_requires_exact_intent_and_fresh_slot() {
        let value = intent();
        let tx = transaction(&value);
        let receipt = simulation(&value);
        assert!(receipt.validate_for(&value, &tx).is_ok());
        let mut stale = receipt.clone();
        stale.simulation_slot = 13;
        assert_eq!(stale.validate_for(&value, &tx), Err(BackendError::StaleSimulation));
        let mut quote_only = receipt;
        quote_only.exact_account_deltas_verified = false;
        assert_eq!(quote_only.validate_for(&value, &tx), Err(BackendError::AccountDeltaUnverified));
    }

    #[test]
    fn reconciliation_must_match_finalized_simulation_and_idempotency_key() {
        let value = intent();
        let tx = transaction(&value);
        let sim = simulation(&value);
        let receipt = ReconciliationReceipt {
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
        assert!(receipt.validate_against(&value, &sim, &tx).is_ok());
        let mut wrong = receipt;
        wrong.output_credit_raw -= 1;
        assert_eq!(wrong.validate_against(&value, &sim, &tx), Err(BackendError::ReconciliationMismatch));
    }
}


/// Explicit, Devnet-only operator approval. There is intentionally no Mainnet
/// variant and no implicit/default constructor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevnetSubmissionPermit {
    pub operator_approved: bool,
    pub expected_genesis_hash: String,
}

impl DevnetSubmissionPermit {
    pub const DEVNET_GENESIS_HASH: &'static str =
        "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG";

    pub fn validate(&self, cluster: ExecutionCluster) -> Result<(), BackendError> {
        if cluster != ExecutionCluster::Devnet
            || !self.operator_approved
            || self.expected_genesis_hash != Self::DEVNET_GENESIS_HASH {
            return Err(BackendError::UnsupportedCluster);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmissionReceipt {
    pub cluster: ExecutionCluster,
    pub message_digest: String,
    pub signature: String,
    pub accepted: bool,
    pub finalized: bool,
}

impl SubmissionReceipt {
    /// Validate immediate Devnet RPC acceptance against the exact transaction
    /// and successful simulation. Finality is proven by a separate reconciliation.
    pub fn validate_for(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
        simulation: &SimulationReceipt,
        permit: &DevnetSubmissionPermit,
    ) -> Result<(), BackendError> {
        permit.validate(ExecutionCluster::Devnet)?;
        intent.validate()?;
        transaction.validate_for(intent)?;
        simulation.validate_for(intent, transaction)?;
        if intent.cluster != ExecutionCluster::Devnet
            || self.cluster != ExecutionCluster::Devnet
            || self.message_digest != transaction.message_digest {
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
            }) {
            return Err(BackendError::InvalidSubmissionReceipt);
        }
        Ok(())
    }
}

/// Submission is a separate capability from quote/build/simulate/reconcile.
/// A backend must opt into this trait and still require an explicit Devnet permit.
/// No production Mainnet backend is defined by this contract.
pub trait DevnetExecutionSubmitBackend: ExecutionBackend {
    fn submit_devnet(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
        simulation: &SimulationReceipt,
        permit: &DevnetSubmissionPermit,
    ) -> Result<SubmissionReceipt, BackendError>;

    fn reconcile_finalized_devnet(
        &self,
        intent: &ExecutionIntent,
        transaction: &BuiltTransaction,
        signature: &str,
    ) -> Result<ReconciliationReceipt, BackendError>;
}

#[cfg(test)]
mod devnet_submission_permit_tests {
    use super::*;

    #[test]
    fn submission_receipt_is_bound_to_approved_devnet_simulation_and_digest() {
        let value = ExecutionIntent {
            leg: ExecutionLeg::Buy,
            cluster: ExecutionCluster::Devnet,
            mint: "So11111111111111111111111111111111111111112".into(),
            owner: "11111111111111111111111111111111".into(),
            input_amount_raw: 1_000_000,
            minimum_output_raw: 900_000,
            expected_program_ids: vec!["11111111111111111111111111111111".into()],
            recent_state_slot: 10,
            expiry_slot: 12,
            idempotency_key: "devnet-submit-test-1".into(),
        };
        let serialized_transaction = vec![1, 2, 3];
        let digest = crate::paper_ledger_client::sha256_hex(&serialized_transaction);
        let tx = BuiltTransaction {
            cluster: ExecutionCluster::Devnet,
            message_digest: digest.clone(),
            serialized_transaction,
            required_signers: vec![value.owner.clone()],
            invoked_program_ids: value.expected_program_ids.clone(),
            last_valid_block_height: 100,
        };
        let sim = SimulationReceipt {
            cluster: ExecutionCluster::Devnet,
            message_digest: digest.clone(),
            simulation_slot: 11,
            succeeded: true,
            exact_account_deltas_verified: true,
            input_amount_raw: value.input_amount_raw,
            output_amount_raw: value.minimum_output_raw,
            network_fee_lamports: 5_000,
            priority_fee_lamports: 0,
            rent_lamports: 0,
            transfer_fee_raw: 0,
        };
        let permit = DevnetSubmissionPermit {
            operator_approved: true,
            expected_genesis_hash: DevnetSubmissionPermit::DEVNET_GENESIS_HASH.into(),
        };
        let receipt = SubmissionReceipt {
            cluster: ExecutionCluster::Devnet,
            message_digest: digest,
            signature: "1".repeat(64),
            accepted: true,
            finalized: false,
        };
        assert!(receipt.validate_for(&value, &tx, &sim, &permit).is_ok());

        let mut wrong_digest = receipt.clone();
        wrong_digest.message_digest = "0".repeat(64);
        assert_eq!(wrong_digest.validate_for(&value, &tx, &sim, &permit),
                   Err(BackendError::DigestMismatch));
        let mut rejected = receipt.clone();
        rejected.accepted = false;
        assert_eq!(rejected.validate_for(&value, &tx, &sim, &permit),
                   Err(BackendError::SubmissionRejected));
        let mut premature_finality = receipt.clone();
        premature_finality.finalized = true;
        assert_eq!(premature_finality.validate_for(&value, &tx, &sim, &permit),
                   Err(BackendError::InvalidSubmissionReceipt));
        let mut malformed_signature = receipt;
        malformed_signature.signature = "not-a-solana-signature".into();
        assert_eq!(malformed_signature.validate_for(&value, &tx, &sim, &permit),
                   Err(BackendError::InvalidSubmissionReceipt));
    }

    #[test]
    fn devnet_submission_requires_explicit_approval_and_exact_genesis() {
        let permit = DevnetSubmissionPermit {
            operator_approved: false,
            expected_genesis_hash: DevnetSubmissionPermit::DEVNET_GENESIS_HASH.into(),
        };
        assert_eq!(permit.validate(ExecutionCluster::Devnet), Err(BackendError::UnsupportedCluster));
        let approved = DevnetSubmissionPermit {
            operator_approved: true,
            expected_genesis_hash: DevnetSubmissionPermit::DEVNET_GENESIS_HASH.into(),
        };
        assert!(approved.validate(ExecutionCluster::Devnet).is_ok());
        assert_eq!(approved.validate(ExecutionCluster::LocalValidator), Err(BackendError::UnsupportedCluster));
        let wrong_genesis = DevnetSubmissionPermit {
            operator_approved: true,
            expected_genesis_hash: "mainnet".into(),
        };
        assert_eq!(wrong_genesis.validate(ExecutionCluster::Devnet), Err(BackendError::UnsupportedCluster));
    }
}
