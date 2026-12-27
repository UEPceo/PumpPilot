//! Deterministic paper-only position lifecycle. No RPC, wallet or transaction signer.
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};
use crate::adaptive::{AdaptiveDecision, PositionAction};
use crate::behavior::{LaunchBehaviour, TraderCohort};
use crate::strategy::{
    evaluate_entry, AccountRisk, EntryAction, ExecutionReadiness, OnchainGraphEvidence,
    StrategyDecision, StrategyInput,
};
use crate::strategy_input_builder::{build_strategy_input, StrategyInputParts};
use crate::edge_optimizer::SetupKey;
use crate::strategy_runtime::{apply_strategy_health_gate, AdaptiveNetEdgeRuntime, OnchainFlowEvidence};
use crate::indicator_intelligence::analyze as analyze_indicators;
use crate::paper_ledger_client::PaperLedgerClient;
use crate::paper_execution_evidence::ValidatedRoundTrip;
use crate::paper_snapshot::{
    assess_jupiter_round_trip_quote_model, jupiter_round_trip_quote_model_eligible,
    parse_edge_history_page, JupiterRoundTripQuote, OhlcvHistory,
};
use crate::market::Candle;

#[derive(Clone, Debug, PartialEq)]
pub struct PaperOpenRequest {
    pub idempotency_key: String,
    pub mint: String,
    pub decision: StrategyDecision,
    pub entry_quote_price: f64,
    pub quote_age_ms: u64,
    pub quote_fresh: bool,
    /// Simulated fill ratio, 0..=1. Unfilled remainder is cancelled, not carried forward.
    pub fill_fraction: f64,
    pub fee_fraction: f64,
    pub slippage_fraction: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PaperCloseRequest {
    pub idempotency_key: String,
    pub position_id: String,
    /// Explicit exit intent. None remains unknown; callers must never infer it from PnL.
    pub exit_reason: Option<PaperExitReason>,
    pub exit_quote_price: f64,
    pub quote_age_ms: u64,
    pub quote_fresh: bool,
    /// Fraction of the remaining token quantity to close, 0..=1.
    pub close_fraction: f64,
    pub fee_fraction: f64,
    pub slippage_fraction: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaperExitReason {
    StopLoss,
    TakeProfit,
    TrailingStop,
    TimeStop,
    SignalReversal,
    LiquidityRisk,
    RiskLimit,
    Manual,
    Unknown,
}

impl PaperExitReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StopLoss => "stop_loss",
            Self::TakeProfit => "take_profit",
            Self::TrailingStop => "trailing_stop",
            Self::TimeStop => "time_stop",
            Self::SignalReversal => "signal_reversal",
            Self::LiquidityRisk => "liquidity_risk",
            Self::RiskLimit => "risk_limit",
            Self::Manual => "manual",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaperSide { Buy, Sell }

#[derive(Clone, Debug, PartialEq)]
pub struct PaperFill {
    pub idempotency_key: String,
    pub position_id: String,
    pub side: PaperSide,
    pub filled_size_sol: f64,
    pub token_quantity: f64,
    pub effective_price: f64,
    pub fee_sol: f64,
    pub realized_net_pnl_sol: f64,
    pub remaining_token_quantity: f64,
    pub partial: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PaperPosition {
    pub position_id: String,
    pub mint: String,
    pub remaining_token_quantity: f64,
    pub remaining_cost_basis_sol: f64,
    pub realized_net_pnl_sol: f64,
    pub closed: bool,
    pub research_mode: bool,
    pub exit_review_required: bool,
    pub requested_reduction_bps: u16,
    /// Learner bucket (`regime` + `setup`) in force at entry, persisted with
    /// the position. `None` for positions opened before this field existed
    /// (or by a path that never evaluated a setup key); supervision of those
    /// positions falls back to the explicit pooled regime bucket.
    pub entry_bucket: Option<SetupKey>,
}

pub const ENTRY_FREEZE_STALE: &str = "stale_or_missing_inputs";
pub const ENTRY_FREEZE_RISK: &str = "risk_limit";
pub const ENTRY_FREEZE_INTEGRITY: &str = "integrity";

const STALE_ENTRY_FREEZE_REASONS: &[&str] = &[
    "feed_unhealthy",
    "invalid_market_measurement",
    "onchain_evidence_stale_incomplete_or_unconfirmed",
    "indicator_candles_stale_incomplete_or_unavailable",
    "sell_quote_stale_or_unavailable",
];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PaperRiskState {
    pub new_entries_frozen: bool,
    pub strategy_paused: bool,
    /// Empty when entries are not latched. `stale_or_missing_inputs` may be
    /// released. `risk_limit` and `integrity` may not.
    pub entry_freeze_cause: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RecoveredPaperPosition {
    pub position_id: String, pub mint: String,
    pub remaining_token_quantity: f64, pub remaining_cost_basis_sol: f64,
    pub realized_net_pnl_sol: f64, pub closed: bool, pub research_mode: bool,
    pub exit_review_required: bool, pub requested_reduction_bps: u16,
    /// Entry learner bucket restored from the snapshot. Both `None` for
    /// positions opened before the bucket was persisted (explicit pooled
    /// fallback); exactly one set is rejected by the snapshot parser.
    pub entry_regime: Option<u8>, pub entry_setup: Option<u16>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PaperRecoverySnapshot {
    pub account_mode: String, pub paused: bool, pub entries_frozen: bool,
    pub entry_freeze_cause: String,
    pub positions: Vec<RecoveredPaperPosition>,
    pub seen_idempotency_keys: Vec<String>,
}

/// A missing cause on a paused or frozen account stays non-releasable.
pub fn normalized_entry_freeze_cause(paused: bool, entries_frozen: bool, cause: &str) -> String {
    if paused {
        return if cause == ENTRY_FREEZE_RISK { ENTRY_FREEZE_RISK } else { ENTRY_FREEZE_INTEGRITY }.into();
    }
    if !entries_frozen { return String::new(); }
    match cause {
        ENTRY_FREEZE_STALE => ENTRY_FREEZE_STALE.into(),
        ENTRY_FREEZE_RISK => ENTRY_FREEZE_RISK.into(),
        _ => ENTRY_FREEZE_INTEGRITY.into(),
    }
}

/// Risk and pause actions are not stale-input freezes, even if a stale reason is also present.
pub fn adaptive_entry_freeze_command(decision: &AdaptiveDecision) -> Option<&'static str> {
    let pauses = decision.actions.iter().any(|action| matches!(action, PositionAction::PauseStrategy));
    let risk_action = decision.actions.iter().any(|action| matches!(
        action,
        PositionAction::ExitReview
            | PositionAction::ReduceExposure { .. }
            | PositionAction::TightenRisk
            | PositionAction::PauseStrategy
    ));
    let freezes = decision.actions.iter().any(|action| matches!(action, PositionAction::FreezeNewEntries));
    if pauses { return Some("latch_pause"); }
    if risk_action { return Some("latch_risk"); }
    if !freezes { return None; }
    let stale_only = !decision.reasons.is_empty()
        && decision.reasons.iter().all(|reason| STALE_ENTRY_FREEZE_REASONS.contains(reason));
    Some(if stale_only { "latch_stale" } else { "latch_risk" })
}

#[derive(Clone, Debug, PartialEq)]
pub struct PortfolioRiskConfig {
    pub starting_capital_sol: f64,
    pub max_open_positions: usize,
    pub max_positions_per_mint: usize,
    pub max_single_position_fraction: f64,
    pub max_aggregate_exposure_fraction: f64,
    pub reserve_fraction: f64,
}

impl Default for PortfolioRiskConfig {
    fn default() -> Self {
        Self {
            starting_capital_sol: 10.0,
            // One open position, not five: the account risk snapshot has no
            // mark-to-market, so it goes "partial" with any open position and
            // the Rust decoder drops the account component, which already
            // blocks a second entry. The stored paper-account policy
            // (migration 063) and docs/PORTFOLIO_CAPITAL_RISK.md agree.
            // Restoring a higher cap needs executable mark-to-market first.
            max_open_positions: 1,
            max_positions_per_mint: 1,
            max_single_position_fraction: 0.10,
            max_aggregate_exposure_fraction: 0.60,
            reserve_fraction: 0.30,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PortfolioRiskSnapshot {
    pub equity_sol: f64,
    pub open_exposure_sol: f64,
    pub available_after_reserve_sol: f64,
    pub reserved_sol: f64,
    pub open_positions: usize,
    pub max_open_positions: usize,
    pub remaining_position_slots: usize,
}

#[derive(Clone)]
pub struct PaperBook {
    positions: HashMap<String, PaperPosition>,
    open_requests: HashMap<String, (PaperOpenRequest, PaperFill)>,
    close_requests: HashMap<String, (PaperCloseRequest, PaperFill)>,
    adaptive_reductions: HashMap<String, (String, PaperFill)>,
    risk_state: PaperRiskState,
    recovered_idempotency_keys: HashSet<String>,
    portfolio: PortfolioRiskConfig,
}

impl Default for PaperBook {
    fn default() -> Self {
        Self {
            positions: HashMap::new(),
            open_requests: HashMap::new(),
            close_requests: HashMap::new(),
            adaptive_reductions: HashMap::new(),
            risk_state: PaperRiskState::default(),
            recovered_idempotency_keys: HashSet::new(),
            portfolio: PortfolioRiskConfig::default(),
        }
    }
}

fn optional_number_json(value: Option<f64>) -> String {
    value.filter(|v| v.is_finite()).map(|v| v.to_string()).unwrap_or_else(|| "null".into())
}
fn optional_bool_json(value: Option<bool>) -> String {
    value.map(|v| v.to_string()).unwrap_or_else(|| "null".into())
}

fn is_json_object(value: &str) -> bool {
    crate::paper_snapshot::json_object_is_valid(value)
}

fn p0_failpoint_after_buy_commit_enabled(
    origin: crate::paper_execution_evidence::SimulationOrigin,
    setting: Option<&str>,
) -> bool {
    origin == crate::paper_execution_evidence::SimulationOrigin::LocalValidatorConfirmedExecution
        && setting == Some("1")
}

fn escape_evidence_json(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

/// Only closed, contiguous, fresh collector candles may feed a persisted entry decision.
/// The caller-supplied StrategyInput candle vector is deliberately not trusted.
fn require_fresh_strategy_candles(history: &OhlcvHistory) -> Result<Vec<Candle>, String> {
    if !history.fresh {
        return Err(format!(
            "strategy_input_ohlcv_not_fresh:{}",
            history.reason.as_deref().unwrap_or("unknown")
        ));
    }
    if history.candles.len() < 35 {
        return Err("strategy_input_ohlcv_insufficient_closed_candles".into());
    }
    if history.candles.windows(2).any(|pair| {
        pair[1].0 <= pair[0].0 || pair[1].0 - pair[0].0 != 60_000
    }) {
        return Err("strategy_input_ohlcv_candle_gap_or_order_error".into());
    }
    let candles: Vec<Candle> = history.candles.iter().map(|(_, candle)| *candle).collect();
    if candles.iter().any(|candle| !candle.is_valid()) {
        return Err("strategy_input_ohlcv_contains_invalid_candle".into());
    }
    Ok(candles)
}

impl PaperBook {
    /// Apply an entry to a candidate book, persist it, and only then publish it
    /// to the in-memory book. A lost HTTP response can be retried safely because
    /// PostgreSQL idempotency returns the original committed fill.
    pub(crate) fn open_persisted(
        &mut self,
        client: &PaperLedgerClient,
        account_id: &str,
        request: PaperOpenRequest,
        evidence_json: &str,
        engine_version: &str,
        key: SetupKey,
    ) -> Result<PaperFill, String> {
        let mut candidate = self.clone();
        let fill = candidate.open(request.clone())?;
        let position = candidate.position(&fill.position_id)
            .cloned().ok_or("paper_position_missing")?;
        let mut position = position;
        // Persist the entry bucket with the position so later supervision and
        // restart recovery consult the exact bucket, not the pooled regime.
        position.entry_bucket = Some(key);
        candidate.positions.insert(position.position_id.clone(), position.clone());
        client.record_entry(
            account_id, &request, &fill, &position, evidence_json, engine_version,
        ).map_err(|error| error.to_string())?;
        *self = candidate;
        Ok(fill)
    }

    /// Apply an exit to a candidate book, persist it, and only then publish the
    /// updated position. If persistence fails, the caller retains the prior state.
    /// Explicit synthetic-only entry path for deterministic benchmark binaries.
    /// Production paper orchestration must use open_adaptive/open_adaptive_persisted.
    #[doc(hidden)]
    pub fn open_synthetic_for_lab(&mut self, request: PaperOpenRequest) -> Result<PaperFill, &'static str> {
        if !request.mint.starts_with("synthetic-")
            || !request.decision.reasons.iter().any(|reason| *reason == "synthetic_soak_fixture") {
            return Err("synthetic_lab_entry_requires_synthetic_fixture");
        }
        self.open(request)
    }

    pub fn close_persisted(
        &mut self,
        client: &PaperLedgerClient,
        account_id: &str,
        request: PaperCloseRequest,
    ) -> Result<PaperFill, String> {
        let mut candidate = self.clone();
        let fill = candidate.close(request.clone())?;
        let position = candidate.position(&request.position_id)
            .cloned().ok_or("paper_position_missing")?;
        client.record_exit(account_id, &request, &fill, &position)
            .map_err(|error| error.to_string())?;
        *self = candidate;
        Ok(fill)
    }

    /// Public entry point: every new paper position must pass through the adaptive learner.
    /// Raw open methods are crate-private so callers cannot bypass the edge gate.
    pub(crate) fn open_adaptive(
        &mut self,
        runtime: &AdaptiveNetEdgeRuntime,
        input: &StrategyInput,
        key: SetupKey,
        mut request: PaperOpenRequest,
    ) -> Result<PaperFill, &'static str> {
        request.decision = runtime.evaluate_entry(input, key);
        let fill = self.open(request)?;
        if let Some(position) = self.positions.get_mut(&fill.position_id) {
            position.entry_bucket = Some(key);
        }
        Ok(fill)
    }

    /// Import a fully reconciled local-validator BUY→SELL round trip into the
    /// canonical PAPER ledger. Unlike simulated PaperBook fills, quantities and
    /// proceeds are taken from the sealed, exact account-delta evidence.
    ///
    /// The adaptive gate runs before persistence. Entry and exit use stable,
    /// separate idempotency keys so a crash between the two API calls can be
    /// replayed safely after recovery without rebroadcasting either transaction.
    pub fn persist_validated_round_trip(
        &mut self,
        runtime: &mut AdaptiveNetEdgeRuntime,
        input: &StrategyInput,
        key: SetupKey,
        client: &PaperLedgerClient,
        account_id: &str,
        idempotency_key: &str,
        strategy_evidence_json: &str,
        engine_version: &str,
        round_trip: &ValidatedRoundTrip,
        intent_cohort_source: crate::bootstrap::CohortSource,
    ) -> Result<(PaperFill, PaperFill), String> {
        if idempotency_key.is_empty() || idempotency_key.len() > 123
            || !is_json_object(strategy_evidence_json)
            || engine_version.is_empty() || engine_version.len() > 64
            || account_id.is_empty() {
            return Err("validated_round_trip_import_invalid_identity_or_evidence".into());
        }

        // Reconcile the durable ledger before any strategy gate. This is what
        // distinguishes a new BUY from a retry after a committed BUY/SELL whose
        // HTTP response or process-local state was lost.
        let buy_key = format!("{idempotency_key}:buy");
        let exit_key = format!("{idempotency_key}:sell");
        let remote_snapshot = client.recovery_snapshot(account_id).map_err(|error| error.to_string())?;
        let remote_book = Self::from_recovery(remote_snapshot).map_err(str::to_string)?;
        self.recovered_idempotency_keys.extend(remote_book.recovered_idempotency_keys.iter().cloned());
        if let Some(position) = remote_book.positions.get(idempotency_key) {
            self.positions.insert(idempotency_key.to_string(), position.clone());
        }
        if let Some(request) = remote_book.open_requests.get(&buy_key) {
            self.open_requests.insert(buy_key.clone(), request.clone());
        }
        if let Some(request) = remote_book.close_requests.get(&exit_key) {
            self.close_requests.insert(exit_key.clone(), request.clone());
        }

        let amounts = round_trip.paper_amounts().map_err(|error| error.to_string())?;
        let buy_report = round_trip.buy().report();
        let sell_report = round_trip.sell().report();
        if buy_report.origin != crate::paper_execution_evidence::SimulationOrigin::LocalValidatorConfirmedExecution
            || sell_report.origin != crate::paper_execution_evidence::SimulationOrigin::LocalValidatorConfirmedExecution {
            return Err("paper_import_requires_confirmed_local_validator_execution".into());
        }
        if buy_report.mint.is_empty() || buy_report.mint.len() > 64
            || buy_report.quote_age_ms > buy_report.max_quote_age_ms
            || sell_report.quote_age_ms > sell_report.max_quote_age_ms
            || buy_report.quote_age_ms > 3_000
            || sell_report.quote_age_ms > 3_000
            || amounts.sold_token_quantity != amounts.bought_token_quantity {
            return Err("validated_round_trip_amount_or_freshness_mismatch".into());
        }

        let entry_already_persisted = self.recovered_idempotency_keys.contains(&buy_key)
            || self.positions.contains_key(idempotency_key);
        let exit_already_persisted = self.recovered_idempotency_keys.contains(&exit_key);
        if exit_already_persisted && !entry_already_persisted {
            return Err("paper_round_trip_exit_without_persisted_entry".into());
        }

        let entry_price = amounts.buy_input_sol / amounts.bought_token_quantity;
        let exit_price = amounts.sell_proceeds_sol / amounts.sold_token_quantity;
        let buy_fee_fraction = amounts.buy_fees_sol / amounts.buy_input_sol;
        let sell_fee_fraction = amounts.sell_fees_sol / amounts.sell_proceeds_sol;
        if [entry_price, exit_price, buy_fee_fraction, sell_fee_fraction].iter()
            .any(|value| !value.is_finite() || *value < 0.0)
            || entry_price <= 0.0 || exit_price <= 0.0
            || buy_fee_fraction > 0.10 || sell_fee_fraction > 0.10 {
            return Err("validated_round_trip_costs_out_of_bounds".into());
        }

        let entry_fill = PaperFill {
            idempotency_key: buy_key.clone(),
            position_id: idempotency_key.to_string(),
            side: PaperSide::Buy,
            filled_size_sol: amounts.buy_input_sol,
            token_quantity: amounts.bought_token_quantity,
            effective_price: entry_price,
            fee_sol: amounts.buy_fees_sol,
            realized_net_pnl_sol: 0.0,
            remaining_token_quantity: amounts.bought_token_quantity,
            partial: false,
        };
        let exit_fill = PaperFill {
            idempotency_key: exit_key.clone(),
            position_id: idempotency_key.to_string(),
            side: PaperSide::Sell,
            filled_size_sol: amounts.sell_proceeds_sol,
            token_quantity: amounts.sold_token_quantity,
            effective_price: exit_price,
            fee_sol: amounts.sell_fees_sol,
            realized_net_pnl_sol: amounts.net_pnl_sol,
            remaining_token_quantity: 0.0,
            partial: false,
        };

        // Both ledger legs already exist. Startup restores the closed outcome
        // into the learner, so replay is a true no-op and cannot double-score it.
        if exit_already_persisted {
            if let Some(position) = remote_book.positions.get(idempotency_key) {
                self.positions.insert(idempotency_key.to_string(), position.clone());
            } else {
                self.positions.remove(idempotency_key);
            }
            // Learning consumes only sealed outcome v2 rows via the
            // edge-history refresh; no direct unsealed record here.
            let _ = key;
            return Ok((entry_fill, exit_fill));
        }

        let evidence = format!(
            "{},\"execution_round_trip\":{{\"origin\":\"local_validator_confirmed_execution\",\"mint\":\"{}\",\"buy_digest\":\"{}\",\"sell_digest\":\"{}\",\"buy_pre_state_digest\":\"{}\",\"buy_post_state_digest\":\"{}\",\"sell_pre_state_digest\":\"{}\",\"sell_post_state_digest\":\"{}\",\"buy_slot\":{},\"sell_slot\":{},\"buy_input_raw\":\"{}\",\"buy_output_raw\":\"{}\",\"sell_input_raw\":\"{}\",\"sell_output_raw\":\"{}\",\"buy_transfer_fee_raw\":\"{}\",\"sell_transfer_fee_raw\":\"{}\",\"buy_network_fees_lamports\":\"{}\",\"sell_network_fees_lamports\":\"{}\",\"buy_rent_lamports\":\"{}\",\"sell_rent_lamports\":\"{}\",\"buy_rent_locked_sol\":{},\"sell_rent_locked_sol\":{},\"total_rent_locked_sol\":{},\"realized_rent_loss_sol\":0}}}}",
            strategy_evidence_json.trim_end().strip_suffix('}').ok_or("strategy_evidence_json_invalid")?,
            escape_evidence_json(&buy_report.mint),
            buy_report.transaction_digest, sell_report.transaction_digest,
            buy_report.pre_state_digest, buy_report.post_state_digest,
            sell_report.pre_state_digest, sell_report.post_state_digest,
            buy_report.observed_slot, sell_report.observed_slot,
            buy_report.input_amount_raw, buy_report.output_amount_raw,
            sell_report.input_amount_raw, sell_report.output_amount_raw,
            buy_report.transfer_fee_raw, sell_report.transfer_fee_raw,
            buy_report.network_fees_lamports, sell_report.network_fees_lamports,
            buy_report.rent_lamports, sell_report.rent_lamports,
            amounts.buy_rent_locked_sol, amounts.sell_rent_locked_sol,
            amounts.total_rent_locked_sol,
        );
        if !is_json_object(&evidence) {
            return Err("validated_round_trip_evidence_serialization_failed".into());
        }

        let research_mode = if entry_already_persisted {
            let existing = self.positions.get(idempotency_key)
                .filter(|position| !position.closed && position.mint == buy_report.mint)
                .ok_or("recovered_paper_entry_missing_open_position")?;
            if (existing.remaining_token_quantity - amounts.bought_token_quantity).abs() > 1e-10
                || (existing.remaining_cost_basis_sol - amounts.buy_input_sol - amounts.buy_fees_sol).abs() > 1e-9 {
                return Err("recovered_paper_entry_quantity_or_cost_mismatch".into());
            }
            existing.research_mode
        } else {
            if self.risk_state.new_entries_frozen || self.risk_state.strategy_paused {
                return Err("new_entries_disabled".into());
            }
            let mut decision = runtime.evaluate_entry(input, key);
            // Sizing was enforced when the intent was authorized at the
            // exact quote size; re-evaluating here produces the strategy's
            // edge-shrunk estimate, not the authorized notional, and
            // comparing the executed buy against it rejected every
            // research import. The ledger remains the budget authority.
            if decision.research_mode
                && amounts.buy_input_sol > decision.estimated_position_sol {
                decision.estimated_position_sol = amounts.buy_input_sol;
            }
            // Bootstrap lane (P1/P3): an intent created under the open
            // lane imports with the lane labels only when the
            // re-evaluated decision is still shadow-eligible; the lane
            // then also fixes the size, so an executed buy above the
            // lane size fails the authorization check below (and the
            // ledger's own cap) instead of importing oversized. A
            // decision that no longer qualifies imports with normal
            // labels when the strict route authorizes it, or not at
            // all.
            if intent_cohort_source == crate::bootstrap::CohortSource::Bootstrap {
                crate::bootstrap::apply_bootstrap_lane(&mut decision, true);
            }
            if !matches!(decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch)
                || !decision.estimated_position_sol.is_finite()
                || decision.estimated_position_sol <= 0.0
                || (decision.action == EntryAction::EnterPaperResearch) != decision.research_mode
                || amounts.buy_input_sol > decision.estimated_position_sol + 1e-9 {
                return Err("adaptive_strategy_did_not_authorize_validated_round_trip".into());
            }
            if self.positions.values().any(|position|
                !position.closed && position.mint == buy_report.mint && position.position_id != idempotency_key) {
                return Err("portfolio_max_positions_per_mint_reached".into());
            }
            let portfolio = self.portfolio_risk_snapshot().map_err(str::to_string)?;
            if portfolio.open_positions >= portfolio.max_open_positions
                || amounts.buy_input_sol + amounts.buy_fees_sol > portfolio.available_after_reserve_sol {
                return Err("portfolio_capacity_or_reserve_gate_rejected".into());
            }
            let entry_request = PaperOpenRequest {
                idempotency_key: buy_key.clone(),
                mint: buy_report.mint.clone(),
                decision: decision.clone(),
                entry_quote_price: entry_price,
                quote_age_ms: buy_report.quote_age_ms,
                quote_fresh: true,
                fill_fraction: amounts.buy_input_sol / decision.estimated_position_sol,
                fee_fraction: buy_fee_fraction,
                slippage_fraction: 0.0,
            };
            if !(0.0..=1.0).contains(&entry_request.fill_fraction) || entry_request.fill_fraction <= 0.0 {
                return Err("validated_buy_exceeds_strategy_position_budget".into());
            }
            let open_position = PaperPosition {
                position_id: idempotency_key.to_string(),
                mint: buy_report.mint.clone(),
                remaining_token_quantity: amounts.bought_token_quantity,
                remaining_cost_basis_sol: amounts.buy_input_sol + amounts.buy_fees_sol,
                realized_net_pnl_sol: 0.0,
                closed: false,
                research_mode: decision.research_mode,
                exit_review_required: false,
                requested_reduction_bps: 0,
                entry_bucket: Some(key),
            };
            client.record_entry(account_id, &entry_request, &entry_fill, &open_position, &evidence, engine_version)
                .map_err(|error| error.to_string())?;
            // Record the durable BUY in memory immediately. A later SELL API
            // failure can now be replayed without requiring a second entry gate.
            self.open_requests.insert(idempotency_key.to_string(), (entry_request, entry_fill.clone()));
            self.positions.insert(idempotency_key.to_string(), open_position);
            self.recovered_idempotency_keys.insert(idempotency_key.to_string());
            decision.research_mode
        };

        // Controlled failure injection for the localnet acceptance script.
        // This is inert for every other execution origin and is never enabled
        // by the normal Compose PAPER runtime.
        if p0_failpoint_after_buy_commit_enabled(
            buy_report.origin,
            std::env::var("PAPER_P0_TEST_FAIL_AFTER_BUY_COMMIT").ok().as_deref(),
        ) {
            return Err("paper_p0_test_failpoint_after_buy_commit".into());
        }

        let exit_request = PaperCloseRequest {
            idempotency_key: exit_key.clone(),
            position_id: idempotency_key.to_string(),
            exit_reason: Some(PaperExitReason::Manual),
            exit_quote_price: exit_price,
            quote_age_ms: sell_report.quote_age_ms,
            quote_fresh: true,
            close_fraction: 1.0,
            fee_fraction: sell_fee_fraction,
            slippage_fraction: 0.0,
        };
        let closed_position = PaperPosition {
            position_id: idempotency_key.to_string(),
            mint: buy_report.mint.clone(),
            remaining_token_quantity: 0.0,
            remaining_cost_basis_sol: 0.0,
            realized_net_pnl_sol: amounts.net_pnl_sol,
            closed: true,
            research_mode,
            exit_review_required: false,
            requested_reduction_bps: 0,
            entry_bucket: Some(key),
        };
        client.record_exit(account_id, &exit_request, &exit_fill, &closed_position)
            .map_err(|error| error.to_string())?;

        // Sealed outcome v2 is written by record_exit; the learner
        // picks it up on the next edge-history refresh.
        let _ = (runtime, key);

        self.close_requests.insert(exit_key.clone(), (exit_request, exit_fill.clone()));
        self.positions.insert(idempotency_key.to_string(), closed_position);
        self.recovered_idempotency_keys.insert(idempotency_key.to_string());
        self.recovered_idempotency_keys.insert(exit_key);
        Ok((entry_fill, exit_fill))
    }

    /// Persisted variant. The strategy and edge gates run before any ledger write.
    pub fn open_adaptive_persisted(
        &mut self,
        runtime: &AdaptiveNetEdgeRuntime,
        input: &StrategyInput,
        key: SetupKey,
        client: &PaperLedgerClient,
        account_id: &str,
        mut request: PaperOpenRequest,
        evidence_json: &str,
        engine_version: &str,
        quant_expected_net_return_fraction: Option<f64>,
        bootstrap_lane_open: bool,
    ) -> Result<PaperFill, String> {
        // Fetch current market/on-chain evidence and closed OHLCV at the point of candidate entry.
        // The candle vector supplied by the caller is not trusted for persisted decisions.
        let context = client.market_context(&request.mint).map_err(|error| error.to_string())?;
        let ohlcv = client.ohlcv_history(&request.mint, 120).map_err(|error| error.to_string())?;
        let source_candles = require_fresh_strategy_candles(&ohlcv)?;
        let flow_evidence = OnchainFlowEvidence {
            age_ms: if context.onchain_evidence_fresh { 0 } else { u64::MAX },
            provider_coverage_pct: context.onchain_provider_agreement_coverage_pct,
            event_count_5m: context.onchain_event_count_5m,
            unique_buyers_30s: context.onchain_unique_buyers_30s,
            unique_sellers_30s: context.onchain_unique_sellers_30s,
            net_flow_ratio_pct: context.onchain_net_flow_ratio_pct,
            top_wallet_share_pct: context.onchain_top_wallet_share_pct,
            buyer_change_pct: context.onchain_buyer_change_pct,
            creator_sold_60s: context.onchain_creator_sold_60s,
            price_change_pct: context.price_change_pct,
        };
        let graph_evidence = OnchainGraphEvidence {
            edge_count: context.graph_edge_count,
            connected_wallets: context.graph_connected_wallets,
            event_count: context.graph_event_count,
            evidence_count: context.graph_evidence_count,
            provider_confirmed_evidence_count: context.graph_provider_confirmed_evidence_count,
            provider_agreement_coverage_pct: context.graph_provider_agreement_coverage_pct,
            relation_types: context.graph_relation_types,
            latest_event_age_ms: context.graph_latest_event_age_ms,
        };
        // Assemble the candidate from its typed source evidence plus the latest collector
        // snapshot. This is the enforced construction path before any persisted paper entry.
        let mut assembled = build_strategy_input(StrategyInputParts {
            snapshot: Some(input.snapshot.clone()),
            onchain_graph: Some(graph_evidence),
            behaviour: Some(input.behaviour.clone()),
            rugpull: Some(input.rugpull.clone()),
            candles: Some(source_candles.clone()),
            execution: Some(input.execution.clone()),
            account: Some(input.account.clone()),
            strategy_cohort: input.strategy_cohort.clone(),
        }, SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64)
            .map_err(|missing| format!("strategy_input_missing_components:{}", missing.join(",")))?;
        // PAPER calibration mode (D1): the reassembled build starts with
        // the mode off; carry the caller's flag so the stage-5 exemption
        // survives reassembly. The ledger still enforces the mode and its
        // budgets atomically at the entry boundary.
        assembled.apply_calibration_mode(input.calibration_mode_allowed);
        if assembled.missing_evidence.is_empty() {
            request.decision = runtime.evaluate_entry_with_onchain_flow(&assembled.input, key, &flow_evidence);
        } else {
            request.decision = assembled.evaluate();
        }
        // Strategy-quality reports are computed continuously from reconciled closed trades.
        // Critical degradation blocks entries; degraded cohorts receive a 75% size reduction.
        let strategy_health = client.strategy_health_status(account_id).map_err(|error| error.to_string())?;
        request.decision = apply_strategy_health_gate(request.decision, &strategy_health)
            .map_err(|error| error.to_string())?;
        // A calibrated, conservative exit-reliability EV is an additional
        // PAPER entry gate. Missing calibration leaves the existing strict
        // strategy gates intact and is recorded as unavailable in evidence;
        // it is never replaced with an assumed success probability.
        if let Some(expected_net) = quant_expected_net_return_fraction {
            if !expected_net.is_finite() || expected_net <= 0.0 {
                request.decision.action = EntryAction::Reject;
                request.decision.estimated_position_sol = 0.0;
                request.decision.research_mode = false;
                request.decision.reasons.push("quant_expected_net_outcome_non_positive");
            } else if matches!(request.decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
                request.decision.reasons.push("quant_expected_net_outcome_positive_after_exit_risk");
            }
        } else if matches!(request.decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
            request.decision.reasons.push("quant_exit_reliability_not_calibrated_shadow_only");
        }
        // Bootstrap lane (P3): with the lane open, a decision that is
        // still shadow-eligible is labeled and sized by the lane
        // before its observation is persisted, so the labels are part
        // of the sealed evidence from the first record. With the lane
        // closed the call is a strict no-op.
        crate::bootstrap::apply_bootstrap_lane(&mut request.decision, bootstrap_lane_open);
        let trimmed = evidence_json.trim();
        if !trimmed.starts_with('{') || !trimmed.ends_with('}')
            || trimmed.contains("\"adaptive_edge\"")
            || trimmed.contains("\"indicator_intelligence\"")
            || trimmed.contains("\"onchain_intelligence\"") {
            return Err("evidence_must_be_object_without_reserved_adaptive_fields".into());
        }
        let separator = if trimmed == "{}" { "" } else { "," };
        let indicator_json = analyze_indicators(&source_candles)
            .map(|analysis| analysis.to_json()).unwrap_or_else(|| "null".to_string());
        let graph_json = format!(
            "{{\"edge_count\":{},\"connected_wallets\":{},\"event_count\":{},\"evidence_count\":{},\"provider_confirmed_evidence_count\":{},\"provider_agreement_coverage_pct\":{},\"relation_types\":{},\"latest_event_age_ms\":{}}}",
            context.graph_edge_count, context.graph_connected_wallets, context.graph_event_count,
            context.graph_evidence_count, context.graph_provider_confirmed_evidence_count,
            optional_number_json(context.graph_provider_agreement_coverage_pct),
            context.graph_relation_types,
            context.graph_latest_event_age_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
        );
        let onchain_json = format!(
            "{{\"fresh\":{},\"event_count_5m\":{},\"unique_buyers_30s\":{},\"unique_sellers_30s\":{},\"buyer_change_pct\":{},\"creator_sold_60s\":{},\"provider_coverage_pct\":{},\"net_flow_ratio_pct\":{},\"top_wallet_share_pct\":{},\"price_change_pct\":{},\"graph\":{}}}",
            context.onchain_evidence_fresh, context.onchain_event_count_5m,
            context.onchain_unique_buyers_30s, context.onchain_unique_sellers_30s,
            optional_number_json(context.onchain_buyer_change_pct),
            optional_bool_json(context.onchain_creator_sold_60s),
            optional_number_json(context.onchain_provider_agreement_coverage_pct),
            optional_number_json(context.onchain_net_flow_ratio_pct),
            optional_number_json(context.onchain_top_wallet_share_pct),
            optional_number_json(context.price_change_pct), graph_json,
        );
        let pair_json = ohlcv.pair_address.as_deref()
            .map(|pair| format!("\"{}\"", escape_evidence_json(pair)))
            .unwrap_or_else(|| "null".into());
        let ohlcv_source_json = format!(
            "{{\"source\":\"geckoterminal\",\"pair_address\":{},\"fresh\":{},\"latest_age_seconds\":{},\"closed_candle_count\":{}}}",
            pair_json, ohlcv.fresh, optional_number_json(ohlcv.latest_age_seconds), source_candles.len()
        );
        let strategy_sources_json = format!(
            "{{\"ohlcv\":{},\"onchain_graph\":{{\"source\":\"collector_market_context\",\"provider_confirmed_evidence_count\":{},\"provider_agreement_coverage_pct\":{}}}}}",
            ohlcv_source_json, context.graph_provider_confirmed_evidence_count,
            optional_number_json(context.graph_provider_agreement_coverage_pct)
        );
        let enriched_evidence = format!(
            "{}{},\"strategy_input_sources\":{},\"adaptive_edge\":{{\"regime\":{},\"setup\":{}}},\"indicator_intelligence\":{},\"onchain_intelligence\":{}",
            &trimmed[..trimmed.len()-1], separator, strategy_sources_json,
            key.regime, key.setup, indicator_json, onchain_json
        );
        let observed_at_ms = SystemTime::now().duration_since(UNIX_EPOCH)
            .unwrap_or_default().as_millis().min(u64::MAX as u128) as u64;
        client.record_strategy_observation(
            account_id, &request, &enriched_evidence, engine_version, observed_at_ms
        ).map_err(|error| error.to_string())?;
        if !matches!(request.decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
            return Err("adaptive_strategy_did_not_authorize_entry_observation_persisted".into());
        }
        self.open_persisted(client, account_id, request, &enriched_evidence, engine_version, key)
    }

    pub fn risk_state(&self) -> &PaperRiskState { &self.risk_state }

    pub fn configure_portfolio(&mut self, config: PortfolioRiskConfig) -> Result<(), &'static str> {
        let values = [
            config.starting_capital_sol,
            config.max_single_position_fraction,
            config.max_aggregate_exposure_fraction,
            config.reserve_fraction,
        ];
        if values.iter().any(|value| !value.is_finite())
            || config.starting_capital_sol <= 0.0
            || config.max_open_positions == 0
            || config.max_positions_per_mint == 0
            || !(0.0..=1.0).contains(&config.max_single_position_fraction)
            || config.max_single_position_fraction <= 0.0
            || !(0.0..=1.0).contains(&config.max_aggregate_exposure_fraction)
            || config.max_aggregate_exposure_fraction <= 0.0
            || !(0.0..1.0).contains(&config.reserve_fraction)
            || config.max_aggregate_exposure_fraction + config.reserve_fraction > 1.0 {
            return Err("invalid_portfolio_risk_config");
        }
        self.portfolio = config;
        Ok(())
    }

    pub fn portfolio_config(&self) -> &PortfolioRiskConfig { &self.portfolio }

    pub fn portfolio_risk_snapshot(&self) -> Result<PortfolioRiskSnapshot, &'static str> {
        let realized = self.positions.values().map(|p| p.realized_net_pnl_sol).sum::<f64>();
        let open_exposure = self.positions.values().filter(|p| !p.closed)
            .map(|p| p.remaining_cost_basis_sol).sum::<f64>();
        if !realized.is_finite() || !open_exposure.is_finite() || open_exposure < 0.0 {
            return Err("portfolio_accounting_invalid");
        }
        let equity = self.portfolio.starting_capital_sol + realized;
        if !equity.is_finite() || equity <= 0.0 {
            return Err("portfolio_equity_depleted");
        }
        let reserved = equity * self.portfolio.reserve_fraction;
        Ok(PortfolioRiskSnapshot {
            equity_sol: equity,
            open_exposure_sol: open_exposure,
            available_after_reserve_sol: (equity - open_exposure - reserved).max(0.0),
            reserved_sol: reserved,
            open_positions: self.positions.values().filter(|p| !p.closed).count(),
            max_open_positions: self.portfolio.max_open_positions,
            remaining_position_slots: self.portfolio.max_open_positions.saturating_sub(
                self.positions.values().filter(|p| !p.closed).count()
            ),
        })
    }

    pub fn position(&self, id: &str) -> Option<&PaperPosition> { self.positions.get(id) }
    pub fn positions(&self) -> Vec<&PaperPosition> { self.positions.values().collect() }

    /// Mandatory startup path: a failed request or invalid snapshot prevents the paper loop
    /// from receiving a usable book.
    pub fn restore_persisted(
        client: &PaperLedgerClient, account_id: &str,
    ) -> Result<Self, String> {
        let snapshot = client.recovery_snapshot(account_id).map_err(|error| error.to_string())?;
        Self::from_recovery(snapshot).map_err(str::to_string)
    }

    /// Reconcile local state against a fresh server-reconciled snapshot.
    /// Transport failure latches entries locally and is retryable;
    /// validation or state mismatch freezes entries on the server.
    pub fn reconcile_persisted(
        &mut self, client: &PaperLedgerClient, account_id: &str,
    ) -> Result<(), String> {
        let snapshot = match client.recovery_snapshot(account_id) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                // Transport failure is not divergence: latch entries
                // locally for this process and let the daemon retry next
                // cycle. A server integrity freeze here would pause the
                // account until operator unpause for a transient API/DB
                // outage (2026-12-19). Divergence below still freezes.
                self.latch_integrity_freeze();
                return Err(format!("transient_snapshot_unavailable:{error}"));
            }
        };
        if self.reconcile_snapshot(snapshot).is_err() {
            self.latch_integrity_freeze();
            if client.freeze_account(account_id, "local_remote_reconciliation_divergence").is_err() {
                return Err("paper_ledger_reconciliation_failed:paper_freeze_failed:local_remote_reconciliation_divergence".into());
            }
            return Err("paper_ledger_reconciliation_failed".into());
        }
        Ok(())
    }

    /// In-memory comparison primitive used by periodic reconciliation and deterministic tests.
    pub fn reconcile_snapshot(&mut self, snapshot: PaperRecoverySnapshot) -> Result<(), &'static str> {
        let remote = match Self::from_recovery(snapshot) {
            Ok(book) => book,
            Err(_) => {
                self.latch_integrity_freeze();
                return Err("paper_ledger_snapshot_invalid");
            }
        };
        let close = |a: f64, b: f64| (a - b).abs() <= 1e-10;
        let mut local_keys = self.recovered_idempotency_keys.clone();
        local_keys.extend(self.open_requests.keys().cloned());
        local_keys.extend(self.close_requests.keys().cloned());
        let positions_match = self.positions.len() == remote.positions.len()
            && self.positions.iter().all(|(id, local)| {
                remote.positions.get(id).is_some_and(|other|
                    local.mint == other.mint
                    && local.closed == other.closed
                    && local.research_mode == other.research_mode
                    && local.exit_review_required == other.exit_review_required
                    && local.requested_reduction_bps == other.requested_reduction_bps
                    && local.entry_bucket == other.entry_bucket
                    && close(local.remaining_token_quantity, other.remaining_token_quantity)
                    && close(local.remaining_cost_basis_sol, other.remaining_cost_basis_sol)
                    && close(local.realized_net_pnl_sol, other.realized_net_pnl_sol)
                )
            });
        if !positions_match || local_keys != remote.recovered_idempotency_keys {
            self.latch_integrity_freeze();
            return Err("paper_ledger_state_diverged");
        }
        // Positions still match. The durable row is the pause latch, so an
        // audited operator unpause is adopted instead of being written back.
        // A later stale or risk evaluation can freeze entries again.
        if self.risk_state != remote.risk_state {
            self.risk_state = remote.risk_state.clone();
        }
        Ok(())
    }

    /// Bootstrap only from a collector snapshot already reconciled against immutable fills.
    pub fn from_recovery(snapshot: PaperRecoverySnapshot) -> Result<Self, &'static str> {
        if !matches!(snapshot.account_mode.as_str(), "research" | "validated") {
            return Err("invalid_recovered_account_mode");
        }
        let mut book = Self::default();
        book.risk_state.new_entries_frozen = snapshot.paused || snapshot.entries_frozen;
        book.risk_state.strategy_paused = snapshot.paused;
        book.risk_state.entry_freeze_cause = normalized_entry_freeze_cause(
            snapshot.paused, snapshot.entries_frozen, &snapshot.entry_freeze_cause,
        );
        for item in snapshot.positions {
            let values = [item.remaining_token_quantity, item.remaining_cost_basis_sol, item.realized_net_pnl_sol];
            if item.position_id.is_empty() || item.position_id.len() > 128
                || item.mint.is_empty() || item.mint.len() > 64
                || values.iter().any(|v| !v.is_finite())
                || item.remaining_token_quantity < 0.0 || item.remaining_cost_basis_sol < 0.0
                || item.requested_reduction_bps > 10_000
                || item.research_mode != (snapshot.account_mode == "research")
                || (item.closed && (item.remaining_token_quantity > 1e-12 || item.remaining_cost_basis_sol > 1e-12))
                || (!item.closed && item.remaining_token_quantity <= 0.0) {
                return Err("invalid_recovered_position");
            }
            let id = item.position_id.clone();
            let entry_bucket = match (item.entry_regime, item.entry_setup) {
                (Some(regime), Some(setup)) => Some(SetupKey { regime, setup }),
                (None, None) => None,
                _ => return Err("invalid_recovered_entry_bucket"),
            };
            let position = PaperPosition {
                position_id: id.clone(), mint: item.mint,
                remaining_token_quantity: item.remaining_token_quantity,
                remaining_cost_basis_sol: item.remaining_cost_basis_sol,
                realized_net_pnl_sol: item.realized_net_pnl_sol, closed: item.closed,
                research_mode: item.research_mode, exit_review_required: item.exit_review_required,
                requested_reduction_bps: item.requested_reduction_bps,
                entry_bucket,
            };
            if book.positions.insert(id, position).is_some() {
                return Err("duplicate_recovered_position");
            }
        }
        for key in snapshot.seen_idempotency_keys {
            if key.is_empty() || key.len() > 128 || !book.recovered_idempotency_keys.insert(key) {
                return Err("invalid_recovered_idempotency_keys");
            }
        }
        Ok(book)
    }

    /// Convert adaptive instructions into persistent paper-book controls. Exposure reduction
    /// and exit review remain instructions until a fresh executable quote is supplied to close().
    /// Apply persisted directives only to the matching open position; account-level
    /// freeze/pause actions still affect the whole book.
    fn latch_integrity_freeze(&mut self) {
        self.risk_state.new_entries_frozen = true;
        self.risk_state.strategy_paused = true;
        self.risk_state.entry_freeze_cause = ENTRY_FREEZE_INTEGRITY.into();
    }

    /// Mirror the durable freeze transition. A risk or integrity cause is not released.
    pub fn apply_recorded_entry_freeze(&mut self, command: &str) -> Result<(), &'static str> {
        match command {
            "latch_pause" => {
                self.risk_state.new_entries_frozen = true;
                self.risk_state.strategy_paused = true;
                if self.risk_state.entry_freeze_cause != ENTRY_FREEZE_INTEGRITY {
                    self.risk_state.entry_freeze_cause = ENTRY_FREEZE_RISK.into();
                }
            }
            "latch_risk" => {
                self.risk_state.new_entries_frozen = true;
                if self.risk_state.entry_freeze_cause != ENTRY_FREEZE_INTEGRITY {
                    self.risk_state.entry_freeze_cause = ENTRY_FREEZE_RISK.into();
                }
            }
            "latch_stale" => {
                self.risk_state.new_entries_frozen = true;
                if self.risk_state.entry_freeze_cause.is_empty() {
                    self.risk_state.entry_freeze_cause = ENTRY_FREEZE_STALE.into();
                }
            }
            "release_stale" => {
                if self.risk_state.strategy_paused
                    || self.risk_state.entry_freeze_cause != ENTRY_FREEZE_STALE {
                    return Err("stale_entry_freeze_not_releasable");
                }
                self.risk_state.new_entries_frozen = false;
                self.risk_state.entry_freeze_cause.clear();
            }
            _ => return Err("entry_freeze_command_rejected"),
        }
        Ok(())
    }

    pub fn apply_adaptive_decision_for_position(
        &mut self, position_id: &str, decision: &AdaptiveDecision,
    ) -> Result<(), &'static str> {
        let current = self.positions.get(position_id).ok_or("paper_position_not_found")?;
        if current.closed { return Err("paper_position_already_closed"); }
        let mut exit_review = false;
        let mut reduction = 0u16;
        for action in &decision.actions {
            match action {
                PositionAction::ExitReview => exit_review = true,
                PositionAction::ReduceExposure { basis_points } => reduction = reduction.max(*basis_points),
                PositionAction::FreezeNewEntries | PositionAction::PauseStrategy
                    | PositionAction::Hold | PositionAction::TightenRisk => {}
            }
        }
        if let Some(command) = adaptive_entry_freeze_command(decision) {
            self.apply_recorded_entry_freeze(command)?;
        }
        let position = self.positions.get_mut(position_id).ok_or("paper_position_not_found")?;
        if exit_review { position.exit_review_required = true; }
        position.requested_reduction_bps = position.requested_reduction_bps.max(reduction);
        Ok(())
    }

    pub fn apply_adaptive_decision(&mut self, decision: &AdaptiveDecision) {
        if let Some(command) = adaptive_entry_freeze_command(decision) {
            let _ = self.apply_recorded_entry_freeze(command);
        }
        for action in &decision.actions {
            match action {
                PositionAction::FreezeNewEntries | PositionAction::PauseStrategy => {}
                PositionAction::ExitReview => {
                    for position in self.positions.values_mut().filter(|p| !p.closed) {
                        position.exit_review_required = true;
                    }
                }
                PositionAction::ReduceExposure { basis_points } => {
                    for position in self.positions.values_mut().filter(|p| !p.closed) {
                        position.requested_reduction_bps =
                            position.requested_reduction_bps.max(*basis_points);
                    }
                }
                PositionAction::Hold | PositionAction::TightenRisk => {}
            }
        }
    }

    pub(crate) fn open(&mut self, request: PaperOpenRequest) -> Result<PaperFill, &'static str> {
        if self.recovered_idempotency_keys.contains(&request.idempotency_key) {
            return Err("recovered_idempotency_key_requires_ledger_replay");
        }
        if let Some((prior, fill)) = self.open_requests.get(&request.idempotency_key) {
            return if prior == &request { Ok(fill.clone()) } else { Err("idempotency_key_conflict") };
        }
        if self.risk_state.new_entries_frozen || self.risk_state.strategy_paused {
            return Err("new_entries_disabled");
        }
        if request.idempotency_key.is_empty() || request.idempotency_key.len() > 128
            || request.mint.is_empty() || request.mint.len() > 64 {
            return Err("invalid_order_identity");
        }
        if !matches!(request.decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch)
            || !request.decision.estimated_position_sol.is_finite()
            || request.decision.estimated_position_sol <= 0.0 {
            return Err("strategy_did_not_authorize_paper_entry");
        }
        if (request.decision.action == EntryAction::EnterPaperResearch)
            != request.decision.research_mode {
            return Err("paper_mode_mismatch");
        }
        if !request.quote_fresh || request.quote_age_ms > 3_000 {
            return Err("entry_quote_stale");
        }
        let v = [request.entry_quote_price, request.fill_fraction,
            request.fee_fraction, request.slippage_fraction];
        if v.iter().any(|x| !x.is_finite()) || request.entry_quote_price <= 0.0
            || !(0.0..=1.0).contains(&request.fill_fraction) || request.fill_fraction <= 0.0
            || !(0.0..=0.10).contains(&request.fee_fraction)
            || !(0.0..=0.25).contains(&request.slippage_fraction) {
            return Err("invalid_execution_measurement");
        }
        let intended = request.decision.estimated_position_sol;
        let filled_size = intended * request.fill_fraction;
        let fee = filled_size * request.fee_fraction;
        let committed_cost = filled_size + fee;
        let portfolio = self.portfolio_risk_snapshot()?;
        if portfolio.open_positions >= self.portfolio.max_open_positions {
            return Err("portfolio_max_open_positions_reached");
        }
        let same_mint = self.positions.values().filter(|p| !p.closed && p.mint == request.mint).count();
        if same_mint >= self.portfolio.max_positions_per_mint {
            return Err("portfolio_max_positions_per_mint_reached");
        }
        if committed_cost > portfolio.equity_sol * self.portfolio.max_single_position_fraction {
            return Err("portfolio_single_position_cap_exceeded");
        }
        if portfolio.open_exposure_sol + committed_cost
            > portfolio.equity_sol * self.portfolio.max_aggregate_exposure_fraction {
            return Err("portfolio_aggregate_exposure_cap_exceeded");
        }
        if committed_cost > portfolio.available_after_reserve_sol {
            return Err("portfolio_reserve_would_be_breached");
        }
        let effective_price = request.entry_quote_price * (1.0 + request.slippage_fraction);
        let token_quantity = filled_size / effective_price;
        let position_id = request.idempotency_key.clone();
        let fill = PaperFill {
            idempotency_key: request.idempotency_key.clone(), position_id: position_id.clone(),
            side: PaperSide::Buy, filled_size_sol: filled_size, token_quantity,
            effective_price, fee_sol: fee, realized_net_pnl_sol: 0.0,
            remaining_token_quantity: token_quantity,
            partial: request.fill_fraction < 1.0,
        };
        self.positions.insert(position_id.clone(), PaperPosition {
            position_id, mint: request.mint.clone(), remaining_token_quantity: token_quantity,
            remaining_cost_basis_sol: filled_size + fee, realized_net_pnl_sol: 0.0,
            closed: false, research_mode: request.decision.research_mode,
            exit_review_required: false, requested_reduction_bps: 0,
            // The raw open path never evaluates a setup key; the adaptive
            // entry paths stamp the bucket on the position after opening.
            entry_bucket: None,
        });
        self.open_requests.insert(request.idempotency_key.clone(), (request, fill.clone()));
        Ok(fill)
    }

    /// Execute a previously requested partial risk reduction only against a fresh quote.
    /// ExitReview is deliberately not auto-executed; it requires a separate explicit decision.
    pub fn execute_requested_reduction(
        &mut self, idempotency_key: String, position_id: &str,
        exit_quote_price: f64, quote_age_ms: u64, quote_fresh: bool,
        fee_fraction: f64, slippage_fraction: f64,
    ) -> Result<PaperFill, &'static str> {
        if let Some((prior_position, fill)) = self.adaptive_reductions.get(&idempotency_key) {
            return if prior_position == position_id { Ok(fill.clone()) } else { Err("idempotency_key_conflict") };
        }
        let basis_points = self.positions.get(position_id)
            .ok_or("position_not_found")?.requested_reduction_bps;
        if basis_points == 0 { return Err("no_reduction_requested"); }
        let request = PaperCloseRequest {
            idempotency_key: idempotency_key.clone(), position_id: position_id.to_string(),
            exit_reason: None, exit_quote_price, quote_age_ms, quote_fresh,
            close_fraction: basis_points as f64 / 10_000.0,
            fee_fraction, slippage_fraction,
        };
        let fill = self.close(request)?;
        if let Some(position) = self.positions.get_mut(position_id) {
            position.requested_reduction_bps = 0;
        }
        self.adaptive_reductions.insert(idempotency_key, (position_id.to_string(), fill.clone()));
        Ok(fill)
    }

    /// Persist an adaptive partial reduction before publishing the new local position.
    /// The caller must supply a fresh exact-quantity sell quote and explicit modeled costs.
    pub fn execute_requested_reduction_persisted(
        &mut self,
        client: &PaperLedgerClient,
        account_id: &str,
        idempotency_key: String,
        position_id: &str,
        exit_quote_price: f64,
        quote_age_ms: u64,
        fee_fraction: f64,
        slippage_fraction: f64,
    ) -> Result<PaperFill, String> {
        if let Some((prior_position, fill)) = self.adaptive_reductions.get(&idempotency_key) {
            return if prior_position == position_id {
                Ok(fill.clone())
            } else {
                Err("idempotency_key_conflict".into())
            };
        }
        let basis_points = self.positions.get(position_id)
            .ok_or("position_not_found")?.requested_reduction_bps;
        if basis_points == 0 { return Err("no_reduction_requested".into()); }
        let request = PaperCloseRequest {
            idempotency_key: idempotency_key.clone(),
            position_id: position_id.to_string(),
            exit_reason: Some(PaperExitReason::RiskLimit),
            exit_quote_price, quote_age_ms, quote_fresh: true,
            close_fraction: basis_points as f64 / 10_000.0,
            fee_fraction, slippage_fraction,
        };
        let mut candidate = self.clone();
        let fill = candidate.close(request.clone()).map_err(str::to_string)?;
        if let Some(position) = candidate.positions.get_mut(position_id) {
            position.requested_reduction_bps = 0;
        }
        let position = candidate.positions.get(position_id)
            .cloned().ok_or("paper_position_missing")?;
        client.record_exit(account_id, &request, &fill, &position)
            .map_err(|error| error.to_string())?;
        candidate.adaptive_reductions.insert(
            idempotency_key, (position_id.to_string(), fill.clone())
        );
        *self = candidate;
        Ok(fill)
    }

    pub fn close(&mut self, request: PaperCloseRequest) -> Result<PaperFill, &'static str> {
        if self.recovered_idempotency_keys.contains(&request.idempotency_key) {
            return Err("recovered_idempotency_key_requires_ledger_replay");
        }
        if let Some((prior, fill)) = self.close_requests.get(&request.idempotency_key) {
            return if prior == &request { Ok(fill.clone()) } else { Err("idempotency_key_conflict") };
        }
        if request.idempotency_key.is_empty() || request.idempotency_key.len() > 128 {
            return Err("invalid_order_identity");
        }
        if !request.quote_fresh || request.quote_age_ms > 3_000 {
            return Err("exit_quote_stale");
        }
        let v = [request.exit_quote_price, request.close_fraction,
            request.fee_fraction, request.slippage_fraction];
        if v.iter().any(|x| !x.is_finite()) || request.exit_quote_price <= 0.0
            || !(0.0..=1.0).contains(&request.close_fraction) || request.close_fraction <= 0.0
            || !(0.0..=0.10).contains(&request.fee_fraction)
            || !(0.0..=0.25).contains(&request.slippage_fraction) {
            return Err("invalid_execution_measurement");
        }
        let position = self.positions.get_mut(&request.position_id).ok_or("position_not_found")?;
        if position.closed || position.remaining_token_quantity <= 0.0 {
            return Err("position_already_closed");
        }
        let qty = position.remaining_token_quantity * request.close_fraction;
        let effective_price = request.exit_quote_price * (1.0 - request.slippage_fraction);
        let gross_proceeds = qty * effective_price;
        let fee = gross_proceeds * request.fee_fraction;
        let cost_basis = position.remaining_cost_basis_sol * request.close_fraction;
        let realized = gross_proceeds - fee - cost_basis;
        position.remaining_token_quantity -= qty;
        position.remaining_cost_basis_sol -= cost_basis;
        position.realized_net_pnl_sol += realized;
        if position.remaining_token_quantity <= 1e-12 {
            position.remaining_token_quantity = 0.0;
            position.remaining_cost_basis_sol = 0.0;
            position.closed = true;
            position.exit_review_required = false;
            position.requested_reduction_bps = 0;
        }
        let fill = PaperFill {
            idempotency_key: request.idempotency_key.clone(),
            position_id: request.position_id.clone(), side: PaperSide::Sell,
            filled_size_sol: gross_proceeds, token_quantity: qty, effective_price,
            fee_sol: fee, realized_net_pnl_sol: realized,
            remaining_token_quantity: position.remaining_token_quantity,
            partial: !position.closed,
        };
        self.close_requests.insert(request.idempotency_key.clone(), (request, fill.clone()));
        Ok(fill)
    }
}

/// Exercises portfolio concurrency, capital reserve and capacity recovery in the headless lab.
pub fn run_portfolio_lab_smoke() -> bool {
    let decision = StrategyDecision {
        action: EntryAction::EnterPaper, score: 85, estimated_position_sol: 0.2,
        pattern: crate::market::Pattern::BullishBreakout, reasons: vec![],
        stages_passed: 7, stages_total: 7, research_mode: false, calibration_mode: false, cohort_source: crate::bootstrap::CohortSource::Normal, edge_exception: None,
    };
    let mut book = PaperBook::default();
    if book.configure_portfolio(PortfolioRiskConfig {
        starting_capital_sol: 1.0,
        max_open_positions: 2,
        max_positions_per_mint: 1,
        max_single_position_fraction: 0.25,
        max_aggregate_exposure_fraction: 0.60,
        reserve_fraction: 0.30,
    }).is_err() { return false; }
    let make_entry = |id: &str, mint: &str| PaperOpenRequest {
        idempotency_key: format!("{id}-entry"), mint: mint.to_string(),
        decision: decision.clone(), entry_quote_price: 2.0, quote_age_ms: 100,
        quote_fresh: true, fill_fraction: 1.0, fee_fraction: 0.001,
        slippage_fraction: 0.01,
    };
    let first = match book.open(make_entry("portfolio-lab-a", "portfolio-mint-a")) {
        Ok(fill) => fill, Err(_) => return false,
    };
    if book.open(make_entry("portfolio-lab-b", "portfolio-mint-b")).is_err() {
        return false;
    }
    if book.open(make_entry("portfolio-lab-c", "portfolio-mint-c"))
        != Err("portfolio_max_open_positions_reached") { return false; }
    let full = book.portfolio_risk_snapshot().ok();
    if !full.as_ref().is_some_and(|s| s.open_positions == 2
        && s.remaining_position_slots == 0
        && s.open_exposure_sol <= s.equity_sol * 0.60
        && s.available_after_reserve_sol >= 0.0) { return false; }
    let exit = PaperCloseRequest {
        idempotency_key: "portfolio-lab-a-exit".into(),
        position_id: first.position_id.clone(), exit_reason: None, exit_quote_price: 2.2,
        quote_age_ms: 100, quote_fresh: true, close_fraction: 1.0,
        fee_fraction: 0.001, slippage_fraction: 0.01,
    };
    if book.close(exit).is_err() { return false; }
    let after_close = match book.portfolio_risk_snapshot() {
        Ok(snapshot) => snapshot, Err(_) => return false,
    };
    if after_close.open_positions != 1 || after_close.remaining_position_slots != 1 {
        return false;
    }
    if book.open(make_entry("portfolio-lab-c", "portfolio-mint-c")).is_err() {
        return false;
    }
    let final_state = match book.portfolio_risk_snapshot() {
        Ok(snapshot) => snapshot, Err(_) => return false,
    };
    final_state.open_positions == 2
        && final_state.open_exposure_sol <= final_state.equity_sol * 0.60
        && final_state.available_after_reserve_sol >= 0.0
}

fn realistic_negative_round_trip_quote() -> JupiterRoundTripQuote {
    JupiterRoundTripQuote {
        quote_id: 11,
        mint: "So11111111111111111111111111111111111111112".into(),
        age_ms: 400,
        quote_size_lamports: 100_000_000,
        buy_input_raw: 100_000_000,
        buy_output_raw: 1_000_000_000,
        sell_input_raw: 1_000_000_000,
        sell_output_lamports: 99_000_000,
        buy_router: "jupiter".into(),
        sell_router: "jupiter".into(),
        buy_price_impact_pct: 0.4,
        sell_price_impact_pct: 0.5,
        network_fees_complete: true,
        transfer_fee_complete: true,
        quote_only: true,
        transaction_built: false,
        simulated: false,
        execution_ready: false,
        indicative_only: true,
        token_decimals: Some(9),
        token_decimals_verified: true,
        buy_signature_fee_lamports: Some(5_000),
        buy_priority_fee_lamports: Some(1_000),
        buy_rent_fee_lamports: Some(0),
        sell_signature_fee_lamports: Some(5_000),
        sell_priority_fee_lamports: Some(1_000),
        sell_rent_fee_lamports: Some(0),
        buy_jito_tip_lamports: Some(0),
        sell_jito_tip_lamports: Some(0),
    }
}

fn realistic_strategy_input(
    round_trip_cost_fraction: f64,
    expected_gross_edge_fraction: f64,
    minimum_net_edge_fraction: f64,
) -> Option<StrategyInput> {
    use crate::rugpull::{MarketExitRisk, OwnershipRisk, RugpullSnapshot, TokenControlRisk};
    let mut candles = Vec::with_capacity(35);
    for index in 0..29 {
        let price = 10.0 + index as f64 * 0.01;
        candles.push(Candle {
            open: price, high: price + 0.2, low: (price - 0.1).max(0.1),
            close: price + 0.1, volume: 10.0,
        });
    }
    candles.extend([
        Candle { open: 10.0, high: 10.2, low: 9.9, close: 10.1, volume: 10.0 },
        Candle { open: 10.1, high: 10.3, low: 10.0, close: 10.2, volume: 10.0 },
        Candle { open: 10.2, high: 10.4, low: 10.1, close: 10.3, volume: 10.0 },
        Candle { open: 10.3, high: 10.5, low: 10.2, close: 10.4, volume: 10.0 },
        Candle { open: 10.4, high: 10.6, low: 10.3, close: 10.5, volume: 10.0 },
        Candle { open: 10.5, high: 11.2, low: 10.4, close: 11.0, volume: 20.0 },
    ]);
    let input = StrategyInput {
        onchain_graph: OnchainGraphEvidence {
            edge_count: 4, connected_wallets: 3, event_count: 12,
            evidence_count: 12, provider_confirmed_evidence_count: 12,
            provider_agreement_coverage_pct: Some(100.0),
            relation_types: 3, latest_event_age_ms: Some(250),
        },
        snapshot: crate::TokenSnapshot {
            age_seconds: 90, liquidity_sol: Some(50.0), market_cap_sol: Some(500.0),
            mint_authority_active: Some(false), freeze_authority_active: Some(false),
            top10_holder_pct: Some(20.0), creator_rug_rate: Some(0.0),
            buy_sell_ratio: Some(1.5), volume_5m_sol: Some(20.0),
            volume_1h_sol: Some(100.0), source_lag_ms: 100,
        },
        behaviour: LaunchBehaviour {
            age_seconds: 90, feed_gap_detected: false, creator_prior_launches_60m: Some(0),
            creator_sold_within_60s: Some(false), creator_bundle_supply_pct: Some(2.0),
            first_block_external_buyers: Some(3), sniper_wallets_first_3_blocks: Some(1),
            organic_buyers_30s: Some(15), unique_buyers_5m: Some(40), top10_holder_pct: Some(20.0),
            sell_depth_to_position_ratio: Some(3.0), wash_trade_suspected: Some(false), metadata_host: None,
        },
        rugpull: RugpullSnapshot {
            observed_at_ms: 10_000,
            controls: TokenControlRisk {
                mint_authority_active: Some(false), freeze_authority_active: Some(false),
                permanent_delegate: Some(false), transfer_hook_present: Some(false),
                default_frozen: Some(false), non_transferable: Some(false),
                transfer_fee_pct: Some(0.0), metadata_mutable: Some(false),
            },
            ownership: OwnershipRisk {
                creator_sold_supply_pct_60s: Some(0.0), creator_sold_supply_pct_5m: Some(0.0),
                related_wallet_supply_pct: Some(5.0), related_wallet_sold_supply_pct_5m: Some(0.0),
                top1_holder_pct: Some(5.0), top5_holder_pct: Some(20.0), top10_holder_pct: Some(35.0),
                creator_funding_cluster_detected: Some(false),
            },
            market: MarketExitRisk {
                liquidity_now_quote: Some(100.0), liquidity_60s_ago_quote: Some(100.0),
                price_drawdown_60s_pct: Some(2.0), organic_buyers_30s: Some(20),
                wash_trading_suspected: Some(false), sell_quote_available: Some(true),
                sell_quote_age_ms: Some(200), sell_price_impact_pct: Some(2.0),
                sell_depth_to_position_ratio: Some(5.0), feed_gap_detected: false,
            },
        },
        candles,
        execution: ExecutionReadiness {
            provider_count: 2, matching_provider_count: 2, mismatched_provider_count: 0,
            provider_agreement_coverage_pct: Some(100.0), slot_gap_detected: false,
            sell_quote_fresh: true, sell_quote_age_ms: Some(400),
            sell_depth_to_position_ratio: Some(3.0),
            round_trip_cost_fraction: Some(round_trip_cost_fraction),
            expected_gross_edge_fraction: Some(expected_gross_edge_fraction),
            minimum_net_edge_fraction: Some(minimum_net_edge_fraction),
            estimated_entry_impact_pct: Some(0.4), estimated_exit_impact_pct: Some(0.5),
            assessment_state: crate::strategy::ExecutionAssessmentState::Executable,
            assessment_unknown_components: Vec::new(),
        },
        account: AccountRisk {
            equity_sol: 10.0, risk_fraction: 0.005, stop_distance_fraction: 0.15,
            max_position_sol: 0.25, current_exposure_sol: 0.0, max_exposure_sol: 1.0,
            daily_loss_fraction: 0.0,
        },
        strategy_cohort: Some(TraderCohort::ConsistentlyProfitable),
        curve_mirror_observation: None,
        calibration_mode_allowed: false,
    };
    let decision = evaluate_entry(&input);
    if decision.action == EntryAction::EnterPaper && decision.estimated_position_sol > 0.0 {
        Some(input)
    } else {
        None
    }
}

/// Wiring regression: a realistic negative Jupiter round trip is a cost. When the
/// expected gross edge clears that cost, a paper position can open, and the closed
/// outcome is accepted by the reconciled `paper_edge_outcomes` projection and
/// appended to learner history. This does not claim out-of-sample profitability.
pub fn run_realistic_quote_paper_outcome_smoke() -> bool {
    let quote = realistic_negative_round_trip_quote();
    let gross = 0.08;
    let buffer = 0.01;
    if jupiter_round_trip_quote_model_eligible(None, Some(gross), Some(buffer), false) {
        return false;
    }
    let mut stale = quote.clone();
    stale.age_ms = 3_001;
    if jupiter_round_trip_quote_model_eligible(Some(&stale), Some(gross), Some(buffer), false) {
        return false;
    }
    let mut expensive = quote.clone();
    expensive.sell_output_lamports = 76_000_000;
    if jupiter_round_trip_quote_model_eligible(Some(&expensive), Some(0.90), Some(buffer), false) {
        return false;
    }
    if jupiter_round_trip_quote_model_eligible(Some(&quote), Some(0.02), Some(buffer), false) {
        return false;
    }
    let model = match assess_jupiter_round_trip_quote_model(&quote, Some(gross), Some(buffer), false) {
        Ok(model) if model.paper_model_eligible && model.route_return_pct < 0.0 => model,
        _ => return false,
    };
    let cost = match model.round_trip_cost_fraction {
        Some(cost) if cost > 0.0 => cost,
        _ => return false,
    };
    let Some(input) = realistic_strategy_input(cost, gross, buffer) else { return false; };
    let runtime = AdaptiveNetEdgeRuntime::default();
    if runtime.learner.recorded_count() != 0 { return false; }
    let key = SetupKey { regime: 1, setup: 7 };
    let mut book = PaperBook::default();
    let request = PaperOpenRequest {
        idempotency_key: "realistic-quote-paper-entry".into(),
        mint: "lab-realistic-mint".into(),
        decision: StrategyDecision {
            action: EntryAction::Watch, score: 0, estimated_position_sol: 0.0,
            pattern: crate::market::Pattern::InsufficientData, reasons: vec![],
            stages_passed: 0, stages_total: 7, research_mode: false, calibration_mode: false, cohort_source: crate::bootstrap::CohortSource::Normal, edge_exception: None,
        },
        entry_quote_price: 11.0,
        quote_age_ms: quote.age_ms,
        quote_fresh: true,
        fill_fraction: 1.0,
        fee_fraction: 0.001,
        slippage_fraction: 0.005,
    };
    let fill = match book.open_adaptive(&runtime, &input, key, request) {
        Ok(fill) if fill.filled_size_sol > 0.0 => fill,
        _ => return false,
    };
    let still_open = book.position(&fill.position_id)
        .is_some_and(|position| !position.closed && position.remaining_token_quantity > 0.0);
    if !still_open { return false; }
    let exit = PaperCloseRequest {
        idempotency_key: "realistic-quote-paper-exit".into(),
        position_id: fill.position_id.clone(),
        exit_reason: None,
        exit_quote_price: 11.4,
        quote_age_ms: 200,
        quote_fresh: true,
        close_fraction: 1.0,
        fee_fraction: 0.001,
        slippage_fraction: 0.005,
    };
    if book.close(exit).is_err() { return false; }
    let Some(position) = book.position(&fill.position_id) else { return false; };
    if !position.closed { return false; }
    let entry_notional = fill.filled_size_sol + fill.fee_sol;
    if !(entry_notional.is_finite() && entry_notional > 0.0) { return false; }
    let net_return = position.realized_net_pnl_sol / entry_notional;
    if !net_return.is_finite() || !(-1.0..=10.0).contains(&net_return) { return false; }
    if position.realized_net_pnl_sol.signum() != net_return.signum() { return false; }
    let body = format!(
        r#"{{"reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes","limit":1,"has_more":false,"next_cursor":1,"outcomes":[{{"outcome_id":1,"position_id":"{}","regime":{},"setup":{},"net_return_fraction":{},"outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","closed_at_ms":1700000000000,"indicator_features":null}}]}}"#,
        fill.position_id, key.regime, key.setup, net_return,
    );
    let Ok(page) = parse_edge_history_page(&body) else { return false; };
    if page.next_cursor != Some(1) || page.has_more || page.outcomes.len() != 1 { return false; }
    if page.outcomes[0].position_id != fill.position_id { return false; }
    if page.outcomes[0].net_return_fraction.signum() != position.realized_net_pnl_sol.signum() {
        return false;
    }
    let mut learning = AdaptiveNetEdgeRuntime::default();
    if learning.record_reconciled_closed_trade(&book, page.outcomes[0].clone()).is_err() {
        return false;
    }
    learning.learner.recorded_count() == 1
}

/// One deterministic open/partial-close smoke scenario used by the persistent lab daemon.
pub fn run_lab_smoke() -> bool {
    let decision = StrategyDecision {
        action: EntryAction::EnterPaper, score: 85, estimated_position_sol: 0.2,
        pattern: crate::market::Pattern::BullishBreakout, reasons: vec![],
        stages_passed: 7, stages_total: 7, research_mode: false, calibration_mode: false, cohort_source: crate::bootstrap::CohortSource::Normal, edge_exception: None,
    };
    let mut book = PaperBook::default();
    let open = PaperOpenRequest {
        idempotency_key: "lab-paper-entry".into(), mint: "lab-mint".into(), decision,
        entry_quote_price: 2.0, quote_age_ms: 100, quote_fresh: true,
        fill_fraction: 1.0, fee_fraction: 0.001, slippage_fraction: 0.01,
    };
    let entry = match book.open(open) { Ok(v) => v, Err(_) => return false };
    let exit = PaperCloseRequest {
        idempotency_key: "lab-paper-exit".into(), position_id: entry.position_id.clone(),
        exit_reason: None, exit_quote_price: 2.2, quote_age_ms: 100, quote_fresh: true,
        close_fraction: 1.0, fee_fraction: 0.001, slippage_fraction: 0.01,
    };
    match book.close(exit) {
        Ok(fill) => book.position(&entry.position_id)
            .map(|p| p.closed && p.remaining_token_quantity == 0.0
                && p.realized_net_pnl_sol.is_finite()
                && (p.realized_net_pnl_sol - fill.realized_net_pnl_sol).abs() < 1e-9)
            .unwrap_or(false),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn realistic_negative_round_trip_reaches_edge_outcome_and_learner() {
        assert!(run_realistic_quote_paper_outcome_smoke());
    }

    /// D7: the entry bucket travels with the position. An adaptive open with
    /// `SetupKey{regime:1, setup:3}` stamps the bucket on the book position,
    /// a recovery snapshot carrying the same bucket restores it, and a legacy
    /// snapshot without a bucket restores `None` (explicit pooled fallback).
    #[test]
    fn adaptive_open_persists_entry_bucket_and_recovery_restores_it() {
        let quote = realistic_negative_round_trip_quote();
        let gross = 0.08;
        let buffer = 0.01;
        let cost = assess_jupiter_round_trip_quote_model(&quote, Some(gross), Some(buffer), false)
            .ok().and_then(|model| model.round_trip_cost_fraction)
            .expect("realistic round-trip cost");
        let input = realistic_strategy_input(cost, gross, buffer)
            .expect("realistic strategy input");
        let runtime = AdaptiveNetEdgeRuntime::default();
        let key = SetupKey { regime: 1, setup: 3 };
        let mut book = PaperBook::default();
        let request = PaperOpenRequest {
            idempotency_key: "bucket-paper-entry".into(),
            mint: "lab-bucket-mint".into(),
            decision: StrategyDecision {
                action: EntryAction::Watch, score: 0, estimated_position_sol: 0.0,
                pattern: crate::market::Pattern::InsufficientData, reasons: vec![],
                stages_passed: 0, stages_total: 7, research_mode: false, calibration_mode: false, cohort_source: crate::bootstrap::CohortSource::Normal, edge_exception: None,
            },
            entry_quote_price: 11.0,
            quote_age_ms: quote.age_ms,
            quote_fresh: true,
            fill_fraction: 1.0,
            fee_fraction: 0.001,
            slippage_fraction: 0.005,
        };
        let fill = book.open_adaptive(&runtime, &input, key, request)
            .expect("adaptive open stamps the entry bucket");
        assert_eq!(book.position(&fill.position_id).unwrap().entry_bucket, Some(key));
        let recovered = |entry_regime: Option<u8>, entry_setup: Option<u16>| {
            PaperRecoverySnapshot {
                account_mode: "validated".into(), paused: false, entries_frozen: false,
                entry_freeze_cause: String::new(),
                positions: vec![RecoveredPaperPosition {
                    position_id: fill.position_id.clone(), mint: "lab-bucket-mint".into(),
                    remaining_token_quantity: fill.token_quantity,
                    remaining_cost_basis_sol: fill.filled_size_sol + fill.fee_sol,
                    realized_net_pnl_sol: 0.0, closed: false, research_mode: false,
                    exit_review_required: false, requested_reduction_bps: 0,
                    entry_regime, entry_setup,
                }],
                seen_idempotency_keys: vec![],
            }
        };
        let restored = PaperBook::from_recovery(recovered(Some(1), Some(3))).unwrap();
        assert_eq!(restored.position(&fill.position_id).unwrap().entry_bucket, Some(key));
        let legacy = PaperBook::from_recovery(recovered(None, None)).unwrap();
        assert_eq!(legacy.position(&fill.position_id).unwrap().entry_bucket, None);
    }

    #[test]
    fn p0_buy_commit_failpoint_is_localnet_origin_only() {
        use crate::paper_execution_evidence::SimulationOrigin;
        assert!(p0_failpoint_after_buy_commit_enabled(
            SimulationOrigin::LocalValidatorConfirmedExecution, Some("1")));
        assert!(!p0_failpoint_after_buy_commit_enabled(
            SimulationOrigin::LocalDeterministicValidator, Some("1")));
        assert!(!p0_failpoint_after_buy_commit_enabled(
            SimulationOrigin::LocalValidatorConfirmedExecution, Some("0")));
        assert!(!p0_failpoint_after_buy_commit_enabled(
            SimulationOrigin::LocalValidatorConfirmedExecution, None));
    }
    use crate::adaptive::{AdaptiveDecision, MarketRegime, PositionAction};
    use crate::strategy::{EntryAction, StrategyDecision};
    fn decision()->StrategyDecision {
        StrategyDecision{action:EntryAction::EnterPaper,score:85,estimated_position_sol:0.2,
            pattern:crate::market::Pattern::BullishBreakout,reasons:vec![],stages_passed:7,stages_total:7,research_mode:false,calibration_mode:false,cohort_source:crate::bootstrap::CohortSource::Normal,edge_exception:None}
    }
    fn open_request()->PaperOpenRequest {
        PaperOpenRequest{idempotency_key:"mint-A-entry-1".into(),mint:"mint-A".into(),decision:decision(),
            entry_quote_price:2.0,quote_age_ms:200,quote_fresh:true,fill_fraction:1.0,
            fee_fraction:0.001,slippage_fraction:0.01}
    }
    #[test] fn recovery_restores_positions_and_blocks_replayed_keys() {
        let snapshot = PaperRecoverySnapshot {
            account_mode: "validated".into(), paused: false, entries_frozen: false, entry_freeze_cause: String::new(),
            positions: vec![RecoveredPaperPosition {
                position_id: "restored-1".into(), mint: "mint-A".into(),
                remaining_token_quantity: 2.0, remaining_cost_basis_sol: 0.2,
                realized_net_pnl_sol: -0.01, closed: false, research_mode: false,
                exit_review_required: true, requested_reduction_bps: 2500,
                entry_regime: None, entry_setup: None,
            }],
            seen_idempotency_keys: vec!["old-entry".into(), "old-exit".into()],
        };
        let mut book = PaperBook::from_recovery(snapshot).unwrap();
        assert_eq!(book.position("restored-1").unwrap().remaining_token_quantity, 2.0);
        let mut req = open_request(); req.idempotency_key = "old-entry".into();
        assert_eq!(book.open(req), Err("recovered_idempotency_key_requires_ledger_replay"));
        let close = PaperCloseRequest { idempotency_key: "old-exit".into(),
            position_id: "restored-1".into(), exit_reason: None, exit_quote_price: 2.0, quote_age_ms: 10,
            quote_fresh: true, close_fraction: 1.0, fee_fraction: 0.001, slippage_fraction: 0.0 };
        assert_eq!(book.close(close), Err("recovered_idempotency_key_requires_ledger_replay"));
    }
    #[test] fn stale_input_freeze_releases_and_risk_freeze_does_not() {
        let mut book = PaperBook::default();
        book.apply_recorded_entry_freeze("latch_stale").unwrap();
        assert!(book.risk_state().new_entries_frozen);
        assert!(!book.risk_state().strategy_paused);
        assert_eq!(book.risk_state().entry_freeze_cause, ENTRY_FREEZE_STALE);
        book.apply_recorded_entry_freeze("release_stale").unwrap();
        assert!(!book.risk_state().new_entries_frozen);
        assert!(book.risk_state().entry_freeze_cause.is_empty());

        book.apply_recorded_entry_freeze("latch_risk").unwrap();
        assert_eq!(book.apply_recorded_entry_freeze("release_stale"), Err("stale_entry_freeze_not_releasable"));
        assert_eq!(book.risk_state().entry_freeze_cause, ENTRY_FREEZE_RISK);
        book.apply_recorded_entry_freeze("latch_pause").unwrap();
        assert!(book.risk_state().strategy_paused);
        assert_eq!(book.apply_recorded_entry_freeze("release_stale"), Err("stale_entry_freeze_not_releasable"));
    }

    #[test] fn paused_account_without_a_cause_is_an_integrity_latch() {
        let snapshot = PaperRecoverySnapshot {
            account_mode: "validated".into(), paused: true, entries_frozen: true,
            entry_freeze_cause: String::new(), positions: vec![], seen_idempotency_keys: vec![],
        };
        let book = PaperBook::from_recovery(snapshot).unwrap();
        assert_eq!(book.risk_state().entry_freeze_cause, ENTRY_FREEZE_INTEGRITY);
        assert!(book.risk_state().strategy_paused);
    }

    #[test] fn explicit_stale_cause_can_be_recovered_after_restart() {
        let snapshot = PaperRecoverySnapshot {
            account_mode: "research".into(), paused: false, entries_frozen: true,
            entry_freeze_cause: ENTRY_FREEZE_STALE.into(),
            positions: vec![], seen_idempotency_keys: vec![],
        };
        let mut book = PaperBook::from_recovery(snapshot).unwrap();
        assert!(!book.risk_state().strategy_paused);
        book.apply_recorded_entry_freeze("release_stale").unwrap();
        assert!(!book.risk_state().new_entries_frozen);
    }

    #[test] fn operator_unpause_is_adopted_when_positions_still_match() {
        let paused = PaperRecoverySnapshot {
            account_mode: "research".into(), paused: true, entries_frozen: true,
            entry_freeze_cause: ENTRY_FREEZE_INTEGRITY.into(),
            positions: vec![], seen_idempotency_keys: vec![],
        };
        let mut book = PaperBook::from_recovery(paused).unwrap();
        assert!(book.risk_state().strategy_paused);
        let cleared = PaperRecoverySnapshot {
            account_mode: "research".into(), paused: false, entries_frozen: false,
            entry_freeze_cause: String::new(),
            positions: vec![], seen_idempotency_keys: vec![],
        };
        assert_eq!(book.reconcile_snapshot(cleared), Ok(()));
        assert!(!book.risk_state().new_entries_frozen);
        assert!(!book.risk_state().strategy_paused);
        assert!(book.risk_state().entry_freeze_cause.is_empty());
    }

    #[test] fn recovery_freezes_entries_for_paused_account() {
        let snapshot = PaperRecoverySnapshot { account_mode: "validated".into(), paused: true,
            entries_frozen: false, entry_freeze_cause: String::new(), positions: vec![], seen_idempotency_keys: vec![] };
        let mut book = PaperBook::from_recovery(snapshot).unwrap();
        assert!(book.risk_state().new_entries_frozen);
        assert!(book.risk_state().strategy_paused);
        assert_eq!(book.open(open_request()), Err("new_entries_disabled"));
    }
    #[test] fn recovery_rejects_non_finite_position_state() {
        let snapshot = PaperRecoverySnapshot { account_mode: "validated".into(), paused: false,
            entries_frozen: false, entry_freeze_cause: String::new(), positions: vec![RecoveredPaperPosition {
                position_id: "x".into(), mint: "mint".into(), remaining_token_quantity: f64::NAN,
                remaining_cost_basis_sol: 0.1, realized_net_pnl_sol: 0.0, closed: false,
                research_mode: false, exit_review_required: false, requested_reduction_bps: 0,
                entry_regime: None, entry_setup: None,
            }], seen_idempotency_keys: vec![] };
        assert_eq!(PaperBook::from_recovery(snapshot).err(), Some("invalid_recovered_position"));
    }
    #[test] fn periodic_reconciliation_accepts_identical_recovered_state() {
        let snapshot = PaperRecoverySnapshot {
            account_mode: "validated".into(), paused: false, entries_frozen: false, entry_freeze_cause: String::new(),
            positions: vec![RecoveredPaperPosition {
                position_id: "position-1".into(), mint: "mint-1".into(),
                remaining_token_quantity: 1.0, remaining_cost_basis_sol: 0.1,
                realized_net_pnl_sol: -0.02, closed: false, research_mode: false,
                exit_review_required: true, requested_reduction_bps: 1500,
                entry_regime: None, entry_setup: None,
            }],
            seen_idempotency_keys: vec!["entry-1".into(), "exit-1".into()],
        };
        let mut book = PaperBook::from_recovery(snapshot.clone()).unwrap();
        assert_eq!(book.reconcile_snapshot(snapshot), Ok(()));
        assert!(!book.risk_state().new_entries_frozen);
    }

    #[test] fn periodic_reconciliation_freezes_entries_on_position_drift() {
        let initial = PaperRecoverySnapshot {
            account_mode: "validated".into(), paused: false, entries_frozen: false, entry_freeze_cause: String::new(),
            positions: vec![RecoveredPaperPosition {
                position_id: "position-1".into(), mint: "mint-1".into(),
                remaining_token_quantity: 1.0, remaining_cost_basis_sol: 0.1,
                realized_net_pnl_sol: 0.0, closed: false, research_mode: false,
                exit_review_required: false, requested_reduction_bps: 0,
                entry_regime: None, entry_setup: None,
            }],
            seen_idempotency_keys: vec!["entry-1".into()],
        };
        let mut book = PaperBook::from_recovery(initial).unwrap();
        let divergent = PaperRecoverySnapshot {
            account_mode: "validated".into(), paused: false, entries_frozen: false, entry_freeze_cause: String::new(),
            positions: vec![RecoveredPaperPosition {
                position_id: "position-1".into(), mint: "mint-1".into(),
                remaining_token_quantity: 0.5, remaining_cost_basis_sol: 0.05,
                realized_net_pnl_sol: 0.0, closed: false, research_mode: false,
                exit_review_required: false, requested_reduction_bps: 0,
                entry_regime: None, entry_setup: None,
            }],
            seen_idempotency_keys: vec!["entry-1".into()],
        };
        assert_eq!(book.reconcile_snapshot(divergent), Err("paper_ledger_state_diverged"));
        assert!(book.risk_state().new_entries_frozen);
        assert!(book.risk_state().strategy_paused);
        assert_eq!(book.open(open_request()), Err("new_entries_disabled"));
    }

    #[test] fn portfolio_caps_open_positions_and_reports_remaining_capacity() {
        let mut book = PaperBook::default();
        book.configure_portfolio(PortfolioRiskConfig {
            starting_capital_sol: 1.0,
            max_open_positions: 2,
            max_positions_per_mint: 1,
            max_single_position_fraction: 0.25,
            max_aggregate_exposure_fraction: 0.60,
            reserve_fraction: 0.30,
        }).unwrap();
        let first = book.open(open_request()).unwrap();
        let mut second_request = open_request();
        second_request.idempotency_key = "mint-B-entry-1".into();
        second_request.mint = "mint-B".into();
        book.open(second_request).unwrap();
        let snapshot = book.portfolio_risk_snapshot().unwrap();
        assert_eq!(snapshot.open_positions, 2);
        assert_eq!(snapshot.remaining_position_slots, 0);
        assert!((snapshot.open_exposure_sol - 0.4004).abs() < 1e-9);
        let mut third = open_request();
        third.idempotency_key = "mint-C-entry-1".into();
        third.mint = "mint-C".into();
        assert_eq!(book.open(third), Err("portfolio_max_open_positions_reached"));
        assert!(book.position(&first.position_id).is_some());
    }

    #[test] fn portfolio_default_allows_exactly_one_open_position() {
        // Audit 2026-12-09 P1-3: the default must match the real maximum (1).
        // The account risk snapshot has no mark-to-market and goes partial
        // with any open position, so a second entry was already unreachable.
        assert_eq!(PortfolioRiskConfig::default().max_open_positions, 1);
        let mut book = PaperBook::default();
        book.open(open_request()).unwrap();
        let snapshot = book.portfolio_risk_snapshot().unwrap();
        assert_eq!(snapshot.max_open_positions, 1);
        assert_eq!(snapshot.remaining_position_slots, 0);
        let mut second = open_request();
        second.idempotency_key = "mint-B-entry-1".into();
        second.mint = "mint-B".into();
        assert_eq!(book.open(second), Err("portfolio_max_open_positions_reached"));
    }

    #[test] fn portfolio_rejects_duplicate_mint_and_single_position_over_cap() {
        // Explicit 2-position config: with the default cap of 1 the second
        // open would fail on the position cap before reaching the per-mint
        // check, so the per-mint rejection needs headroom to be observable.
        let mut book = PaperBook::default();
        book.configure_portfolio(PortfolioRiskConfig {
            starting_capital_sol: 10.0,
            max_open_positions: 2,
            max_positions_per_mint: 1,
            max_single_position_fraction: 0.10,
            max_aggregate_exposure_fraction: 0.60,
            reserve_fraction: 0.30,
        }).unwrap();
        let mut same_mint = open_request();
        book.open(same_mint.clone()).unwrap();
        same_mint.idempotency_key = "mint-A-entry-2".into();
        assert_eq!(book.open(same_mint), Err("portfolio_max_positions_per_mint_reached"));

        let mut small = PaperBook::default();
        small.configure_portfolio(PortfolioRiskConfig {
            starting_capital_sol: 1.0,
            max_open_positions: 5,
            max_positions_per_mint: 1,
            max_single_position_fraction: 0.10,
            max_aggregate_exposure_fraction: 0.60,
            reserve_fraction: 0.30,
        }).unwrap();
        assert_eq!(small.open(open_request()), Err("portfolio_single_position_cap_exceeded"));
    }

    #[test] fn portfolio_configuration_rejects_exposure_that_consumes_reserve() {
        let mut book = PaperBook::default();
        let invalid = PortfolioRiskConfig {
            starting_capital_sol: 1.0,
            max_open_positions: 5,
            max_positions_per_mint: 1,
            max_single_position_fraction: 0.5,
            max_aggregate_exposure_fraction: 0.8,
            reserve_fraction: 0.3,
        };
        assert_eq!(book.configure_portfolio(invalid), Err("invalid_portfolio_risk_config"));
    }

    #[test] fn paper_entry_creates_position_and_accounts_entry_costs() {
        let mut b=PaperBook::default();let f=b.open(open_request()).unwrap();
        assert_eq!(f.side,PaperSide::Buy);assert!(!f.partial);
        let p=b.position("mint-A-entry-1").unwrap();
        assert!((p.remaining_cost_basis_sol-0.2002).abs()<1e-9);
    }
    #[test] fn exploratory_research_entry_is_labeled_and_stays_paper_only() {
        let mut b=PaperBook::default();let mut r=open_request();
        r.decision.action=EntryAction::EnterPaperResearch;r.decision.research_mode=true;
        let f=b.open(r).unwrap();
        assert!(b.position(&f.position_id).unwrap().research_mode);
    }
    #[test] fn partial_entry_cancels_unfilled_remainder() {
        let mut b=PaperBook::default();let mut r=open_request();r.fill_fraction=0.4;
        let f=b.open(r).unwrap();assert!(f.partial);assert!((f.filled_size_sol-0.08).abs()<1e-9);
    }
    #[test] fn duplicate_entry_is_idempotent_and_conflict_is_rejected() {
        let mut b=PaperBook::default();let r=open_request();let a=b.open(r.clone()).unwrap();
        assert_eq!(b.open(r).unwrap(),a);
        let mut conflict=open_request();conflict.entry_quote_price=3.0;
        assert_eq!(b.open(conflict),Err("idempotency_key_conflict"));
        assert_eq!(b.positions().len(),1);
    }
    #[test] fn research_action_requires_research_mode_flag() {
        let mut b=PaperBook::default();let mut r=open_request();
        r.decision.action=EntryAction::EnterPaperResearch;r.decision.research_mode=false;
        assert_eq!(b.open(r),Err("paper_mode_mismatch"));
    }
    #[test] fn stale_entry_quote_blocks_paper_fill() {
        let mut b=PaperBook::default();let mut r=open_request();r.quote_age_ms=4_000;
        assert_eq!(b.open(r),Err("entry_quote_stale"));
    }
    #[test] fn decision_must_authorize_paper_only() {
        let mut b=PaperBook::default();let mut r=open_request();r.decision.action=EntryAction::Watch;
        assert_eq!(b.open(r),Err("strategy_did_not_authorize_paper_entry"));
    }
    #[test] fn exit_reason_wire_vocabulary_matches_collector_contract() {
        assert_eq!(PaperExitReason::StopLoss.as_str(), "stop_loss");
        assert_eq!(PaperExitReason::TakeProfit.as_str(), "take_profit");
        assert_eq!(PaperExitReason::TrailingStop.as_str(), "trailing_stop");
        assert_eq!(PaperExitReason::TimeStop.as_str(), "time_stop");
        assert_eq!(PaperExitReason::SignalReversal.as_str(), "signal_reversal");
        assert_eq!(PaperExitReason::LiquidityRisk.as_str(), "liquidity_risk");
        assert_eq!(PaperExitReason::RiskLimit.as_str(), "risk_limit");
        assert_eq!(PaperExitReason::Manual.as_str(), "manual");
        assert_eq!(PaperExitReason::Unknown.as_str(), "unknown");
    }
    #[test] fn partial_exit_realizes_net_pnl_and_keeps_remaining_cost_basis() {
        let mut b=PaperBook::default();b.open(open_request()).unwrap();
        let r=PaperCloseRequest{idempotency_key:"exit-half".into(),position_id:"mint-A-entry-1".into(),exit_reason:None,
            exit_quote_price:2.5,quote_age_ms:300,quote_fresh:true,close_fraction:0.5,
            fee_fraction:0.001,slippage_fraction:0.01};
        let f=b.close(r).unwrap();assert!(f.partial);assert!(f.realized_net_pnl_sol>0.0);
        let p=b.position("mint-A-entry-1").unwrap();assert!(!p.closed);
        assert!((p.remaining_cost_basis_sol-0.1001).abs()<1e-9);
    }
    #[test] fn duplicate_exit_does_not_double_count_realized_pnl() {
        let mut b=PaperBook::default();b.open(open_request()).unwrap();
        let r=PaperCloseRequest{idempotency_key:"exit-half".into(),position_id:"mint-A-entry-1".into(),exit_reason:None,
            exit_quote_price:2.5,quote_age_ms:300,quote_fresh:true,close_fraction:0.5,
            fee_fraction:0.001,slippage_fraction:0.01};
        let a=b.close(r.clone()).unwrap();assert_eq!(b.close(r).unwrap(),a);
        assert!((b.position("mint-A-entry-1").unwrap().realized_net_pnl_sol-a.realized_net_pnl_sol).abs()<1e-9);
    }
    #[test] fn full_exit_closes_position() {
        let mut b=PaperBook::default();b.open(open_request()).unwrap();
        let r=PaperCloseRequest{idempotency_key:"exit-all".into(),position_id:"mint-A-entry-1".into(),exit_reason:None,
            exit_quote_price:1.5,quote_age_ms:300,quote_fresh:true,close_fraction:1.0,
            fee_fraction:0.001,slippage_fraction:0.01};
        let f=b.close(r).unwrap();assert_eq!(f.remaining_token_quantity,0.0);
        assert!(b.position("mint-A-entry-1").unwrap().closed);
    }
    #[test] fn adaptive_reduction_executes_only_with_fresh_quote() {
        let mut b=PaperBook::default();b.open(open_request()).unwrap();
        let d=AdaptiveDecision{regime:MarketRegime::Distribution,
            actions:vec![PositionAction::ReduceExposure{basis_points:2500}],
            adverse_observations:2,reasons:vec!["market_distribution_detected"]};
        b.apply_adaptive_decision(&d);
        let f=b.execute_requested_reduction("adaptive-cut-1".into(),"mint-A-entry-1",
            1.8,200,true,0.001,0.01).unwrap();
        assert!(f.partial);
        assert!((f.token_quantity/f.remaining_token_quantity-1.0/3.0).abs()<1e-8);
        assert_eq!(b.position("mint-A-entry-1").unwrap().requested_reduction_bps,0);
        let retry=b.execute_requested_reduction("adaptive-cut-1".into(),"mint-A-entry-1",
            1.8,200,true,0.001,0.01).unwrap();
        assert_eq!(retry,f);
    }
    #[test] fn stale_quote_cannot_execute_adaptive_reduction() {
        let mut b=PaperBook::default();b.open(open_request()).unwrap();
        let d=AdaptiveDecision{regime:MarketRegime::Distribution,
            actions:vec![PositionAction::ReduceExposure{basis_points:2500}],
            adverse_observations:2,reasons:vec!["market_distribution_detected"]};
        b.apply_adaptive_decision(&d);
        assert_eq!(b.execute_requested_reduction("adaptive-cut-1".into(),"mint-A-entry-1",
            1.8,5000,false,0.001,0.01),Err("exit_quote_stale"));
        assert!(!b.position("mint-A-entry-1").unwrap().closed);
    }
    #[test] fn persisted_strategy_candles_must_be_fresh_and_complete() {
        let candles = (0..35).map(|i| (
            i * 60_000,
            Candle { open: 1.0, high: 1.1, low: 0.9, close: 1.0, volume: 10.0 }
        )).collect();
        let fresh = OhlcvHistory {
            pair_address: Some("pair".into()), fresh: true, reason: None,
            latest_age_seconds: Some(20.0), candles,
        };
        assert_eq!(require_fresh_strategy_candles(&fresh).unwrap().len(), 35);

        let stale = OhlcvHistory {
            pair_address: Some("pair".into()), fresh: false, reason: Some("stale_candles".into()),
            latest_age_seconds: Some(180.0), candles: fresh.candles.clone(),
        };
        assert!(require_fresh_strategy_candles(&stale).unwrap_err().contains("not_fresh"));
    }

    #[test] fn persisted_strategy_candles_reject_gaps_even_if_marked_fresh() {
        let candles = (0..35).map(|i| (
            i * 60_000,
            Candle { open: 1.0, high: 1.1, low: 0.9, close: 1.0, volume: 10.0 }
        )).collect::<Vec<_>>();
        let mut candles = candles;
        candles[18].0 += 60_000;
        let history = OhlcvHistory {
            pair_address: Some("pair".into()), fresh: true, reason: None,
            latest_age_seconds: Some(20.0), candles,
        };
        assert_eq!(
            require_fresh_strategy_candles(&history).unwrap_err(),
            "strategy_input_ohlcv_candle_gap_or_order_error"
        );
    }

    #[test] fn persisted_strategy_candles_reject_invalid_ohlcv() {
        let candles = (0..35).map(|i| (
            i * 60_000,
            Candle { open: 1.0, high: 1.1, low: 0.9, close: 1.0, volume: 10.0 }
        )).collect::<Vec<_>>();
        let mut candles = candles;
        candles[12].1.high = f64::NAN;
        let history = OhlcvHistory {
            pair_address: Some("pair".into()), fresh: true, reason: None,
            latest_age_seconds: Some(20.0), candles,
        };
        assert_eq!(
            require_fresh_strategy_candles(&history).unwrap_err(),
            "strategy_input_ohlcv_contains_invalid_candle"
        );
    }

    #[test] fn exit_review_is_not_an_automatic_full_exit() {
        let mut b=PaperBook::default();b.open(open_request()).unwrap();
        let d=AdaptiveDecision{regime:MarketRegime::Capitulation,
            actions:vec![PositionAction::ExitReview],adverse_observations:1,
            reasons:vec!["critical_liquidity_or_price_deterioration"]};
        b.apply_adaptive_decision(&d);
        let p=b.position("mint-A-entry-1").unwrap();
        assert!(p.exit_review_required);assert!(!p.closed);
    }
    #[test] fn adaptive_actions_freeze_entries_and_mark_open_positions() {
        let mut b=PaperBook::default();b.open(open_request()).unwrap();
        let d=AdaptiveDecision{regime:MarketRegime::Distribution,
            actions:vec![PositionAction::FreezeNewEntries,PositionAction::ReduceExposure{basis_points:2500},PositionAction::ExitReview],
            adverse_observations:2,reasons:vec!["market_distribution_detected"]};
        b.apply_adaptive_decision(&d);
        assert!(b.risk_state().new_entries_frozen);
        let p=b.position("mint-A-entry-1").unwrap();
        assert!(p.exit_review_required);assert_eq!(p.requested_reduction_bps,2500);
        let mut blocked=open_request();blocked.idempotency_key="mint-B-entry-1".into();blocked.mint="mint-B".into();
        assert_eq!(b.open(blocked),Err("new_entries_disabled"));
    }
}
