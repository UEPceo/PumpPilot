//! Live execution shell. It ships disarmed.
//!
//! Paper is the only mode a missing or unknown configuration can resolve to.
//! Arming is fail-closed: every operator opt-in, out-of-sample gate, feed check
//! and risk limit has to be present at once. This crate does not embed a passing
//! strategy, a private key, or a mainnet client. `network_broadcast_reachable`
//! stays false. Jupiter is a dry-run venue interface only.
//!
//! Statistical gates call `statistics::mean_hac_lower_bound_95` and
//! `edge_optimizer::NetEdgeLearner::assess`. Feed health calls
//! `collector::evaluate_feed_health`. Regime freezes call `AdaptiveController`.
//! Order size calls `market::position_size_with_costs`. None of those thresholds
//! are loosened; the live daily-loss and per-trade checks are stricter than the
//! paper sizing function.

use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::adaptive::{AdaptiveController, MarketRegime, PositionAction, RegimeObservation};
use crate::collector::{evaluate_feed_health, CollectorConfig, FeedHeartbeat};
use crate::edge_optimizer::{EdgeAction, NetEdgeLearner, SetupKey};
use crate::market::position_size_with_costs;
use crate::portfolio_allocator::{
    allocate_portfolio, paper_allocation_fraction, strategy_policy, AllocationContext,
    StrategyInput,
};
use crate::statistics::mean_hac_lower_bound_95;

/// No checked-in strategy has passed the out-of-sample gates. Do not flip this
/// because a unit test built a synthetic series.
pub const REPOSITORY_HAS_PASSING_OOS_STRATEGY: bool = false;
/// This build has no mainnet transport. Dry-run receipts copy this flag.
pub const NETWORK_BROADCAST_IMPLEMENTED: bool = false;
/// The signer interface does not produce a chain signature in this build.
pub const CHAIN_SIGNATURE_IMPLEMENTED: bool = false;

pub const MIN_OOS_TRADES: usize = 300;
pub const MIN_PROFIT_FACTOR: f64 = 1.35;
pub const MAX_DRAWDOWN_FRACTION: f64 = 0.15;
pub const MIN_COST_STRESS: f64 = 1.5;
pub const MAX_FEE_DRAG: f64 = 0.40;
/// Stricter than `position_size_with_costs`, which blocks at 3%.
pub const DAILY_LOSS_FREEZE: f64 = 0.02;
/// Same 1% cap as `evaluate_entry`. Stricter than the 2% paper sizing cap.
pub const MAX_PER_TRADE_RISK: f64 = 0.01;
pub const MIN_HEALTH_SCORE: u8 = 70;
/// 300 bps matches the strategy entry-impact cap of 3%. A wider cap is refused.
pub const MAX_SLIPPAGE_BPS: u32 = 300;
/// Same streak that `edge_optimizer` blocks on (`MAX_CONSECUTIVE_LOSSES`).
pub const MAX_CONSECUTIVE_LOSSES: usize = 5;
/// LIVE starts with a bounded 30-minute observation-only learning window.
pub const LIVE_LEARNING_PERIOD_MS: u64 = 30 * 60 * 1_000;
const MIN_CONFIRMATION_TOKEN_LEN: usize = 16;
const MAX_SIGNER_SECRET_LEN: usize = 4096;

pub fn repository_has_passing_oos_strategy() -> bool {
    REPOSITORY_HAS_PASSING_OOS_STRATEGY
}

pub fn network_broadcast_reachable() -> bool {
    NETWORK_BROADCAST_IMPLEMENTED
}

#[derive(Clone)]
pub struct SecretBytes {
    bytes: Vec<u8>,
}

impl SecretBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }

    fn len(&self) -> usize {
        self.bytes.len()
    }

    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn expose(&self) -> &[u8] {
        &self.bytes
    }

    fn constant_time_eq(&self, other: &[u8]) -> bool {
        if self.bytes.len() != other.len() || self.bytes.is_empty() {
            return false;
        }
        let mut diff = 0u8;
        for (left, right) in self.bytes.iter().zip(other.iter()) {
            diff |= left ^ right;
        }
        diff == 0
    }

    fn redact_from(&self, text: &str) -> String {
        let Ok(marker) = std::str::from_utf8(&self.bytes) else {
            return text.to_string();
        };
        if marker.len() < 8 {
            return text.to_string();
        }
        text.replace(marker, "[redacted]")
    }
}

impl Drop for SecretBytes {
    fn drop(&mut self) {
        for byte in &mut self.bytes {
            *byte = 0;
        }
    }
}

impl Debug for SecretBytes {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("SecretBytes([redacted])")
    }
}

#[derive(Clone)]
pub struct LiveConfig {
    config_mode: Option<String>,
    env_mode: Option<String>,
    expected_token: SecretBytes,
    confirmation_token: SecretBytes,
    signer_backend: Option<String>,
    signer_public_key: Option<String>,
    signer_secret_file_configured: bool,
    audit_path: Option<PathBuf>,
}

impl LiveConfig {
    /// Unknown, empty, and missing values stay paper. Only the exact string `live`
    /// on both the config flag and the env var is an opt-in, and opt-in alone does
    /// not arm.
    pub fn parse(pairs: &[(&str, &str)]) -> Self {
        let expected = secret_from_pair(pairs, "PUMPPILOT_LIVE_ARM_TOKEN");
        let confirmation = secret_from_pair(pairs, "PUMPPILOT_LIVE_ARM_CONFIRMATION");
        Self {
            config_mode: owned_pair(pairs, "PUMPPILOT_CONFIG_TRADING_MODE"),
            env_mode: owned_pair(pairs, "PUMPPILOT_TRADING_MODE"),
            signer_public_key: owned_pair(pairs, "PUMPPILOT_SIGNER_PUBLIC_KEY").filter(|key| {
                key.as_bytes() != expected.expose() && key.as_bytes() != confirmation.expose()
            }),
            signer_backend: owned_pair(pairs, "PUMPPILOT_SIGNER_BACKEND"),
            signer_secret_file_configured: owned_pair(pairs, "PUMPPILOT_SIGNER_SECRET_FILE")
                .is_some(),
            audit_path: owned_pair(pairs, "PUMPPILOT_LIVE_AUDIT_LOG").map(PathBuf::from),
            expected_token: expected,
            confirmation_token: confirmation,
        }
    }

    pub fn requests_live(&self) -> bool {
        self.config_mode.as_deref() == Some("live") && self.env_mode.as_deref() == Some("live")
    }
}

impl Debug for LiveConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveConfig")
            .field("config_mode", &self.config_mode)
            .field("env_mode", &self.env_mode)
            .field("expected_token", &self.expected_token)
            .field("confirmation_token", &self.confirmation_token)
            .field("signer_backend", &self.signer_backend)
            .field("signer_public_key", &self.signer_public_key)
            .field(
                "signer_secret_file_configured",
                &self.signer_secret_file_configured,
            )
            .field("audit_path_configured", &self.audit_path.is_some())
            .finish()
    }
}

fn owned_pair(pairs: &[(&str, &str)], key: &str) -> Option<String> {
    pairs
        .iter()
        .rev()
        .find(|(name, _)| *name == key)
        .map(|(_, value)| *value)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn secret_from_pair(pairs: &[(&str, &str)], key: &str) -> SecretBytes {
    SecretBytes::new(owned_pair(pairs, key).unwrap_or_default().into_bytes())
}

#[derive(Clone, Debug)]
pub enum SignerKind {
    Unavailable,
    External {
        backend: String,
        public_key: String,
    },
    SecretFile {
        public_key: String,
        secret: SecretBytes,
    },
}

impl SignerKind {
    pub fn available(&self) -> bool {
        match self {
            Self::Unavailable => false,
            Self::External {
                backend,
                public_key,
            } => !backend.is_empty() && !public_key.is_empty(),
            Self::SecretFile { public_key, secret } => !public_key.is_empty() && !secret.is_empty(),
        }
    }

    fn redact_from(&self, text: &str) -> String {
        match self {
            Self::SecretFile { secret, .. } => secret.redact_from(text),
            _ => text.to_string(),
        }
    }

    fn sign_dry_run(
        &self,
        message: &[u8],
        permit: &SignPermit,
    ) -> Result<DryRunSignature, &'static str> {
        if !permit.armed {
            return Err("signing_unreachable_while_disabled");
        }
        if message.is_empty() || !self.available() {
            return Err("signer_unavailable");
        }
        let (backend, public_key) = match self {
            Self::External {
                backend,
                public_key,
            } => (backend.clone(), public_key.clone()),
            Self::SecretFile { public_key, .. } => ("secret_file".to_string(), public_key.clone()),
            Self::Unavailable => return Err("signer_unavailable"),
        };
        Ok(DryRunSignature {
            backend,
            public_key,
            payload_len: message.len(),
            chain_signature: CHAIN_SIGNATURE_IMPLEMENTED,
        })
    }
}

/// Load key material from a file outside the repository. The path is not stored
/// in config, and the bytes are never written to a status or audit line.
pub fn load_signer_secret(path: &Path, public_key: &str) -> Result<SignerKind, &'static str> {
    if public_key.is_empty() {
        return Err("signer_public_key_missing");
    }
    let target = path
        .canonicalize()
        .map_err(|_| "signer_secret_unavailable")?;
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..");
    let repo = repo
        .canonicalize()
        .map_err(|_| "signer_secret_unavailable")?;
    if target.starts_with(&repo) {
        return Err("signer_secret_inside_repository");
    }
    let bytes = fs::read(&target).map_err(|_| "signer_secret_unavailable")?;
    if bytes.is_empty() || bytes.len() > MAX_SIGNER_SECRET_LEN || bytes == public_key.as_bytes() {
        return Err("signer_secret_unavailable");
    }
    Ok(SignerKind::SecretFile {
        public_key: public_key.to_string(),
        secret: SecretBytes::new(bytes),
    })
}

#[derive(Clone, Debug)]
pub struct OosEvidence {
    pub strategy_id: String,
    /// Chronological net returns after the observed round-trip cost, not pre-stressed.
    pub observed_net_returns: Vec<f64>,
    /// Observed all-in cost fraction of each trade. Must be strictly positive.
    pub observed_cost_fractions: Vec<f64>,
    /// Required to be at least 1.5. Stressed return = net - cost * (multiplier - 1).
    pub cost_stress_multiplier: f64,
    /// When the persisted research record carries a family floor above 1.35, that
    /// floor is enforced. A floor below 1.35 is a refusal, not a softer gate.
    /// A known family in `portfolio_allocator::strategy_policy` raises the floor
    /// further (1.40 for launch and wallet alpha). The research walk-forward's
    /// 1.2 is not consulted.
    pub family_profit_factor_floor: Option<f64>,
    pub regime_labels: Vec<MarketRegime>,
}

#[derive(Clone, Debug)]
pub struct OosGateReport {
    pub closed_trades: usize,
    pub stressed_lcb_95: Option<f64>,
    pub profit_factor: Option<f64>,
    pub profit_factor_floor: f64,
    pub max_drawdown_fraction: Option<f64>,
    pub fee_drag_fraction: Option<f64>,
    pub positive_lcb_regimes: usize,
    pub reasons: Vec<&'static str>,
}

impl OosGateReport {
    pub fn passed(&self) -> bool {
        self.reasons.is_empty()
    }
}

pub fn evaluate_oos_gates(evidence: &OosEvidence) -> OosGateReport {
    let mut reasons = Vec::new();
    let floor = profit_factor_floor(evidence, &mut reasons);
    if !valid_id(&evidence.strategy_id, 64) {
        reasons.push("oos_strategy_id_invalid");
    }
    let closed_trades = evidence.observed_net_returns.len();
    let aligned = closed_trades > 0
        && evidence.observed_cost_fractions.len() == closed_trades
        && evidence.regime_labels.len() == closed_trades;
    if !aligned {
        reasons.push("oos_series_misaligned");
        return empty_oos(closed_trades, floor, reasons);
    }
    if closed_trades < MIN_OOS_TRADES {
        reasons.push("oos_closed_trades_below_300");
    }
    if !evidence.cost_stress_multiplier.is_finite()
        || evidence.cost_stress_multiplier < MIN_COST_STRESS
    {
        reasons.push("oos_cost_stress_invalid");
        return empty_oos(closed_trades, floor, reasons);
    }
    let stressed = match stress_returns(
        &evidence.observed_net_returns,
        &evidence.observed_cost_fractions,
        evidence.cost_stress_multiplier,
    ) {
        Ok(values) => values,
        Err(reason) => {
            reasons.push(reason);
            return empty_oos(closed_trades, floor, reasons);
        }
    };
    let stressed_lcb_95 =
        mean_hac_lower_bound_95(&stressed).map(|estimate| estimate.lower_bound_95);
    match stressed_lcb_95 {
        Some(bound) if lcb_clears(bound) => {}
        Some(_) => reasons.push("oos_lcb95_not_positive"),
        None => reasons.push("oos_lcb95_unavailable"),
    }
    let profit_factor = profit_factor(&stressed);
    match profit_factor {
        Some(value) if profit_factor_meets(value, floor) => {}
        Some(_) => reasons.push("oos_profit_factor_below_floor"),
        None => reasons.push("oos_profit_factor_unavailable"),
    }
    let max_drawdown_fraction = max_drawdown_fraction(&stressed);
    match max_drawdown_fraction {
        Some(value) if drawdown_within_limit(value) => {}
        Some(_) => reasons.push("oos_drawdown_above_15pct"),
        None => reasons.push("oos_drawdown_unavailable"),
    }
    let fee_drag_fraction = fee_drag(
        &evidence.observed_cost_fractions,
        evidence.cost_stress_multiplier,
        &stressed,
    );
    match fee_drag_fraction {
        Some(value) if fee_drag_within_limit(value) => {}
        Some(_) => reasons.push("oos_fee_drag_above_40pct"),
        None => reasons.push("oos_fee_drag_unavailable"),
    }
    let (positive_lcb_regimes, unknown_regime) =
        regime_coverage(&evidence.regime_labels, &stressed);
    if unknown_regime {
        reasons.push("oos_unknown_regime");
    }
    if positive_lcb_regimes < 2 {
        reasons.push("oos_regime_coverage_missing");
    }
    if trailing_losses(&stressed) >= MAX_CONSECUTIVE_LOSSES {
        reasons.push("oos_five_consecutive_losses");
    }
    OosGateReport {
        closed_trades,
        stressed_lcb_95,
        profit_factor,
        profit_factor_floor: floor,
        max_drawdown_fraction,
        fee_drag_fraction,
        positive_lcb_regimes,
        reasons,
    }
}

fn profit_factor_floor(evidence: &OosEvidence, reasons: &mut Vec<&'static str>) -> f64 {
    let mut floor = MIN_PROFIT_FACTOR;
    if let Some(value) = evidence.family_profit_factor_floor {
        if value.is_finite() && value >= MIN_PROFIT_FACTOR {
            floor = floor.max(value);
        } else {
            reasons.push("oos_family_floor_loosens_minimum");
        }
    }
    if let Some(policy) = strategy_policy(&evidence.strategy_id) {
        if policy.min_profit_factor.is_finite() && policy.min_profit_factor >= MIN_PROFIT_FACTOR {
            floor = floor.max(policy.min_profit_factor);
        }
    }
    floor
}

fn empty_oos(closed_trades: usize, floor: f64, reasons: Vec<&'static str>) -> OosGateReport {
    OosGateReport {
        closed_trades,
        stressed_lcb_95: None,
        profit_factor: None,
        profit_factor_floor: floor,
        max_drawdown_fraction: None,
        fee_drag_fraction: None,
        positive_lcb_regimes: 0,
        reasons,
    }
}

fn stress_returns(net: &[f64], cost: &[f64], multiplier: f64) -> Result<Vec<f64>, &'static str> {
    let extra = multiplier - 1.0;
    let mut out = Vec::with_capacity(net.len());
    for (net_return, cost_fraction) in net.iter().zip(cost.iter()) {
        if !net_return.is_finite()
            || !cost_fraction.is_finite()
            || *cost_fraction <= 0.0
            || *cost_fraction >= 1.0
            || *net_return <= -1.0
        {
            return Err("oos_cost_invalid");
        }
        let stressed = net_return - cost_fraction * extra;
        if !stressed.is_finite() || stressed <= -1.0 {
            return Err("oos_stressed_return_invalid");
        }
        out.push(stressed);
    }
    Ok(out)
}

fn profit_factor(returns: &[f64]) -> Option<f64> {
    let mut gross_profit = 0.0;
    let mut gross_loss = 0.0;
    for value in returns {
        if !value.is_finite() {
            return None;
        }
        if *value > 0.0 {
            gross_profit += value;
        } else if *value < 0.0 {
            gross_loss -= value;
        }
    }
    if gross_loss <= 0.0 || gross_profit <= 0.0 {
        return None;
    }
    let factor = gross_profit / gross_loss;
    factor.is_finite().then_some(factor)
}

fn max_drawdown_fraction(returns: &[f64]) -> Option<f64> {
    let mut equity: f64 = 1.0;
    let mut peak: f64 = 1.0;
    let mut worst: f64 = 0.0;
    for value in returns {
        if !value.is_finite() || *value <= -1.0 {
            return None;
        }
        equity *= 1.0 + value;
        if !equity.is_finite() || equity <= 0.0 {
            return None;
        }
        peak = peak.max(equity);
        worst = worst.max((peak - equity) / peak);
    }
    worst.is_finite().then_some(worst)
}

fn drawdown_within_limit(value: f64) -> bool {
    value.is_finite() && (0.0..=MAX_DRAWDOWN_FRACTION).contains(&value)
}

fn fee_drag(costs: &[f64], multiplier: f64, stressed: &[f64]) -> Option<f64> {
    let gross_profit: f64 = stressed.iter().copied().filter(|value| *value > 0.0).sum();
    let total_cost: f64 = costs.iter().sum::<f64>() * multiplier;
    if gross_profit <= 0.0 || !total_cost.is_finite() || !gross_profit.is_finite() {
        return None;
    }
    let drag = total_cost / gross_profit;
    drag.is_finite().then_some(drag)
}

fn regime_index(regime: MarketRegime) -> Option<usize> {
    Some(match regime {
        MarketRegime::Expansion => 0,
        MarketRegime::Range => 1,
        MarketRegime::Distribution => 2,
        MarketRegime::Capitulation => 3,
        MarketRegime::HighVolatility => 4,
        MarketRegime::Unknown => return None,
    })
}

fn regime_coverage(labels: &[MarketRegime], stressed: &[f64]) -> (usize, bool) {
    let mut buckets: [Vec<f64>; 5] = Default::default();
    let mut unknown = false;
    for (label, value) in labels.iter().zip(stressed.iter()) {
        match regime_index(*label) {
            None => unknown = true,
            Some(index) => buckets[index].push(*value),
        }
    }
    let positive = buckets
        .iter()
        .filter(|bucket| {
            mean_hac_lower_bound_95(bucket)
                .map(|estimate| estimate.lower_bound_95 > 0.0)
                .unwrap_or(false)
        })
        .count();
    (positive, unknown)
}

fn trailing_losses(returns: &[f64]) -> usize {
    let mut count = 0usize;
    for value in returns.iter().rev() {
        if *value < 0.0 {
            count += 1;
        } else {
            break;
        }
    }
    count
}

fn lcb_clears(bound: f64) -> bool {
    bound.is_finite() && bound > 0.0
}

fn profit_factor_meets(value: f64, floor: f64) -> bool {
    value.is_finite() && floor.is_finite() && value >= floor
}

fn fee_drag_within_limit(value: f64) -> bool {
    value.is_finite() && (0.0..=MAX_FEE_DRAG).contains(&value)
}

fn daily_loss_blocks(value: Option<f64>) -> bool {
    !matches!(value, Some(loss) if loss.is_finite() && (0.0..DAILY_LOSS_FREEZE).contains(&loss))
}

fn per_trade_risk_blocks(value: Option<f64>) -> bool {
    !matches!(value, Some(risk) if risk.is_finite() && risk > 0.0 && risk <= MAX_PER_TRADE_RISK)
}

fn health_score_blocks(value: Option<u8>) -> bool {
    !matches!(value, Some(score) if (MIN_HEALTH_SCORE..=100).contains(&score))
}

#[derive(Clone)]
pub struct RuntimeSnapshot {
    pub now_ms: u64,
    pub feeds: Option<Vec<FeedHeartbeat>>,
    pub provider_agreement_pct: Option<f64>,
    pub provider_count: u8,
    pub matching_provider_count: u8,
    pub mismatched_provider_count: u8,
    pub slot_gap_detected: bool,
    pub source_lag_ms: u64,
    pub daily_loss_fraction: Option<f64>,
    pub per_trade_risk_fraction: Option<f64>,
    pub health_score: Option<u8>,
    pub strategy_health_status: Option<String>,
    pub regime: Option<RegimeObservation>,
    pub learner: Option<NetEdgeLearner>,
    pub setup_key: SetupKey,
}

fn runtime_reasons(snapshot: &RuntimeSnapshot) -> Vec<&'static str> {
    let mut reasons = Vec::new();
    let feed_config = CollectorConfig::default();
    match &snapshot.feeds {
        None => reasons.push("feeds_missing"),
        Some(feeds) => {
            let health = evaluate_feed_health(
                snapshot.now_ms,
                feeds,
                feed_config.min_healthy_feeds,
                feed_config.max_heartbeat_age_ms,
                feed_config.max_slot_skew,
            );
            if !health.healthy {
                reasons.push("feeds_unhealthy");
            }
        }
    }
    if snapshot.slot_gap_detected || snapshot.source_lag_ms > feed_config.max_heartbeat_age_ms {
        reasons.push("data_gap");
    }
    let agreement = snapshot.provider_count >= 2
        && snapshot.matching_provider_count >= 2
        && snapshot.mismatched_provider_count == 0
        && snapshot.provider_agreement_pct == Some(100.0);
    if !agreement {
        reasons.push("provider_agreement_not_100");
    }
    if daily_loss_blocks(snapshot.daily_loss_fraction) {
        reasons.push("daily_loss_missing_or_freezes");
    }
    if per_trade_risk_blocks(snapshot.per_trade_risk_fraction) {
        reasons.push("per_trade_risk_missing_or_above_1pct");
    }
    if health_score_blocks(snapshot.health_score) {
        reasons.push("health_score_missing_or_below_70");
    }
    if snapshot.strategy_health_status.as_deref() != Some("healthy") {
        reasons.push("strategy_health_not_healthy");
    }
    match &snapshot.regime {
        None => reasons.push("adaptive_regime_missing"),
        Some(observation) if adaptive_blocks(observation) => {
            reasons.push("adaptive_freeze_or_pause")
        }
        Some(_) => {}
    }
    match &snapshot.learner {
        Some(learner)
            if learner.assess(snapshot.setup_key).action == EdgeAction::AllowValidated => {}
        _ => reasons.push("edge_optimizer_not_allow_validated"),
    }
    reasons
}

fn adaptive_blocks(observation: &RegimeObservation) -> bool {
    let decision = AdaptiveController::default().evaluate(observation);
    decision.regime == MarketRegime::Unknown
        || decision.actions.iter().any(|action| {
            matches!(
                action,
                PositionAction::FreezeNewEntries | PositionAction::PauseStrategy
            )
        })
}

#[derive(Clone)]
pub struct ArmingRequest {
    pub supplied_token: SecretBytes,
    pub evidence: Option<OosEvidence>,
    pub signer: SignerKind,
    pub snapshot: RuntimeSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArmingRefusal {
    pub reasons: Vec<&'static str>,
}

impl ArmingRefusal {
    pub fn contains(&self, reason: &str) -> bool {
        self.reasons.iter().any(|item| *item == reason)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Clone, Debug)]
pub struct OrderIntent {
    pub client_order_id: String,
    pub mint: String,
    pub side: OrderSide,
    pub equity_sol: f64,
    pub risk_fraction: f64,
    pub entry_price: f64,
    pub stop_price: f64,
    pub round_trip_cost_fraction: f64,
    pub max_position_sol: f64,
    pub current_exposure_sol: f64,
    pub max_exposure_sol: f64,
    pub daily_loss_fraction: f64,
    /// Family key understood by `portfolio_allocator`. Unknown keys size to zero.
    pub strategy_key: String,
    pub allocation_inputs: Option<Vec<StrategyInput>>,
    pub allocation_context: Option<AllocationContext>,
    pub quoted_slippage_bps: Option<u32>,
    pub max_slippage_bps: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderState {
    DryRunAccepted,
    CancelRequested,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderRecord {
    pub client_order_id: String,
    pub mint: String,
    pub size_sol: f64,
    pub quoted_slippage_bps: u32,
    pub max_slippage_bps: u32,
    pub state: OrderState,
    pub network_sent: bool,
    pub transaction_built: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRefusal {
    pub reasons: Vec<&'static str>,
}

impl OrderRefusal {
    fn one(reason: &'static str) -> Self {
        Self {
            reasons: vec![reason],
        }
    }

    pub fn contains(&self, reason: &str) -> bool {
        self.reasons.iter().any(|item| *item == reason)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChainFill {
    pub client_order_id: String,
    pub mint: String,
    pub size_sol: f64,
    pub slippage_bps: u32,
}

struct SignPermit {
    armed: bool,
}

impl SignPermit {
    fn issue(runtime: &LiveRuntime) -> Result<Self, &'static str> {
        if runtime.is_armed() && !runtime.kill_latched {
            Ok(Self { armed: true })
        } else {
            Err("signing_unreachable_while_disabled")
        }
    }
}

struct BroadcastPermit {
    armed: bool,
}

impl BroadcastPermit {
    fn issue(runtime: &LiveRuntime) -> Result<Self, &'static str> {
        if runtime.is_armed() && !runtime.kill_latched {
            Ok(Self { armed: true })
        } else {
            Err("broadcast_unreachable_while_disabled")
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct DryRunSignature {
    pub backend: String,
    pub public_key: String,
    pub payload_len: usize,
    pub chain_signature: bool,
}

#[derive(Clone, Debug, PartialEq)]
struct VenueQuote {
    mint: String,
    size_sol: f64,
    slippage_bps: u32,
    max_slippage_bps: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DryRunReceipt {
    pub venue: &'static str,
    pub network_sent: bool,
    pub transaction_built: bool,
    pub size_sol: f64,
}

pub struct JupiterDryRunRouter;

impl JupiterDryRunRouter {
    fn simulate(quote: &VenueQuote) -> Result<(), &'static str> {
        if quote.mint.is_empty() || !quote.size_sol.is_finite() || quote.size_sol <= 0.0 {
            return Err("simulation_failed");
        }
        if quote.max_slippage_bps > MAX_SLIPPAGE_BPS || quote.slippage_bps > quote.max_slippage_bps
        {
            return Err("simulation_failed");
        }
        Ok(())
    }

    fn broadcast(
        quote: &VenueQuote,
        permit: &BroadcastPermit,
    ) -> Result<DryRunReceipt, &'static str> {
        if !permit.armed {
            return Err("broadcast_unreachable_while_disabled");
        }
        Ok(DryRunReceipt {
            venue: "jupiter",
            network_sent: NETWORK_BROADCAST_IMPLEMENTED,
            transaction_built: false,
            size_sol: quote.size_sol,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TradingMode {
    Paper,
    Live,
}

struct StoredOrder {
    intent: OrderIntent,
    fraction: f64,
    record: OrderRecord,
}

pub struct LiveRuntime {
    mode: TradingMode,
    kill_latched: bool,
    config: LiveConfig,
    signer: SignerKind,
    armed_learner: Option<NetEdgeLearner>,
    armed_setup: SetupKey,
    last_good_ms: Option<u64>,
    learning_until_ms: Option<u64>,
    orders: HashMap<String, StoredOrder>,
    audit: Vec<String>,
    audit_path: Option<PathBuf>,
    dry_run_submissions: u64,
    network_sends: u64,
    sign_attempts: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveStatus {
    pub trading_mode: &'static str,
    pub live_armed: bool,
    pub kill_switch: bool,
    pub network_broadcast_reachable: bool,
    pub dry_run_submission_permitted: bool,
    pub signer: &'static str,
    pub venue: &'static str,
    pub repository_has_passing_oos_strategy: bool,
    pub shipped_disabled: bool,
}

impl LiveRuntime {
    pub fn boot(config: LiveConfig) -> Self {
        let audit_path = config.audit_path.clone();
        Self {
            mode: TradingMode::Paper,
            kill_latched: false,
            config,
            signer: SignerKind::Unavailable,
            armed_learner: None,
            armed_setup: SetupKey {
                regime: 0,
                setup: 0,
            },
            last_good_ms: None,
            learning_until_ms: None,
            orders: HashMap::new(),
            audit: Vec::new(),
            audit_path,
            dry_run_submissions: 0,
            network_sends: 0,
            sign_attempts: 0,
        }
    }

    pub fn is_armed(&self) -> bool {
        self.mode == TradingMode::Live && !self.kill_latched
    }

    pub fn network_broadcast_reachable(&self) -> bool {
        network_broadcast_reachable()
    }

    pub fn dry_run_submissions(&self) -> u64 {
        self.dry_run_submissions
    }

    pub fn network_sends(&self) -> u64 {
        self.network_sends
    }

    pub fn sign_attempts(&self) -> u64 {
        self.sign_attempts
    }

    pub fn status(&self) -> LiveStatus {
        LiveStatus {
            trading_mode: if self.is_armed() { "live" } else { "paper" },
            live_armed: self.is_armed(),
            kill_switch: self.kill_latched,
            network_broadcast_reachable: false,
            dry_run_submission_permitted: self.is_armed(),
            signer: self.signer_label(),
            venue: "jupiter_dry_run",
            repository_has_passing_oos_strategy: repository_has_passing_oos_strategy(),
            shipped_disabled: true,
        }
    }

    pub fn status_json(&self) -> String {
        let status = self.status();
        self.redact(&format!(
            "{{\"service\":\"pumppilot-live-runtime\",\"trading_mode\":\"{}\",\"live_armed\":{},\"kill_switch\":{},\"network_broadcast_reachable\":{},\"dry_run_submission_permitted\":{},\"signer\":\"{}\",\"venue\":\"{}\",\"repository_has_passing_oos_strategy\":{},\"shipped_disabled\":{}}}",
            status.trading_mode,
            status.live_armed,
            status.kill_switch,
            status.network_broadcast_reachable,
            status.dry_run_submission_permitted,
            status.signer,
            status.venue,
            status.repository_has_passing_oos_strategy,
            status.shipped_disabled,
        ))
    }

    pub fn audit_jsonl(&self) -> String {
        self.audit.join("\n")
    }

    pub fn try_arm(&mut self, request: ArmingRequest) -> Result<(), ArmingRefusal> {
        if self.kill_latched {
            let reasons = vec!["kill_switch_latched"];
            let _ = self.record("arm_refused", &reasons);
            return Err(ArmingRefusal { reasons });
        }
        let mut reasons = self.opt_in_reasons();
        reasons.extend(self.token_reasons(&request.supplied_token));
        match &request.evidence {
            None => reasons.push("oos_evidence_missing"),
            Some(evidence) => reasons.extend(evaluate_oos_gates(evidence).reasons),
        }
        reasons.extend(runtime_reasons(&request.snapshot));
        if !request.signer.available() {
            reasons.push("signer_unavailable");
        }
        if !reasons.is_empty() {
            self.mode = TradingMode::Paper;
            self.signer = SignerKind::Unavailable;
            self.armed_learner = None;
            self.last_good_ms = None;
            self.learning_until_ms = None;
            let _ = self.record("arm_refused", &reasons);
            return Err(ArmingRefusal { reasons });
        }
        self.mode = TradingMode::Live;
        self.signer = request.signer;
        self.armed_learner = request.snapshot.learner.clone();
        self.armed_setup = request.snapshot.setup_key;
        self.last_good_ms = Some(request.snapshot.now_ms);
        self.learning_until_ms = Some(request.snapshot.now_ms.saturating_add(LIVE_LEARNING_PERIOD_MS));
        if self.record("learning_period_started", &[]).is_err() || self.record("armed", &[]).is_err() {
            self.mode = TradingMode::Paper;
            self.signer = SignerKind::Unavailable;
            self.armed_learner = None;
            self.last_good_ms = None;
            self.learning_until_ms = None;
            return Err(ArmingRefusal {
                reasons: vec!["audit_log_unavailable"],
            });
        }
        Ok(())
    }

    pub fn trip_kill_switch(&mut self, reason: &'static str) {
        self.kill_latched = true;
        self.mode = TradingMode::Paper;
        self.last_good_ms = None;
        self.learning_until_ms = None;
        self.cancel_open_orders();
        let _ = self.record("kill_switch", &[reason]);
    }

    pub fn observe(&mut self, snapshot: RuntimeSnapshot) -> Result<(), ArmingRefusal> {
        let reasons = runtime_reasons(&snapshot);
        if !self.is_armed() {
            let _ = self.record("observe_while_paper", &reasons);
            return if reasons.is_empty() {
                Ok(())
            } else {
                Err(ArmingRefusal { reasons })
            };
        }
        if reasons.is_empty() {
            self.last_good_ms = Some(snapshot.now_ms);
            // Keep the adaptive learner and setup context fresh even while entries
            // are blocked by the initial learning window.
            self.armed_learner = snapshot.learner.clone();
            self.armed_setup = snapshot.setup_key;
            let _ = self.record("observe_ok", &[]);
            Ok(())
        } else {
            self.disarm("gate_breach_or_data_gap");
            let _ = self.record("disarmed", &reasons);
            Err(ArmingRefusal { reasons })
        }
    }

    pub fn submit_order(
        &mut self,
        order: OrderIntent,
        now_ms: u64,
    ) -> Result<OrderRecord, OrderRefusal> {
        if self.kill_latched {
            return Err(OrderRefusal::one("kill_switch_latched"));
        }
        if !self.is_armed() {
            return Err(OrderRefusal::one("live_not_armed"));
        }
        if self.learning_until_ms.is_some_and(|until| now_ms < until) {
            return Err(OrderRefusal::one("learning_period_active"));
        }
        if !valid_order_id(&order.client_order_id) {
            return Err(OrderRefusal::one("invalid_client_order_id"));
        }
        let fraction = match live_allocation_fraction(self, &order) {
            Ok(fraction) => fraction,
            Err(reason) => {
                if self.orders.contains_key(&order.client_order_id) {
                    return Err(OrderRefusal::one("idempotency_key_conflict"));
                }
                return Err(OrderRefusal::one(reason));
            }
        };
        if let Some(existing) = self.orders.get(&order.client_order_id) {
            return if same_ticket(&existing.intent, &order)
                && existing.fraction.to_bits() == fraction.to_bits()
            {
                Ok(existing.record.clone())
            } else {
                Err(OrderRefusal::one("idempotency_key_conflict"))
            };
        }
        let max_age = CollectorConfig::default().max_heartbeat_age_ms;
        match self.last_good_ms {
            Some(seen) if now_ms >= seen && now_ms.saturating_sub(seen) <= max_age => {}
            _ => {
                self.disarm("data_gap");
                return Err(OrderRefusal::one("data_gap"));
            }
        }
        let (size, quoted, max_slippage, reasons) = order_plan(&order, fraction);
        if !reasons.is_empty() {
            return Err(OrderRefusal { reasons });
        }
        let quote = VenueQuote {
            mint: order.mint.clone(),
            size_sol: size,
            slippage_bps: quoted,
            max_slippage_bps: max_slippage,
        };
        if let Err(reason) = JupiterDryRunRouter::simulate(&quote) {
            return Err(OrderRefusal::one(reason));
        }
        if let Err(reason) = self.record("order_checked", &[]) {
            return Err(OrderRefusal::one(reason));
        }
        let signature = match SignPermit::issue(self).and_then(|permit| {
            self.signer
                .sign_dry_run(order.client_order_id.as_bytes(), &permit)
        }) {
            Ok(signature) => signature,
            Err(reason) => return Err(OrderRefusal::one(reason)),
        };
        if signature.chain_signature || signature.payload_len == 0 {
            return Err(OrderRefusal::one("signer_unavailable"));
        }
        self.sign_attempts = self.sign_attempts.saturating_add(1);
        let permit = match BroadcastPermit::issue(self) {
            Ok(permit) => permit,
            Err(reason) => return Err(OrderRefusal::one(reason)),
        };
        let receipt = match JupiterDryRunRouter::broadcast(&quote, &permit) {
            Ok(receipt) => receipt,
            Err(reason) => return Err(OrderRefusal::one(reason)),
        };
        self.dry_run_submissions = self.dry_run_submissions.saturating_add(1);
        if receipt.network_sent {
            self.network_sends = self.network_sends.saturating_add(1);
        }
        let record = OrderRecord {
            client_order_id: order.client_order_id.clone(),
            mint: order.mint.clone(),
            size_sol: receipt.size_sol,
            quoted_slippage_bps: quoted,
            max_slippage_bps: max_slippage,
            state: OrderState::DryRunAccepted,
            network_sent: receipt.network_sent,
            transaction_built: receipt.transaction_built,
        };
        let order_id = order.client_order_id.clone();
        self.orders.insert(
            order_id.clone(),
            StoredOrder {
                intent: order,
                fraction,
                record: record.clone(),
            },
        );
        let _ = self.record_detail("order_dry_run", &[], &order_id);
        Ok(record)
    }

    pub fn observe_chain_fill(&mut self, fill: ChainFill) -> Result<(), OrderRefusal> {
        let matched = self.orders.get(&fill.client_order_id).is_some_and(|order| {
            order.record.state == OrderState::DryRunAccepted
                && order.record.mint == fill.mint
                && (order.record.size_sol - fill.size_sol).abs() <= 1e-9
                && fill.slippage_bps == order.record.quoted_slippage_bps
                && fill.slippage_bps <= order.record.max_slippage_bps
                && !order.record.network_sent
        });
        if matched {
            let _ = self.record("reconciled", &[]);
            Ok(())
        } else {
            self.trip_kill_switch("reconciliation_mismatch");
            Err(OrderRefusal::one("reconciliation_mismatch"))
        }
    }

    fn disarm(&mut self, _reason: &'static str) {
        self.mode = TradingMode::Paper;
        self.last_good_ms = None;
        self.cancel_open_orders();
    }

    fn cancel_open_orders(&mut self) {
        for order in self.orders.values_mut() {
            if order.record.state == OrderState::DryRunAccepted {
                order.record.state = OrderState::CancelRequested;
            }
        }
    }

    fn opt_in_reasons(&self) -> Vec<&'static str> {
        let mut reasons = Vec::new();
        if self.config.config_mode.as_deref() != Some("live") {
            reasons.push("config_opt_in_missing");
        }
        if self.config.env_mode.as_deref() != Some("live") {
            reasons.push("env_opt_in_missing");
        }
        reasons
    }

    fn token_reasons(&self, supplied: &SecretBytes) -> Vec<&'static str> {
        let mut reasons = Vec::new();
        if self.config.expected_token.is_empty() {
            reasons.push("confirmation_token_not_configured");
        } else if self.config.expected_token.len() < MIN_CONFIRMATION_TOKEN_LEN {
            reasons.push("confirmation_token_too_short");
        } else if !self
            .config
            .expected_token
            .constant_time_eq(supplied.expose())
        {
            reasons.push("confirmation_token_rejected");
        }
        reasons
    }

    fn signer_label(&self) -> &'static str {
        if self.signer.available() {
            return match &self.signer {
                SignerKind::External { .. } => "external",
                SignerKind::SecretFile { .. } => "secret_file",
                SignerKind::Unavailable => "unavailable",
            };
        }
        if self.config.signer_secret_file_configured && self.config.signer_backend.is_some() {
            "ambiguous"
        } else if self.config.signer_secret_file_configured {
            "secret_file_not_loaded"
        } else if self.config.signer_backend.is_some() && self.config.signer_public_key.is_some() {
            "external_not_loaded"
        } else {
            "unavailable"
        }
    }

    fn redact(&self, text: &str) -> String {
        let text = self.config.expected_token.redact_from(text);
        let text = self.config.confirmation_token.redact_from(&text);
        self.signer.redact_from(&text)
    }

    fn record(
        &mut self,
        event: &'static str,
        reasons: &[&'static str],
    ) -> Result<(), &'static str> {
        self.record_detail(event, reasons, "")
    }

    fn record_detail(
        &mut self,
        event: &'static str,
        reasons: &[&'static str],
        detail: &str,
    ) -> Result<(), &'static str> {
        let line = self.redact(&format!(
            "{{\"event\":\"{event}\",\"detail\":\"{}\",\"trading_mode\":\"{}\",\"live_armed\":{},\"kill_switch\":{},\"network_broadcast_reachable\":false,\"reasons\":{}}}",
            json_escape(detail),
            if self.is_armed() { "live" } else { "paper" },
            self.is_armed(),
            self.kill_latched,
            reasons_json(reasons),
        ));
        self.audit.push(line.clone());
        if let Some(path) = &self.audit_path {
            append_line(path, &line)?;
        }
        Ok(())
    }

    fn daemon_arm_request(&self) -> ArmingRequest {
        ArmingRequest {
            supplied_token: self.config.confirmation_token.clone(),
            evidence: None,
            signer: SignerKind::Unavailable,
            snapshot: RuntimeSnapshot {
                now_ms: 0,
                feeds: None,
                provider_agreement_pct: None,
                provider_count: 0,
                matching_provider_count: 0,
                mismatched_provider_count: 0,
                slot_gap_detected: false,
                source_lag_ms: 0,
                daily_loss_fraction: None,
                per_trade_risk_fraction: None,
                health_score: None,
                strategy_health_status: None,
                regime: None,
                learner: None,
                setup_key: SetupKey {
                    regime: 0,
                    setup: 0,
                },
            },
        }
    }
}

impl Debug for LiveRuntime {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveRuntime")
            .field("trading_mode", &self.status().trading_mode)
            .field("live_armed", &self.is_armed())
            .field("kill_switch", &self.kill_latched)
            .field("network_broadcast_reachable", &false)
            .field("signer", &self.signer)
            .field("dry_run_submissions", &self.dry_run_submissions)
            .field("network_sends", &self.network_sends)
            .finish()
    }
}

fn live_allocation_fraction(
    runtime: &LiveRuntime,
    order: &OrderIntent,
) -> Result<f64, &'static str> {
    let mut inputs = order
        .allocation_inputs
        .clone()
        .ok_or("allocator_size_missing")?;
    let context = order
        .allocation_context
        .clone()
        .ok_or("allocator_size_missing")?;
    if order.strategy_key.is_empty() {
        return Err("allocator_size_missing");
    }
    let learner = runtime
        .armed_learner
        .as_ref()
        .ok_or("edge_optimizer_not_allow_validated")?;
    let assessment = learner.assess(runtime.armed_setup);
    if assessment.action != EdgeAction::AllowValidated {
        return Err("edge_optimizer_not_allow_validated");
    }
    let mut found = false;
    for input in &mut inputs {
        if input.key == order.strategy_key {
            input.edge = Some(assessment.clone());
            found = true;
        }
    }
    if !found {
        return Err("allocator_size_zero");
    }
    let state = allocate_portfolio(&inputs, &context);
    if state.frozen {
        return Err("allocator_book_frozen");
    }
    let fraction = paper_allocation_fraction(&state, &order.strategy_key);
    if !fraction.is_finite() || fraction <= 0.0 {
        return Err("allocator_size_zero");
    }
    Ok(fraction)
}

fn same_ticket(left: &OrderIntent, right: &OrderIntent) -> bool {
    left.client_order_id == right.client_order_id
        && left.mint == right.mint
        && left.side == right.side
        && left.strategy_key == right.strategy_key
        && left.equity_sol == right.equity_sol
        && left.risk_fraction == right.risk_fraction
        && left.entry_price == right.entry_price
        && left.stop_price == right.stop_price
        && left.round_trip_cost_fraction == right.round_trip_cost_fraction
        && left.max_position_sol == right.max_position_sol
        && left.current_exposure_sol == right.current_exposure_sol
        && left.max_exposure_sol == right.max_exposure_sol
        && left.daily_loss_fraction == right.daily_loss_fraction
        && left.quoted_slippage_bps == right.quoted_slippage_bps
        && left.max_slippage_bps == right.max_slippage_bps
}

fn order_plan(order: &OrderIntent, allocator_fraction: f64) -> (f64, u32, u32, Vec<&'static str>) {
    let mut reasons = Vec::new();
    if !valid_id(&order.mint, 64) {
        reasons.push("order_parameters_invalid");
    }
    if per_trade_risk_blocks(Some(order.risk_fraction)) {
        reasons.push("per_trade_risk_missing_or_above_1pct");
    }
    if daily_loss_blocks(Some(order.daily_loss_fraction)) {
        reasons.push("daily_loss_missing_or_freezes");
    }
    if !allocator_fraction.is_finite() || allocator_fraction <= 0.0 {
        reasons.push("allocator_size_zero");
    }
    let slippage = match (order.quoted_slippage_bps, order.max_slippage_bps) {
        (Some(_quoted), Some(max)) if max > MAX_SLIPPAGE_BPS => {
            reasons.push("slippage_cap_looser_than_entry_impact_limit");
            None
        }
        (Some(quoted), Some(max)) if quoted > max => {
            reasons.push("slippage_above_cap");
            None
        }
        (Some(quoted), Some(max)) => Some((quoted, max)),
        _ => {
            reasons.push("slippage_cap_missing");
            None
        }
    };
    if !reasons.is_empty() {
        return (0.0, 0, 0, reasons);
    }
    let (quoted, max_slippage) = slippage.unwrap_or((0, 0));
    let risk_size = position_size_with_costs(
        order.equity_sol,
        order.risk_fraction,
        order.entry_price,
        order.stop_price,
        order.round_trip_cost_fraction,
        order.max_position_sol,
        order.current_exposure_sol,
        order.max_exposure_sol,
        order.daily_loss_fraction,
    );
    let size = risk_size.min(order.equity_sol * allocator_fraction);
    if !size.is_finite() || size <= 0.0 {
        reasons.push("position_size_rejected_by_risk_engine");
        return (0.0, quoted, max_slippage, reasons);
    }
    (size, quoted, max_slippage, reasons)
}

fn valid_id(value: &str, max_len: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_len
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | ':' | '-'))
}

fn valid_order_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .chars()
            .all(|ch| ch.is_ascii_graphic() && ch != '"' && ch != '\\')
}

fn json_escape(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out
}

fn reasons_json(reasons: &[&str]) -> String {
    let mut out = String::from("[");
    for (index, reason) in reasons.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(reason);
        out.push('"');
    }
    out.push(']');
    out
}

fn append_line(path: &Path, line: &str) -> Result<(), &'static str> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|_| "audit_log_unavailable")?;
    writeln!(file, "{line}").map_err(|_| "audit_log_unavailable")?;
    file.flush().map_err(|_| "audit_log_unavailable")?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlCommand {
    Status,
    Arm,
    Disarm,
    Help,
}

pub fn parse_command(args: &[String]) -> Result<ControlCommand, &'static str> {
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(ControlCommand::Help);
    }
    const KNOWN: [&str; 3] = ["--status", "--disarm", "--arm"];
    if args.iter().any(|arg| !KNOWN.contains(&arg.as_str())) {
        return Err("unknown_argument");
    }
    if args.iter().any(|arg| arg == "--disarm") {
        return Ok(ControlCommand::Disarm);
    }
    if args.iter().any(|arg| arg == "--arm") {
        return Ok(ControlCommand::Arm);
    }
    Ok(ControlCommand::Status)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunReport {
    pub stdout: String,
    pub exit_code: u8,
}

pub fn run_control(config: LiveConfig, command: ControlCommand) -> RunReport {
    let mut runtime = LiveRuntime::boot(config);
    if let Err(reason) = runtime.record("boot", &[]) {
        return RunReport {
            stdout: format!("{{\"result\":\"audit_log_unavailable\",\"reason\":\"{reason}\",\"network_broadcast_reachable\":false}}"),
            exit_code: 1,
        };
    }
    match command {
        ControlCommand::Help => RunReport {
            stdout: "{\"result\":\"help\",\"trading_mode\":\"paper\",\"network_broadcast_reachable\":false,\"note\":\"no_strategy_has_passed_oos_gates_live_cannot_be_armed\"}".to_string(),
            exit_code: 0,
        },
        ControlCommand::Status => RunReport { stdout: runtime.status_json(), exit_code: 0 },
        ControlCommand::Disarm => {
            runtime.trip_kill_switch("operator_disarm");
            RunReport { stdout: runtime.status_json(), exit_code: 0 }
        }
        ControlCommand::Arm => {
            let request = runtime.daemon_arm_request();
            match runtime.try_arm(request) {
                Ok(()) => RunReport {
                    stdout: runtime.redact(&format!(
                        "{{\"result\":\"refused\",\"reason\":\"shipped_binary_has_no_evidence_loader\",\"status\":{}}}",
                        runtime.status_json()
                    )),
                    exit_code: 3,
                },
                Err(refusal) => {
                    let reasons = reasons_json(&refusal.reasons);
                    RunReport {
                        stdout: runtime.redact(&format!(
                            "{{\"result\":\"refused\",\"trading_mode\":\"paper\",\"network_broadcast_reachable\":false,\"reasons\":{reasons}}}"
                        )),
                        exit_code: 3,
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge_optimizer::ClosedTradeOutcome;
    use std::time::{SystemTime, UNIX_EPOCH};

    const TOKEN: &str = "test-only-not-a-key";
    const SECRET: &str = "test-signer-secret-value";

    fn token(value: &str) -> SecretBytes {
        SecretBytes::new(value.as_bytes().to_vec())
    }

    fn calm_regime() -> RegimeObservation {
        RegimeObservation {
            feed_healthy: true,
            sell_quote_fresh: true,
            liquidity_drop_pct: Some(2.0),
            drawdown_from_peak_pct: Some(3.0),
            price_change_pct: Some(4.0),
            organic_buyers_change_pct: Some(12.0),
            volatility_ratio: Some(1.1),
            indicator_data_fresh: true,
            indicator_alignment: Some(0),
            indicator_conflict_ratio: Some(0.05),
            indicator_trend_strength: Some(0.5),
            strategy_expectancy_bps: Some(8.0),
            strategy_closed_trade_count: 40,
            onchain_evidence_fresh: true,
            onchain_event_count_5m: 12,
            unique_buyers_30s: 8,
            unique_sellers_30s: 3,
            creator_sold_60s: Some(false),
            provider_agreement_coverage_pct: Some(100.0),
            net_quote_flow_ratio_pct: Some(20.0),
            top_wallet_flow_share_pct: Some(25.0),
        }
    }

    fn validated_learner() -> NetEdgeLearner {
        let key = SetupKey {
            regime: 2,
            setup: 17,
        };
        let mut learner = NetEdgeLearner::default();
        for index in 0..40 {
            learner
                .record_closed(ClosedTradeOutcome {
                    key,
                    position_id: format!("positive-{index}"),
                    net_return_fraction: if index % 2 == 0 { 0.019 } else { 0.021 },
                    closed_at_ms: index as u64 + 1,
                })
                .unwrap();
        }
        assert_eq!(learner.assess(key).action, EdgeAction::AllowValidated);
        learner
    }

    fn feed(id: &str, at: u64, slot: u64) -> FeedHeartbeat {
        FeedHeartbeat {
            provider_id: id.into(),
            received_at_ms: at,
            latest_slot: slot,
            connected: true,
        }
    }

    fn synthetic_evidence(trades: usize) -> OosEvidence {
        let mut observed_net_returns = Vec::with_capacity(trades);
        let mut observed_cost_fractions = Vec::with_capacity(trades);
        let mut regime_labels = Vec::with_capacity(trades);
        for index in 0..trades {
            let regime = if index < trades / 2 {
                MarketRegime::Expansion
            } else {
                MarketRegime::Range
            };
            let ret = if index % 10 == 9 {
                -0.004
            } else {
                0.009 + (index % 3) as f64 * 0.0004
            };
            observed_net_returns.push(ret);
            observed_cost_fractions.push(0.001);
            regime_labels.push(regime);
        }
        OosEvidence {
            strategy_id: "synthetic-not-a-market-result".into(),
            observed_net_returns,
            observed_cost_fractions,
            cost_stress_multiplier: 1.5,
            family_profit_factor_floor: None,
            regime_labels,
        }
    }

    fn ready_snapshot() -> RuntimeSnapshot {
        let now_ms = 10_000;
        RuntimeSnapshot {
            now_ms,
            feeds: Some(vec![
                feed("provider-a", now_ms - 100, 100),
                feed("provider-b", now_ms - 80, 101),
            ]),
            provider_agreement_pct: Some(100.0),
            provider_count: 2,
            matching_provider_count: 2,
            mismatched_provider_count: 0,
            slot_gap_detected: false,
            source_lag_ms: 100,
            daily_loss_fraction: Some(0.0),
            per_trade_risk_fraction: Some(0.01),
            health_score: Some(70),
            strategy_health_status: Some("healthy".into()),
            regime: Some(calm_regime()),
            learner: Some(validated_learner()),
            setup_key: SetupKey {
                regime: 2,
                setup: 17,
            },
        }
    }

    fn ready() -> (LiveConfig, ArmingRequest) {
        let config = LiveConfig::parse(&[
            ("PUMPPILOT_CONFIG_TRADING_MODE", "live"),
            ("PUMPPILOT_TRADING_MODE", "live"),
            ("PUMPPILOT_LIVE_ARM_TOKEN", TOKEN),
            ("PUMPPILOT_LIVE_ARM_CONFIRMATION", TOKEN),
        ]);
        let request = ArmingRequest {
            supplied_token: token(TOKEN),
            evidence: Some(synthetic_evidence(300)),
            signer: SignerKind::External {
                backend: "test-external".into(),
                public_key: "test-public-key".into(),
            },
            snapshot: ready_snapshot(),
        };
        (config, request)
    }

    fn refuse(config: LiveConfig, request: ArmingRequest, reason: &str) {
        let mut runtime = LiveRuntime::boot(config);
        let err = runtime.try_arm(request).expect_err(reason);
        assert!(
            err.contains(reason),
            "{reason} missing from {:?}",
            err.reasons
        );
        assert!(!runtime.is_armed());
        assert_eq!(runtime.dry_run_submissions(), 0);
        assert_eq!(runtime.network_sends(), 0);
        assert_eq!(runtime.sign_attempts(), 0);
        assert!(!runtime.network_broadcast_reachable());
    }

    fn arm_ready() -> LiveRuntime {
        let (config, request) = ready();
        let mut runtime = LiveRuntime::boot(config);
        runtime.try_arm(request).expect("synthetic arm");
        // Existing execution tests exercise post-learning behavior explicitly.
        runtime.learning_until_ms = Some(0);
        assert!(runtime.is_armed());
        assert!(!runtime.network_broadcast_reachable());
        assert!(!runtime.status().repository_has_passing_oos_strategy);
        runtime
    }

    fn sample_order(id: &str) -> OrderIntent {
        OrderIntent {
            client_order_id: id.into(),
            mint: "mint-test".into(),
            side: OrderSide::Buy,
            equity_sol: 10.0,
            risk_fraction: 0.01,
            entry_price: 2.0,
            stop_price: 1.8,
            round_trip_cost_fraction: 0.01,
            max_position_sol: 1.0,
            current_exposure_sol: 0.0,
            max_exposure_sol: 1.0,
            daily_loss_fraction: 0.0,
            strategy_key: "selective_launch".into(),
            allocation_inputs: Some(passing_allocation().0),
            allocation_context: Some(passing_allocation().1),
            quoted_slippage_bps: Some(50),
            max_slippage_bps: Some(100),
        }
    }

    fn passing_allocation() -> (Vec<StrategyInput>, AllocationContext) {
        let gross: Vec<f64> = (0..300)
            .map(|index| 0.02 + (index % 3) as f64 * 0.001)
            .collect();
        let input = StrategyInput {
            key: "selective_launch".into(),
            gross_returns: gross,
            all_in_cost_fractions: vec![0.001; 300],
            max_drawdown_fraction: 0.05,
            max_consecutive_losses: 0,
            health: "healthy".into(),
            edge: None,
            regimes_with_positive_lcb: Some(2),
            wallet: None,
        };
        let context = AllocationContext {
            regime: MarketRegime::Expansion,
            daily_loss_fraction: 0.0,
            health_score: 90.0,
            trade_risk_fraction: 0.005,
            fractional_kelly: crate::portfolio_allocator::KELLY_FRACTION,
            provider_agreement_pct: Some(100.0),
            feed_gap_ms: Some(100),
            volatility_ratio: Some(1.0),
            indicator_conflict_ratio: Some(0.10),
        };
        (vec![input], context)
    }

    #[test]
    fn default_and_unknown_configuration_resolve_to_paper() {
        for pairs in [
            &[][..],
            &[("PUMPPILOT_CONFIG_TRADING_MODE", "LIVE")][..],
            &[("PUMPPILOT_TRADING_MODE", "true")][..],
            &[
                ("PUMPPILOT_CONFIG_TRADING_MODE", "1"),
                ("PUMPPILOT_TRADING_MODE", "yes"),
            ][..],
            &[
                ("PUMPPILOT_CONFIG_TRADING_MODE", "on"),
                ("PUMPPILOT_TRADING_MODE", "live "),
            ][..],
            &[
                ("PUMPPILOT_CONFIG_TRADING_MODE", ""),
                ("PUMPPILOT_TRADING_MODE", "paper"),
            ][..],
            &[("PUMPPILOT_CONFIG_TRADING_MODE", "live")][..],
            &[("PUMPPILOT_TRADING_MODE", "live")][..],
        ] {
            let runtime = LiveRuntime::boot(LiveConfig::parse(pairs));
            assert_eq!(runtime.status().trading_mode, "paper");
            assert!(!runtime.status().live_armed);
            assert!(!runtime.status().dry_run_submission_permitted);
            assert!(runtime.status().shipped_disabled);
            assert!(!runtime.network_broadcast_reachable());
            assert!(!repository_has_passing_oos_strategy());
        }
    }

    #[test]
    fn shipped_env_file_cannot_arm() {
        let path =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../deployment/live-runtime.paper.env");
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("PUMPPILOT_CONFIG_TRADING_MODE=paper"));
        assert!(text.contains("PUMPPILOT_TRADING_MODE=paper"));
        assert!(!text.contains("=live"));
        assert!(!text.to_ascii_lowercase().contains("private_key"));
        assert!(!text.contains("BEGIN "));
        let mut owned = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (key, value) = line.split_once('=').unwrap();
            owned.push((key.to_string(), value.to_string()));
        }
        let refs: Vec<(&str, &str)> = owned
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        let (_live, request) = ready();
        refuse(LiveConfig::parse(&refs), request, "config_opt_in_missing");
    }

    #[test]
    fn synthetic_series_reuses_hac_and_can_pass_only_as_a_fixture() {
        let evidence = synthetic_evidence(300);
        let stressed = stress_returns(
            &evidence.observed_net_returns,
            &evidence.observed_cost_fractions,
            1.5,
        )
        .unwrap();
        let direct = mean_hac_lower_bound_95(&stressed).unwrap();
        let report = evaluate_oos_gates(&evidence);
        assert!(report.passed(), "{:?}", report.reasons);
        assert_eq!(
            report.stressed_lcb_95.unwrap().to_bits(),
            direct.lower_bound_95.to_bits()
        );
        assert!(direct.lower_bound_95 > 0.0);
        assert!(!repository_has_passing_oos_strategy());
    }

    #[test]
    fn each_single_missing_requirement_blocks_arming() {
        let (config, request) = ready();
        let mut paper = config.clone();
        paper.config_mode = Some("paper".into());
        refuse(paper, request.clone(), "config_opt_in_missing");
        let mut missing_env = config.clone();
        missing_env.env_mode = None;
        refuse(missing_env, request.clone(), "env_opt_in_missing");
        let mut no_token = config.clone();
        no_token.expected_token = SecretBytes::new(Vec::new());
        refuse(
            no_token,
            request.clone(),
            "confirmation_token_not_configured",
        );
        let mut short = config.clone();
        short.expected_token = token("too-short-token");
        let mut short_request = request.clone();
        short_request.supplied_token = token("too-short-token");
        refuse(short, short_request, "confirmation_token_too_short");
        let mut mismatch = request.clone();
        mismatch.supplied_token = token("different-token-value");
        refuse(config.clone(), mismatch, "confirmation_token_rejected");
        let mut no_evidence = request.clone();
        no_evidence.evidence = None;
        refuse(config.clone(), no_evidence, "oos_evidence_missing");
        let mut no_feeds = request.clone();
        no_feeds.snapshot.feeds = None;
        refuse(config.clone(), no_feeds, "feeds_missing");
        let mut partial = request.clone();
        partial.snapshot.provider_agreement_pct = Some(99.9);
        refuse(config.clone(), partial, "provider_agreement_not_100");
        let mut over = request.clone();
        over.snapshot.provider_agreement_pct = Some(100.1);
        refuse(config.clone(), over, "provider_agreement_not_100");
        let mut lag = request.clone();
        lag.snapshot.source_lag_ms = CollectorConfig::default().max_heartbeat_age_ms + 1;
        refuse(config.clone(), lag, "data_gap");
        let mut gap = request.clone();
        gap.snapshot.slot_gap_detected = true;
        refuse(config.clone(), gap, "data_gap");
        let mut no_loss = request.clone();
        no_loss.snapshot.daily_loss_fraction = None;
        refuse(config.clone(), no_loss, "daily_loss_missing_or_freezes");
        let mut frozen = request.clone();
        frozen.snapshot.daily_loss_fraction = Some(DAILY_LOSS_FREEZE);
        refuse(config.clone(), frozen, "daily_loss_missing_or_freezes");
        let mut no_risk = request.clone();
        no_risk.snapshot.per_trade_risk_fraction = None;
        refuse(
            config.clone(),
            no_risk,
            "per_trade_risk_missing_or_above_1pct",
        );
        let mut high_risk = request.clone();
        high_risk.snapshot.per_trade_risk_fraction = Some(0.02);
        refuse(
            config.clone(),
            high_risk,
            "per_trade_risk_missing_or_above_1pct",
        );
        let mut no_health = request.clone();
        no_health.snapshot.health_score = None;
        refuse(
            config.clone(),
            no_health,
            "health_score_missing_or_below_70",
        );
        let mut low_health = request.clone();
        low_health.snapshot.health_score = Some(69);
        refuse(
            config.clone(),
            low_health,
            "health_score_missing_or_below_70",
        );
        let mut bad_status = request.clone();
        bad_status.snapshot.strategy_health_status = Some("degraded".into());
        refuse(config.clone(), bad_status, "strategy_health_not_healthy");
        let mut no_status = request.clone();
        no_status.snapshot.strategy_health_status = None;
        refuse(config.clone(), no_status, "strategy_health_not_healthy");
        let mut no_regime = request.clone();
        no_regime.snapshot.regime = None;
        refuse(config.clone(), no_regime, "adaptive_regime_missing");
        let mut frozen_regime = request.clone();
        frozen_regime
            .snapshot
            .regime
            .as_mut()
            .unwrap()
            .sell_quote_fresh = false;
        refuse(config.clone(), frozen_regime, "adaptive_freeze_or_pause");
        let mut no_edge = request.clone();
        no_edge.snapshot.learner = None;
        refuse(
            config.clone(),
            no_edge,
            "edge_optimizer_not_allow_validated",
        );
        let mut no_signer = request.clone();
        no_signer.signer = SignerKind::Unavailable;
        refuse(config.clone(), no_signer, "signer_unavailable");
        let mut short_oos = request.clone();
        short_oos.evidence = Some(synthetic_evidence(299));
        refuse(config, short_oos, "oos_closed_trades_below_300");
    }

    #[test]
    fn gate_boundaries_are_closed_on_the_strict_side() {
        assert!(!lcb_clears(0.0));
        assert!(!lcb_clears(-0.0));
        assert!(lcb_clears(f64::MIN_POSITIVE));
        assert!(!lcb_clears(f64::NAN));
        let just_under_pf = f64::from_bits(MIN_PROFIT_FACTOR.to_bits() - 1);
        assert!(profit_factor_meets(MIN_PROFIT_FACTOR, MIN_PROFIT_FACTOR));
        assert!(!profit_factor_meets(just_under_pf, MIN_PROFIT_FACTOR));
        assert!(fee_drag_within_limit(MAX_FEE_DRAG));
        assert!(!fee_drag_within_limit(f64::from_bits(
            MAX_FEE_DRAG.to_bits() + 1
        )));
        let dd_over = f64::from_bits(MAX_DRAWDOWN_FRACTION.to_bits() + 1);
        assert!(MAX_DRAWDOWN_FRACTION <= MAX_DRAWDOWN_FRACTION);
        assert!(dd_over > MAX_DRAWDOWN_FRACTION);
        assert!(!daily_loss_blocks(Some(f64::from_bits(
            DAILY_LOSS_FREEZE.to_bits() - 1
        ))));
        assert!(daily_loss_blocks(Some(DAILY_LOSS_FREEZE)));
        assert!(daily_loss_blocks(Some(f64::NAN)));
        assert!(daily_loss_blocks(Some(-0.01)));
        assert!(!per_trade_risk_blocks(Some(MAX_PER_TRADE_RISK)));
        assert!(per_trade_risk_blocks(Some(f64::from_bits(
            MAX_PER_TRADE_RISK.to_bits() + 1
        ))));
        assert!(per_trade_risk_blocks(Some(0.0)));
        assert!(!health_score_blocks(Some(70)));
        assert!(!health_score_blocks(Some(100)));
        assert!(health_score_blocks(Some(69)));
        assert!(health_score_blocks(Some(101)));
        assert!(health_score_blocks(None));
        let stress_under = f64::from_bits(MIN_COST_STRESS.to_bits() - 1);
        assert!(stress_under < MIN_COST_STRESS);

        let mut evidence = synthetic_evidence(300);
        evidence.cost_stress_multiplier = stress_under;
        assert!(evaluate_oos_gates(&evidence)
            .reasons
            .contains(&"oos_cost_stress_invalid"));
        evidence.cost_stress_multiplier = MIN_COST_STRESS;
        evidence.family_profit_factor_floor = Some(1.20);
        assert!(evaluate_oos_gates(&evidence)
            .reasons
            .contains(&"oos_family_floor_loosens_minimum"));
        evidence.family_profit_factor_floor = Some(1.40);
        let stricter = evaluate_oos_gates(&evidence);
        assert_eq!(stricter.profit_factor_floor, 1.40);
        let mut launch = synthetic_evidence(300);
        launch.strategy_id = "selective_launch".into();
        let launch_report = evaluate_oos_gates(&launch);
        assert_eq!(
            launch_report.profit_factor_floor,
            strategy_policy("selective_launch")
                .unwrap()
                .min_profit_factor
        );
        assert!(launch_report.passed(), "{:?}", launch_report.reasons);
        evidence.observed_net_returns[295..].fill(-0.01);
        assert!(evaluate_oos_gates(&evidence)
            .reasons
            .contains(&"oos_five_consecutive_losses"));

        let mut positive_mean_not_clear = synthetic_evidence(300);
        positive_mean_not_clear
            .observed_cost_fractions
            .fill(0.00005);
        for (index, value) in positive_mean_not_clear
            .observed_net_returns
            .iter_mut()
            .enumerate()
        {
            *value = if index == 40 || index == 180 {
                -0.1
            } else {
                0.001
            };
        }
        let stressed = stress_returns(
            &positive_mean_not_clear.observed_net_returns,
            &positive_mean_not_clear.observed_cost_fractions,
            1.5,
        )
        .unwrap();
        let mean = stressed.iter().sum::<f64>() / stressed.len() as f64;
        let bound = mean_hac_lower_bound_95(&stressed).unwrap().lower_bound_95;
        assert!(mean > 0.0, "mean {mean}");
        assert!(bound <= 0.0, "lcb {bound}");
        let report = evaluate_oos_gates(&positive_mean_not_clear);
        assert!(
            report.reasons.contains(&"oos_lcb95_not_positive"),
            "{:?}",
            report.reasons
        );
        assert_eq!(report.stressed_lcb_95.unwrap().to_bits(), bound.to_bits());
    }

    #[test]
    fn drawdown_profit_factor_and_feed_boundaries_use_existing_checks() {
        let exact = max_drawdown_fraction(&[-0.125, 0.01, 0.01]).unwrap();
        assert!((exact - 0.125).abs() < 1e-15);
        assert!(drawdown_within_limit(exact));
        assert!(drawdown_within_limit(MAX_DRAWDOWN_FRACTION));
        let next_drawdown = f64::from_bits(MAX_DRAWDOWN_FRACTION.to_bits() + 1);
        assert!(!drawdown_within_limit(next_drawdown));
        let rounded_fifteen = max_drawdown_fraction(&[-0.15, 0.01, 0.01]).unwrap();
        assert_eq!(rounded_fifteen.to_bits(), next_drawdown.to_bits());
        assert!(!drawdown_within_limit(rounded_fifteen));
        let mut wins = vec![0.02; 135];
        let mut losses = vec![-0.02; 100];
        wins.append(&mut losses);
        wins.extend(std::iter::repeat(0.0).take(65));
        let factor = profit_factor(&wins).unwrap();
        assert!((factor - 1.35).abs() < 1e-9);
        assert!(profit_factor_meets(factor, MIN_PROFIT_FACTOR));
        wins[0] = 0.0;
        let lowered = profit_factor(&wins).unwrap();
        assert!(lowered < MIN_PROFIT_FACTOR);
        assert!(!profit_factor_meets(lowered, MIN_PROFIT_FACTOR));

        let feed_config = CollectorConfig::default();
        let now = 50_000u64;
        let mut snapshot = ready_snapshot();
        snapshot.now_ms = now;
        snapshot.feeds = Some(vec![
            feed("a", now - feed_config.max_heartbeat_age_ms, 100),
            feed("b", now - feed_config.max_heartbeat_age_ms, 105),
        ]);
        assert!(!runtime_reasons(&snapshot).contains(&"feeds_unhealthy"));
        snapshot.feeds.as_mut().unwrap()[0].received_at_ms -= 1;
        assert!(runtime_reasons(&snapshot).contains(&"feeds_unhealthy"));
        snapshot.feeds = Some(vec![
            feed("a", now - 100, 100),
            feed("b", now - 100, 100 + feed_config.max_slot_skew + 1),
        ]);
        assert!(runtime_reasons(&snapshot).contains(&"feeds_unhealthy"));
    }

    #[test]
    fn kill_switch_halts_and_reconciliation_or_gap_disarms() {
        let mut runtime = arm_ready();
        let record = runtime
            .submit_order(sample_order("order-1"), 10_000)
            .unwrap();
        assert!(!record.network_sent);
        assert!(!record.transaction_built);
        assert_eq!(runtime.dry_run_submissions(), 1);
        assert_eq!(runtime.network_sends(), 0);
        runtime.trip_kill_switch("operator_halt");
        assert!(runtime.kill_latched);
        assert!(!runtime.is_armed());
        assert_eq!(
            runtime.orders.get("order-1").unwrap().record.state,
            OrderState::CancelRequested
        );
        assert!(runtime
            .submit_order(sample_order("order-2"), 10_000)
            .unwrap_err()
            .contains("kill_switch_latched"));
        assert_eq!(runtime.dry_run_submissions(), 1);
        assert!(runtime
            .try_arm(ready().1)
            .unwrap_err()
            .contains("kill_switch_latched"));

        let mut runtime = arm_ready();
        runtime
            .submit_order(sample_order("order-1"), 10_000)
            .unwrap();
        let err = runtime
            .observe_chain_fill(ChainFill {
                client_order_id: "order-1".into(),
                mint: "mint-test".into(),
                size_sol: 0.1,
                slippage_bps: 50,
            })
            .unwrap_err();
        assert!(err.contains("reconciliation_mismatch"));
        assert!(runtime.kill_latched);
        assert_eq!(runtime.network_sends(), 0);

        let mut runtime = arm_ready();
        let mut stale = ready_snapshot();
        stale.source_lag_ms = 2_001;
        assert!(runtime.observe(stale).unwrap_err().contains("data_gap"));
        assert!(!runtime.is_armed());
        assert!(!runtime.kill_latched);
        assert!(runtime
            .submit_order(sample_order("order-9"), 10_000)
            .unwrap_err()
            .contains("live_not_armed"));
        assert_eq!(runtime.dry_run_submissions(), 0);
    }

    #[test]
    fn live_start_blocks_entries_for_bounded_period_but_learning_continues() {
        let (config, request) = ready();
        let start_ms = request.snapshot.now_ms;
        let mut runtime = LiveRuntime::boot(config);
        runtime.try_arm(request).unwrap();

        assert_eq!(
            runtime.submit_order(sample_order("learning-locked"), start_ms).unwrap_err().contains("learning_period_active"),
            true
        );

        // Market observations and learner updates remain accepted during the lock.
        let mut observation = ready_snapshot();
        observation.now_ms = start_ms + 1_000;
        observation.feeds = Some(vec![
            feed("provider-a", observation.now_ms - 100, 100),
            feed("provider-b", observation.now_ms - 80, 101),
        ]);
        runtime.observe(observation).unwrap();

        let unlocked_ms = start_ms.saturating_add(LIVE_LEARNING_PERIOD_MS);
        let mut after_window = ready_snapshot();
        after_window.now_ms = unlocked_ms;
        after_window.feeds = Some(vec![
            feed("provider-a", unlocked_ms - 100, 100),
            feed("provider-b", unlocked_ms - 80, 101),
        ]);
        runtime.observe(after_window).unwrap();
        assert!(runtime.learning_until_ms.is_some_and(|until| unlocked_ms >= until));
        assert!(runtime.submit_order(sample_order("learning-finished"), unlocked_ms).is_ok());
    }

    #[test]
    fn nothing_broadcasts_or_signs_while_disabled_and_armed_dry_run_stays_off_network() {
        let (config, request) = ready();
        let mut runtime = LiveRuntime::boot(config);
        let err = runtime
            .submit_order(sample_order("order-1"), 10_000)
            .unwrap_err();
        assert!(err.contains("live_not_armed"));
        assert_eq!(runtime.dry_run_submissions(), 0);
        assert_eq!(runtime.sign_attempts(), 0);
        assert_eq!(runtime.network_sends(), 0);
        runtime.try_arm(request).unwrap();
        runtime.learning_until_ms = Some(0); // test the post-learning execution path
        let first = runtime
            .submit_order(sample_order("order-1"), 10_000)
            .unwrap();
        let replay = runtime
            .submit_order(sample_order("order-1"), 10_000)
            .unwrap();
        assert_eq!(first, replay);
        assert_eq!(runtime.dry_run_submissions(), 1);
        assert_eq!(runtime.sign_attempts(), 1);
        assert_eq!(runtime.network_sends(), 0);
        assert!(!NETWORK_BROADCAST_IMPLEMENTED);
        assert!(!CHAIN_SIGNATURE_IMPLEMENTED);
        let mut changed = sample_order("order-1");
        changed.mint = "other-mint".into();
        assert!(runtime
            .submit_order(changed, 10_000)
            .unwrap_err()
            .contains("idempotency_key_conflict"));
        assert_eq!(runtime.dry_run_submissions(), 1);

        let mut loose = sample_order("order-slip");
        loose.max_slippage_bps = Some(301);
        assert!(runtime
            .submit_order(loose, 10_000)
            .unwrap_err()
            .contains("slippage_cap_looser_than_entry_impact_limit"));
        let mut over_quote = sample_order("order-quote");
        over_quote.quoted_slippage_bps = Some(150);
        assert!(runtime
            .submit_order(over_quote, 10_000)
            .unwrap_err()
            .contains("slippage_above_cap"));
        let mut risk = sample_order("order-risk");
        risk.risk_fraction = 0.015;
        assert!(runtime
            .submit_order(risk, 10_000)
            .unwrap_err()
            .contains("per_trade_risk_missing_or_above_1pct"));
        let mut loss = sample_order("order-loss");
        loss.daily_loss_fraction = 0.025;
        assert!(runtime
            .submit_order(loss, 10_000)
            .unwrap_err()
            .contains("daily_loss_missing_or_freezes"));
        let mut short_book = sample_order("order-alloc");
        short_book.allocation_inputs.as_mut().unwrap()[0]
            .gross_returns
            .pop();
        short_book.allocation_inputs.as_mut().unwrap()[0]
            .all_in_cost_fractions
            .pop();
        assert!(runtime
            .submit_order(short_book, 10_000)
            .unwrap_err()
            .contains("allocator_size_zero"));
        let mut frozen_book = sample_order("order-frozen");
        frozen_book
            .allocation_context
            .as_mut()
            .unwrap()
            .daily_loss_fraction = 0.02;
        assert!(runtime
            .submit_order(frozen_book, 10_000)
            .unwrap_err()
            .contains("allocator_book_frozen"));
        let mut missing_alloc = sample_order("order-no-alloc");
        missing_alloc.allocation_inputs = None;
        assert!(runtime
            .submit_order(missing_alloc, 10_000)
            .unwrap_err()
            .contains("allocator_size_missing"));
        assert_eq!(runtime.dry_run_submissions(), 1);
        assert_eq!(runtime.network_sends(), 0);

        let aged = runtime
            .submit_order(
                sample_order("order-aged"),
                10_000 + CollectorConfig::default().max_heartbeat_age_ms + 1,
            )
            .unwrap_err();
        assert!(aged.contains("data_gap"));
        assert!(!runtime.is_armed());
        assert_eq!(runtime.network_sends(), 0);
    }

    #[test]
    fn secrets_never_appear_in_debug_status_or_audit() {
        let dir = std::env::temp_dir().join(format!(
            "pumppilot-live-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let secret_path = dir.join("signer.secret");
        let audit_path = dir.join("audit.jsonl");
        fs::write(&secret_path, SECRET).unwrap();
        let signer = load_signer_secret(&secret_path, "test-public-key").unwrap();
        let rendered_signer = format!("{signer:?}");
        assert!(rendered_signer.contains("[redacted]"));
        assert!(!rendered_signer.contains(SECRET));
        assert!(!rendered_signer.contains(TOKEN));

        let mut pairs = vec![
            ("PUMPPILOT_CONFIG_TRADING_MODE", "live"),
            ("PUMPPILOT_TRADING_MODE", "live"),
            ("PUMPPILOT_LIVE_ARM_TOKEN", TOKEN),
            ("PUMPPILOT_LIVE_ARM_CONFIRMATION", TOKEN),
            ("PUMPPILOT_SIGNER_SECRET_FILE", "/outside/not-read"),
        ];
        let audit_string = audit_path.to_string_lossy().to_string();
        pairs.push(("PUMPPILOT_LIVE_AUDIT_LOG", audit_string.as_str()));
        let mut config = LiveConfig::parse(&pairs);
        let config_debug = format!("{config:?}");
        assert!(config_debug.contains("[redacted]"));
        assert!(!config_debug.contains(TOKEN));
        assert!(!config_debug.contains(SECRET));
        assert!(!config_debug.contains("/outside/not-read"));
        config.audit_path = Some(audit_path.clone());
        let (_ignored, mut request) = ready();
        request.signer = signer;
        request.evidence.as_mut().unwrap().strategy_id = SECRET.into();
        let mut runtime = LiveRuntime::boot(config);
        runtime.try_arm(request).unwrap();
        runtime.learning_until_ms = Some(0); // test audit redaction after the learning window
        let mut leaked = sample_order("order-1");
        leaked.mint = "mint-test".into();
        leaked.client_order_id = SECRET.into();
        runtime.submit_order(leaked, 10_000).unwrap();
        let blob = format!(
            "{}\n{}\n{}",
            format!("{runtime:?}"),
            runtime.status_json(),
            runtime.audit_jsonl()
        );
        assert!(!blob.contains(SECRET), "{blob}");
        assert!(!blob.contains(TOKEN), "{blob}");
        let file_blob = fs::read_to_string(&audit_path).unwrap();
        assert!(!file_blob.contains(SECRET));
        assert!(!file_blob.contains(TOKEN));
        assert!(file_blob.contains("\"event\":\"armed\""));
        assert!(file_blob.contains("\"network_broadcast_reachable\":false"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn repository_secret_file_and_missing_file_are_refused() {
        let repo_file =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../deployment/live-runtime.paper.env");
        assert_eq!(
            load_signer_secret(&repo_file, "test-public-key").unwrap_err(),
            "signer_secret_inside_repository"
        );
        let missing = std::env::temp_dir().join("pumppilot-missing-signer-secret");
        let _ = fs::remove_file(&missing);
        assert_eq!(
            load_signer_secret(&missing, "test-public-key").unwrap_err(),
            "signer_secret_unavailable"
        );
        assert!(load_signer_secret(Path::new("relative-secret"), "test-public-key").is_err());
    }

    #[test]
    fn shipped_daemon_arm_refuses_without_loading_a_secret_or_broadcasting() {
        let dir = std::env::temp_dir().join(format!("pumppilot-daemon-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let secret_path = dir.join("not-loaded.secret");
        fs::write(&secret_path, SECRET).unwrap();
        let path = secret_path.to_string_lossy().to_string();
        let pairs = [
            ("PUMPPILOT_CONFIG_TRADING_MODE", "live"),
            ("PUMPPILOT_TRADING_MODE", "live"),
            ("PUMPPILOT_LIVE_ARM_TOKEN", TOKEN),
            ("PUMPPILOT_LIVE_ARM_CONFIRMATION", TOKEN),
            ("PUMPPILOT_SIGNER_SECRET_FILE", path.as_str()),
            ("PUMPPILOT_SIGNER_PUBLIC_KEY", "test-public-key"),
        ];
        let report = run_control(LiveConfig::parse(&pairs), ControlCommand::Arm);
        assert_eq!(report.exit_code, 3);
        assert!(report.stdout.contains("oos_evidence_missing"));
        assert!(report.stdout.contains("signer_unavailable"));
        assert!(report
            .stdout
            .contains("\"network_broadcast_reachable\":false"));
        assert!(!report.stdout.contains(SECRET));
        assert!(!report.stdout.contains(TOKEN));
        assert!(!repository_has_passing_oos_strategy());
        let status = run_control(LiveConfig::parse(&[]), ControlCommand::Status);
        assert_eq!(status.exit_code, 0);
        assert!(status.stdout.contains("\"trading_mode\":\"paper\""));
        assert!(status.stdout.contains("\"live_armed\":false"));
        let disarmed = run_control(LiveConfig::parse(&[]), ControlCommand::Disarm);
        assert!(disarmed.stdout.contains("\"kill_switch\":true"));
        assert!(disarmed.stdout.contains("\"trading_mode\":\"paper\""));
        assert_eq!(
            parse_command(&["--nope".into()]).unwrap_err(),
            "unknown_argument"
        );
        assert_eq!(
            parse_command(&["--disarm".into(), "--arm".into()]).unwrap(),
            ControlCommand::Disarm
        );
        let blocked = std::env::temp_dir();
        let bad = run_control(
            LiveConfig::parse(&[("PUMPPILOT_LIVE_AUDIT_LOG", blocked.to_str().unwrap())]),
            ControlCommand::Status,
        );
        assert_eq!(bad.exit_code, 1);
        assert!(bad.stdout.contains("audit_log_unavailable"));
        let _ = fs::remove_dir_all(&dir);
    }
}
