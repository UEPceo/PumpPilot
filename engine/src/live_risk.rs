//! LIVE calibration risk limits (USD-denominated, fail-closed).
//!
//! Approved 2026-12-09 by the user for a two-month LIVE calibration with
//! $50-$100 of initial capital and a moderate-aggressive appetite: "No hace
//! falta que seamos muy conservadores. Prefiero arriesgar un poco y tener
//! oportunidad de conseguir beneficios."
//!
//! # The numbers (fractions of initial capital; USD at the $100 design point)
//!
//! | Limit | Fraction | $ at $100 | $ at $50 |
//! |---|---|---|
//! | Per-trade notional | 10% | $10.00 | $5.00 |
//! | Max open positions | 1 | 1 | 1 |
//! | Max aggregate open exposure | 10% | $10.00 | $5.00 |
//! | Open exposure per bucket | 10% | $10.00 | $5.00 |
//! | Cumulative realized loss per bucket | 20% | $20.00 | $10.00 |
//! | Daily loss limit | 10% | $10.00 | $5.00 |
//! | Total loss limit (automatic halt) | 50% | $50.00 | $25.00 |
//! | Calibration window | 60 days | 60 days | 60 days |
//!
//! # Why these numbers
//!
//! * **Per-trade 10%:** Pump.fun trades carry fixed costs (priority fees,
//!   ~1% curve fee, slippage). A 2% trade would be eaten by costs and could
//!   never demonstrate an edge; 25%+ would let a single rug take a quarter
//!   of the stake. 10% keeps each trade meaningful while leaving ten
//!   full-size trades of runway.
//! * **Max 1 open position:** the same real maximum the PAPER loop already
//!   has (PR #373): without executable mark-to-market the account snapshot
//!   goes partial with any open position, so a second entry cannot be
//!   evaluated. For a $50-$100 account one position at a time also keeps
//!   risk legible: the per-trade cap *is* the max exposure.
//! * **Daily loss 10%:** one full loss of a $10 position (a rug to zero)
//!   stops trading for the rest of the UTC day. That blocks revenge
//!   trading after the worst single outcome, without halting on noise.
//! * **Total loss 50%:** calibration is *supposed* to cost money — it buys
//!   the closed-trade cohort the learner needs — but losing more than half
//!   the stake means the approach or the regime is broken. The halt trips
//!   automatically, preserves at least the other half, and only an explicit
//!   operator re-arm (with a recorded reason) can resume. The daily limit
//!   binds first in a bleed (five max-loss days), the total limit is the
//!   backstop that cannot be dodged by spreading losses across days.
//! * **Per-bucket realized loss 20%:** a learner bucket (`regime=N/setup=M`)
//!   that has cost $20 in realized losses stops being funded, while other
//!   buckets keep trading. Only losses accumulate here: later wins in the
//!   same bucket do not erase its loss history. The open-exposure-per-bucket
//!   cap is trivially the per-trade cap while max open positions is 1, and
//!   becomes binding if that cap is ever raised.
//! * **60-day window:** the calibration the user approved is two months.
//!   Entries after the window are rejected; extending it is a deliberate
//!   policy decision, not something the runtime can do on its own.
//!
//! # Enforcement
//!
//! This module is the decision-layer gate. It does not sign, broadcast, or
//! move funds, and there is no LIVE executor yet: the future executor MUST
//! call [`apply_open`] before opening and [`apply_close`] after every close,
//! and MUST consult [`check_entry`] with `armed` read from
//! `live_execution_controls.mode = 'armed'`. The PostgreSQL layer in
//! `collector/live_risk.py` (migration 064) is the second, authoritative
//! layer: it persists the same policy and state, re-validates every open,
//! and owns the halt latch. Neither layer weakens any PAPER gate; PAPER
//! keeps its own SOL-denominated limits in [`crate::paper_execution`].
//!
//! # Fail-closed rules
//!
//! * No policy, no state, no entry: every check takes an explicit policy
//!   and state; there is no "unlimited" constructor.
//! * `armed = false` rejects. The caller must prove arming from the
//!   controls row; this module never defaults it to true.
//! * An invalid policy (capital outside $50-$100, non-positive amounts,
//!   per-trade above aggregate, daily above total, non-finite numbers) is
//!   rejected at construction, never clamped.
//! * A close that would make the books inconsistent (no open position, or a
//!   notional above the recorded open exposure) is rejected, never silently
//!   adjusted.
//! * The total-loss halt is a latch: only [`rearm`] clears it, only with an
//!   operator and a recorded reason, and re-arming re-baselines the loss
//!   limits at the realized loss to date — it never forgives the loss. The
//!   cumulative realized PnL is kept for the record and never reset.
//! * The daily loss block is time-bounded, not a latch: it clears at the
//!   next UTC day on its own. The per-bucket loss block clears only on
//!   re-arm, like the total halt.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// Design-point initial capital for LIVE calibration (USD).
pub const CALIBRATION_CAPITAL_USD: f64 = 100.0;
/// Smallest initial capital the approved calibration policy accepts (USD).
pub const MIN_CALIBRATION_CAPITAL_USD: f64 = 50.0;
/// Largest initial capital the approved calibration policy accepts (USD).
/// Widening the range is a deliberate policy change, not a runtime knob.
pub const MAX_CALIBRATION_CAPITAL_USD: f64 = 100.0;
/// Approved calibration window in UTC days.
pub const CALIBRATION_WINDOW_DAYS: u64 = 60;
/// Maximum notional of one trade, as a fraction of initial capital.
pub const MAX_TRADE_NOTIONAL_FRACTION: f64 = 0.10;
/// Maximum simultaneous open positions (same real maximum as PAPER, PR #373).
pub const MAX_OPEN_POSITIONS: usize = 1;
/// Maximum aggregate open exposure, as a fraction of initial capital.
pub const MAX_AGGREGATE_EXPOSURE_FRACTION: f64 = 0.10;
/// Maximum open exposure in one learner bucket, as a fraction of capital.
pub const MAX_BUCKET_OPEN_EXPOSURE_FRACTION: f64 = 0.10;
/// Maximum cumulative realized loss in one learner bucket, as a fraction.
pub const MAX_BUCKET_REALIZED_LOSS_FRACTION: f64 = 0.20;
/// Maximum realized loss in one UTC day, as a fraction of initial capital.
pub const DAILY_LOSS_LIMIT_FRACTION: f64 = 0.10;
/// Maximum realized loss since the (re-)baseline, as a fraction of capital.
/// Breaching it halts entries until an explicit operator re-arm.
pub const TOTAL_LOSS_LIMIT_FRACTION: f64 = 0.50;

/// Longest learner-bucket key accepted (`regime=N/setup=M` and friends).
pub const MAX_BUCKET_LEN: usize = 128;

/// A LIVE calibration risk policy: all limits in USD, derived from the
/// initial capital by the fractions above.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveCalibrationRiskPolicy {
    pub initial_capital_usd: f64,
    pub max_trade_notional_usd: f64,
    pub max_open_positions: usize,
    pub max_aggregate_exposure_usd: f64,
    pub max_bucket_open_exposure_usd: f64,
    pub max_bucket_realized_loss_usd: f64,
    pub daily_loss_limit_usd: f64,
    pub total_loss_limit_usd: f64,
    pub calibration_window_days: u64,
}

impl LiveCalibrationRiskPolicy {
    /// Build the approved calibration policy for `capital_usd` ($50-$100).
    /// Rejects anything outside the approved range instead of clamping it.
    pub fn for_capital(capital_usd: f64) -> Result<Self, &'static str> {
        if !capital_usd.is_finite() {
            return Err("live_risk_capital_not_finite");
        }
        if capital_usd < MIN_CALIBRATION_CAPITAL_USD || capital_usd > MAX_CALIBRATION_CAPITAL_USD {
            return Err("live_risk_capital_outside_calibration_range");
        }
        let policy = Self {
            initial_capital_usd: capital_usd,
            max_trade_notional_usd: capital_usd * MAX_TRADE_NOTIONAL_FRACTION,
            max_open_positions: MAX_OPEN_POSITIONS,
            max_aggregate_exposure_usd: capital_usd * MAX_AGGREGATE_EXPOSURE_FRACTION,
            max_bucket_open_exposure_usd: capital_usd * MAX_BUCKET_OPEN_EXPOSURE_FRACTION,
            max_bucket_realized_loss_usd: capital_usd * MAX_BUCKET_REALIZED_LOSS_FRACTION,
            daily_loss_limit_usd: capital_usd * DAILY_LOSS_LIMIT_FRACTION,
            total_loss_limit_usd: capital_usd * TOTAL_LOSS_LIMIT_FRACTION,
            calibration_window_days: CALIBRATION_WINDOW_DAYS,
        };
        policy.validate()?;
        Ok(policy)
    }

    /// Invariant check for a policy built by any path. Fails closed: the
    /// policy is not a runtime knob, so capital must stay inside the
    /// approved $50-$100 range and every limit must equal the approved
    /// fraction of that capital (exactly one open position, 60-day
    /// window), mirroring `validate_policy` in collector/live_risk.py.
    /// A hand-widened limit is rejected, never repaired.
    pub fn validate(&self) -> Result<(), &'static str> {
        let amounts = [
            self.initial_capital_usd,
            self.max_trade_notional_usd,
            self.max_aggregate_exposure_usd,
            self.max_bucket_open_exposure_usd,
            self.max_bucket_realized_loss_usd,
            self.daily_loss_limit_usd,
            self.total_loss_limit_usd,
        ];
        if amounts.iter().any(|v| !v.is_finite() || *v <= 0.0) {
            return Err("live_risk_policy_amount_invalid");
        }
        if self.initial_capital_usd < MIN_CALIBRATION_CAPITAL_USD
            || self.initial_capital_usd > MAX_CALIBRATION_CAPITAL_USD
        {
            return Err("live_risk_policy_capital_outside_calibration_range");
        }
        if self.max_open_positions != MAX_OPEN_POSITIONS {
            return Err("live_risk_policy_max_open_positions_invalid");
        }
        if self.calibration_window_days != CALIBRATION_WINDOW_DAYS {
            return Err("live_risk_policy_window_invalid");
        }
        let capital = self.initial_capital_usd;
        if self.max_trade_notional_usd != capital * MAX_TRADE_NOTIONAL_FRACTION
            || self.max_aggregate_exposure_usd != capital * MAX_AGGREGATE_EXPOSURE_FRACTION
            || self.max_bucket_open_exposure_usd != capital * MAX_BUCKET_OPEN_EXPOSURE_FRACTION
            || self.max_bucket_realized_loss_usd != capital * MAX_BUCKET_REALIZED_LOSS_FRACTION
            || self.daily_loss_limit_usd != capital * DAILY_LOSS_LIMIT_FRACTION
            || self.total_loss_limit_usd != capital * TOTAL_LOSS_LIMIT_FRACTION
        {
            return Err("live_risk_policy_not_approved_fractions");
        }
        Ok(())
    }
}

impl Default for LiveCalibrationRiskPolicy {
    /// The approved calibration policy at the $100 design point.
    fn default() -> Self {
        Self::for_capital(CALIBRATION_CAPITAL_USD)
            .expect("default calibration policy is valid by construction")
    }
}

/// The only latch this module can set. Daily and per-bucket blocks are not
/// latches: the daily block clears at the next UTC day, the bucket block
/// clears on re-arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveRiskHaltReason {
    TotalLossLimit,
}

impl LiveRiskHaltReason {
    pub fn code(self) -> &'static str {
        match self {
            LiveRiskHaltReason::TotalLossLimit => "total_loss_limit",
        }
    }
}

/// Why an entry was refused. Every variant is a fail-closed refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveRiskRejection {
    InvalidPolicy,
    NotArmed,
    HaltedTotalLoss,
    CalibrationWindowExpired,
    CalibrationDayInvalid,
    InvalidNotional,
    InvalidBucket,
    TradeNotionalExceedsCap,
    MaxOpenPositions,
    AggregateExposure,
    BucketOpenExposure,
    BucketRealizedLoss,
    DailyLossLimit,
}

impl LiveRiskRejection {
    pub fn code(&self) -> &'static str {
        match self {
            LiveRiskRejection::InvalidPolicy => "live_risk_policy_invalid",
            LiveRiskRejection::NotArmed => "live_risk_not_armed",
            LiveRiskRejection::HaltedTotalLoss => "live_risk_total_loss_halted",
            LiveRiskRejection::CalibrationWindowExpired => "live_risk_calibration_window_expired",
            LiveRiskRejection::CalibrationDayInvalid => "live_risk_calibration_day_invalid",
            LiveRiskRejection::InvalidNotional => "live_risk_notional_invalid",
            LiveRiskRejection::InvalidBucket => "live_risk_bucket_invalid",
            LiveRiskRejection::TradeNotionalExceedsCap => "live_risk_trade_notional_exceeds_cap",
            LiveRiskRejection::MaxOpenPositions => "live_risk_max_open_positions",
            LiveRiskRejection::AggregateExposure => "live_risk_aggregate_exposure",
            LiveRiskRejection::BucketOpenExposure => "live_risk_bucket_open_exposure",
            LiveRiskRejection::BucketRealizedLoss => "live_risk_bucket_realized_loss",
            LiveRiskRejection::DailyLossLimit => "live_risk_daily_loss_limit",
        }
    }
}

/// What a close tripped, if anything. A close can trip several at once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveRiskEvent {
    DailyLossLimitHit,
    BucketLossLimitHit { bucket: String },
    TotalLossHalt,
}

/// Mutable LIVE calibration risk state. `realized_net_pnl_usd` is the
/// cumulative record and is never reset; the limits are measured against
/// `loss_baseline_usd`, which only [`rearm`] moves.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveRiskState {
    pub realized_net_pnl_usd: f64,
    pub loss_baseline_usd: f64,
    pub realized_net_pnl_usd_today: f64,
    /// UTC day index (days since the Unix epoch) of `realized_net_pnl_usd_today`.
    pub day_index: u64,
    pub open_positions: usize,
    pub open_exposure_usd: f64,
    pub bucket_open_exposure_usd: HashMap<String, f64>,
    /// Cumulative realized *loss* per bucket (positive = lost). Wins do not
    /// reduce it; only a re-arm resets it.
    pub bucket_realized_loss_usd: HashMap<String, f64>,
    pub closed_trades: u64,
    pub halted: bool,
    pub halt_reason: Option<LiveRiskHaltReason>,
    pub halted_at_day: Option<u64>,
    pub calibration_started_day: u64,
}

impl LiveRiskState {
    pub fn new(calibration_started_day: u64) -> Self {
        Self {
            realized_net_pnl_usd: 0.0,
            loss_baseline_usd: 0.0,
            realized_net_pnl_usd_today: 0.0,
            day_index: calibration_started_day,
            open_positions: 0,
            open_exposure_usd: 0.0,
            bucket_open_exposure_usd: HashMap::new(),
            bucket_realized_loss_usd: HashMap::new(),
            closed_trades: 0,
            halted: false,
            halt_reason: None,
            halted_at_day: None,
            calibration_started_day,
        }
    }

    /// Realized loss since the (re-)baseline, in USD (>= 0 when losing).
    pub fn loss_vs_baseline_usd(&self) -> f64 {
        (self.loss_baseline_usd - self.realized_net_pnl_usd).max(0.0)
    }
}

/// One entry request. `armed` must come from the stored
/// `live_execution_controls` row (`mode = 'armed'`); it is never defaulted.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveEntryRequest {
    pub notional_usd: f64,
    pub bucket: String,
    pub today_day_index: u64,
    pub armed: bool,
}

/// One close. `realized_net_pnl_usd` is net of *all* measured costs (fees,
/// slippage, rent) for the closed position.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveClose {
    pub notional_usd: f64,
    pub realized_net_pnl_usd: f64,
    pub bucket: String,
    pub today_day_index: u64,
}

/// UTC day index (days since the Unix epoch) for "now", for callers that do
/// not already carry a day.
pub fn utc_day_index_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() / 86_400)
        .unwrap_or(0)
}

/// Bucket keys are learner keys such as `regime=2/setup=5`: printable ASCII
/// without whitespace, 1..=128 chars. Anything else is rejected, never
/// normalized into a different bucket.
pub fn validate_bucket(bucket: &str) -> Result<(), LiveRiskRejection> {
    if bucket.is_empty()
        || bucket.len() > MAX_BUCKET_LEN
        || !bucket.bytes().all(|b| (0x21..=0x7e).contains(&b))
    {
        return Err(LiveRiskRejection::InvalidBucket);
    }
    Ok(())
}

fn validate_operator_reason(operator: &str, reason: &str) -> Result<(), &'static str> {
    if operator.is_empty() || operator.len() > 64 || operator.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err("live_risk_operator_invalid");
    }
    if reason.len() < 8 || reason.len() > 160 || reason.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err("live_risk_rearm_reason_required");
    }
    Ok(())
}

/// Realized loss in the UTC day `today` (0 after a rollover).
fn effective_daily_loss_usd(state: &LiveRiskState, today: u64) -> f64 {
    if state.day_index != today {
        0.0
    } else {
        (-state.realized_net_pnl_usd_today).max(0.0)
    }
}

fn check_day(
    policy: &LiveCalibrationRiskPolicy,
    state: &LiveRiskState,
    today: u64,
) -> Result<(), LiveRiskRejection> {
    if today < state.calibration_started_day || today < state.day_index {
        return Err(LiveRiskRejection::CalibrationDayInvalid);
    }
    if today - state.calibration_started_day >= policy.calibration_window_days {
        return Err(LiveRiskRejection::CalibrationWindowExpired);
    }
    Ok(())
}

/// The entry gate. Returns `Ok(())` only when every limit passes.
/// Callers must treat any `Err` as "do not open" and must not retry the
/// same request without a state change.
pub fn check_entry(
    policy: &LiveCalibrationRiskPolicy,
    state: &LiveRiskState,
    request: &LiveEntryRequest,
) -> Result<(), LiveRiskRejection> {
    policy
        .validate()
        .map_err(|_| LiveRiskRejection::InvalidPolicy)?;
    if !request.armed {
        return Err(LiveRiskRejection::NotArmed);
    }
    if state.halted {
        return Err(LiveRiskRejection::HaltedTotalLoss);
    }
    check_day(policy, state, request.today_day_index)?;
    if !request.notional_usd.is_finite() || request.notional_usd <= 0.0 {
        return Err(LiveRiskRejection::InvalidNotional);
    }
    validate_bucket(&request.bucket)?;
    if request.notional_usd > policy.max_trade_notional_usd {
        return Err(LiveRiskRejection::TradeNotionalExceedsCap);
    }
    if state.open_positions >= policy.max_open_positions {
        return Err(LiveRiskRejection::MaxOpenPositions);
    }
    if state.open_exposure_usd + request.notional_usd > policy.max_aggregate_exposure_usd {
        return Err(LiveRiskRejection::AggregateExposure);
    }
    let bucket_open = state
        .bucket_open_exposure_usd
        .get(&request.bucket)
        .copied()
        .unwrap_or(0.0);
    if bucket_open + request.notional_usd > policy.max_bucket_open_exposure_usd {
        return Err(LiveRiskRejection::BucketOpenExposure);
    }
    let bucket_loss = state
        .bucket_realized_loss_usd
        .get(&request.bucket)
        .copied()
        .unwrap_or(0.0);
    if bucket_loss >= policy.max_bucket_realized_loss_usd {
        return Err(LiveRiskRejection::BucketRealizedLoss);
    }
    if effective_daily_loss_usd(state, request.today_day_index) >= policy.daily_loss_limit_usd {
        return Err(LiveRiskRejection::DailyLossLimit);
    }
    Ok(())
}

/// Check the entry gate and, only on success, record the open position in
/// the in-memory state. The PostgreSQL layer re-validates before persisting.
pub fn apply_open(
    policy: &LiveCalibrationRiskPolicy,
    state: &mut LiveRiskState,
    request: &LiveEntryRequest,
) -> Result<(), LiveRiskRejection> {
    check_entry(policy, state, request)?;
    state.open_positions += 1;
    state.open_exposure_usd += request.notional_usd;
    *state
        .bucket_open_exposure_usd
        .entry(request.bucket.clone())
        .or_insert(0.0) += request.notional_usd;
    Ok(())
}

/// Record a close: release the open exposure, fold the net PnL (net of all
/// costs) into the realized totals, and trip whatever limits the close
/// breaches. A close that trips the total-loss limit latches the halt and
/// returns [`LiveRiskEvent::TotalLossHalt`]; the latch survives day
/// rollovers and is cleared only by [`rearm`].
pub fn apply_close(
    policy: &LiveCalibrationRiskPolicy,
    state: &mut LiveRiskState,
    close: &LiveClose,
) -> Result<Vec<LiveRiskEvent>, &'static str> {
    policy.validate()?;
    if !close.notional_usd.is_finite()
        || close.notional_usd <= 0.0
        || !close.realized_net_pnl_usd.is_finite()
    {
        return Err("live_risk_close_amount_invalid");
    }
    validate_bucket(&close.bucket).map_err(|_| "live_risk_bucket_invalid")?;
    if close.today_day_index < state.calibration_started_day
        || close.today_day_index < state.day_index
    {
        return Err("live_risk_calibration_day_invalid");
    }
    if state.open_positions == 0 {
        return Err("live_risk_no_open_position");
    }
    let bucket_open = state
        .bucket_open_exposure_usd
        .get(&close.bucket)
        .copied()
        .unwrap_or(0.0);
    if bucket_open + 1e-9 < close.notional_usd
        || state.open_exposure_usd + 1e-9 < close.notional_usd
    {
        return Err("live_risk_close_exceeds_open_exposure");
    }
    // UTC-day rollover: a new day starts with a fresh daily PnL.
    if close.today_day_index != state.day_index {
        state.day_index = close.today_day_index;
        state.realized_net_pnl_usd_today = 0.0;
    }
    state.open_positions -= 1;
    state.open_exposure_usd -= close.notional_usd;
    let bucket_entry = state
        .bucket_open_exposure_usd
        .entry(close.bucket.clone())
        .or_insert(0.0);
    *bucket_entry -= close.notional_usd;
    if *bucket_entry <= 0.0 {
        state.bucket_open_exposure_usd.remove(&close.bucket);
    }
    state.realized_net_pnl_usd += close.realized_net_pnl_usd;
    state.realized_net_pnl_usd_today += close.realized_net_pnl_usd;
    state.closed_trades += 1;
    let mut events = Vec::new();
    if close.realized_net_pnl_usd < 0.0 {
        let loss = -close.realized_net_pnl_usd;
        let bucket_loss = state
            .bucket_realized_loss_usd
            .entry(close.bucket.clone())
            .or_insert(0.0);
        *bucket_loss += loss;
        if *bucket_loss >= policy.max_bucket_realized_loss_usd {
            events.push(LiveRiskEvent::BucketLossLimitHit {
                bucket: close.bucket.clone(),
            });
        }
    }
    if effective_daily_loss_usd(state, close.today_day_index) >= policy.daily_loss_limit_usd {
        events.push(LiveRiskEvent::DailyLossLimitHit);
    }
    if !state.halted && state.loss_vs_baseline_usd() >= policy.total_loss_limit_usd {
        state.halted = true;
        state.halt_reason = Some(LiveRiskHaltReason::TotalLossLimit);
        state.halted_at_day = Some(close.today_day_index);
        events.push(LiveRiskEvent::TotalLossHalt);
    }
    Ok(events)
}

/// Receipt for a re-arm: what the operator accepted, and the new baseline.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveRearmReceipt {
    pub operator: String,
    pub reason: String,
    pub realized_net_pnl_usd_at_rearm: f64,
    pub new_loss_baseline_usd: f64,
}

/// Clear the total-loss halt. Only this function clears it, only with an
/// operator and a recorded reason, and only while halted.
///
/// Re-arming re-baselines every loss limit at the realized loss to date:
/// the operator accepts the loss so far and risks at most one more total
/// limit from the new baseline. It also resets the daily PnL and the
/// per-bucket loss tallies. It never resets the cumulative realized PnL,
/// which stays on the record.
pub fn rearm(
    state: &mut LiveRiskState,
    today_day_index: u64,
    operator: &str,
    reason: &str,
) -> Result<LiveRearmReceipt, &'static str> {
    validate_operator_reason(operator, reason)?;
    if !state.halted || state.halt_reason != Some(LiveRiskHaltReason::TotalLossLimit) {
        return Err("live_risk_not_halted");
    }
    if today_day_index < state.day_index {
        return Err("live_risk_calibration_day_invalid");
    }
    let receipt = LiveRearmReceipt {
        operator: operator.to_string(),
        reason: reason.to_string(),
        realized_net_pnl_usd_at_rearm: state.realized_net_pnl_usd,
        new_loss_baseline_usd: state.realized_net_pnl_usd,
    };
    state.loss_baseline_usd = state.realized_net_pnl_usd;
    state.realized_net_pnl_usd_today = 0.0;
    state.day_index = today_day_index;
    state.bucket_realized_loss_usd.clear();
    state.halted = false;
    state.halt_reason = None;
    state.halted_at_day = None;
    Ok(receipt)
}

/// Point-in-time view of the risk budget, for preflight reports and the
/// operator console. All remaining budgets are >= 0.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveRiskStatus {
    pub halted: bool,
    pub halt_reason: Option<LiveRiskHaltReason>,
    pub calibration_days_remaining: u64,
    pub remaining_daily_loss_budget_usd: f64,
    pub remaining_total_loss_budget_usd: f64,
    pub open_positions: usize,
    pub open_exposure_usd: f64,
    pub realized_net_pnl_usd: f64,
    pub closed_trades: u64,
}

pub fn status(
    policy: &LiveCalibrationRiskPolicy,
    state: &LiveRiskState,
    today_day_index: u64,
) -> LiveRiskStatus {
    let days_remaining = if today_day_index < state.calibration_started_day {
        policy.calibration_window_days
    } else {
        policy
            .calibration_window_days
            .saturating_sub(today_day_index - state.calibration_started_day)
    };
    LiveRiskStatus {
        halted: state.halted,
        halt_reason: state.halt_reason,
        calibration_days_remaining: days_remaining,
        remaining_daily_loss_budget_usd: (policy.daily_loss_limit_usd
            - effective_daily_loss_usd(state, today_day_index))
        .max(0.0),
        remaining_total_loss_budget_usd: (policy.total_loss_limit_usd
            - state.loss_vs_baseline_usd())
        .max(0.0),
        open_positions: state.open_positions,
        open_exposure_usd: state.open_exposure_usd,
        realized_net_pnl_usd: state.realized_net_pnl_usd,
        closed_trades: state.closed_trades,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY0: u64 = 20_000; // an arbitrary UTC day index, the calibration start

    fn policy_100() -> LiveCalibrationRiskPolicy {
        LiveCalibrationRiskPolicy::default()
    }

    fn state() -> LiveRiskState {
        LiveRiskState::new(DAY0)
    }

    fn entry(notional: f64, bucket: &str, day: u64) -> LiveEntryRequest {
        LiveEntryRequest {
            notional_usd: notional,
            bucket: bucket.to_string(),
            today_day_index: day,
            armed: true,
        }
    }

    fn close(notional: f64, pnl: f64, bucket: &str, day: u64) -> LiveClose {
        LiveClose {
            notional_usd: notional,
            realized_net_pnl_usd: pnl,
            bucket: bucket.to_string(),
            today_day_index: day,
        }
    }

    #[test]
    fn default_policy_is_the_approved_numbers_table() {
        let p = policy_100();
        assert_eq!(p.initial_capital_usd, 100.0);
        assert_eq!(p.max_trade_notional_usd, 10.0);
        assert_eq!(p.max_open_positions, 1);
        assert_eq!(p.max_aggregate_exposure_usd, 10.0);
        assert_eq!(p.max_bucket_open_exposure_usd, 10.0);
        assert_eq!(p.max_bucket_realized_loss_usd, 20.0);
        assert_eq!(p.daily_loss_limit_usd, 10.0);
        assert_eq!(p.total_loss_limit_usd, 50.0);
        assert_eq!(p.calibration_window_days, 60);
    }

    #[test]
    fn fifty_dollar_capital_scales_every_limit() {
        let p = LiveCalibrationRiskPolicy::for_capital(50.0).unwrap();
        assert_eq!(p.max_trade_notional_usd, 5.0);
        assert_eq!(p.daily_loss_limit_usd, 5.0);
        assert_eq!(p.total_loss_limit_usd, 25.0);
        assert_eq!(p.max_bucket_realized_loss_usd, 10.0);
    }

    #[test]
    fn capital_outside_fifty_to_one_hundred_is_rejected_not_clamped() {
        assert_eq!(
            LiveCalibrationRiskPolicy::for_capital(49.99).unwrap_err(),
            "live_risk_capital_outside_calibration_range"
        );
        assert_eq!(
            LiveCalibrationRiskPolicy::for_capital(100.01).unwrap_err(),
            "live_risk_capital_outside_calibration_range"
        );
        assert_eq!(
            LiveCalibrationRiskPolicy::for_capital(f64::NAN).unwrap_err(),
            "live_risk_capital_not_finite"
        );
        assert_eq!(
            LiveCalibrationRiskPolicy::for_capital(0.0).unwrap_err(),
            "live_risk_capital_outside_calibration_range"
        );
    }

    #[test]
    fn incoherent_policy_is_rejected() {
        let mut p = policy_100();
        p.daily_loss_limit_usd = 60.0; // daily above total
        assert_eq!(
            p.validate().unwrap_err(),
            "live_risk_policy_not_approved_fractions"
        );
        let mut p = policy_100();
        p.max_trade_notional_usd = 11.0; // trade above aggregate
        assert_eq!(
            p.validate().unwrap_err(),
            "live_risk_policy_not_approved_fractions"
        );
        let mut p = policy_100();
        p.total_loss_limit_usd = f64::NAN;
        assert_eq!(p.validate().unwrap_err(), "live_risk_policy_amount_invalid");
    }

    #[test]
    fn tampered_fractions_positions_and_window_are_rejected() {
        let mut p = policy_100();
        p.max_open_positions = 5;
        assert_eq!(
            p.validate().unwrap_err(),
            "live_risk_policy_max_open_positions_invalid"
        );
        let mut p = policy_100();
        p.calibration_window_days = 90;
        assert_eq!(p.validate().unwrap_err(), "live_risk_policy_window_invalid");
        let mut p = policy_100();
        p.initial_capital_usd = 1_000.0;
        assert_eq!(
            p.validate().unwrap_err(),
            "live_risk_policy_capital_outside_calibration_range"
        );
        // Any single limit off its approved fraction refuses.
        let mut p = policy_100();
        p.max_bucket_realized_loss_usd = 19.99;
        assert_eq!(
            p.validate().unwrap_err(),
            "live_risk_policy_not_approved_fractions"
        );
    }

    #[test]
    fn fresh_state_allows_a_full_size_trade() {
        let p = policy_100();
        let s = state();
        assert!(check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0)).is_ok());
        assert!(check_entry(&p, &s, &entry(10.01, "regime=2/setup=5", DAY0)).is_err());
    }

    #[test]
    fn disarmed_state_rejects_every_entry() {
        let p = policy_100();
        let s = state();
        let req = LiveEntryRequest {
            armed: false,
            ..entry(10.0, "regime=2/setup=5", DAY0)
        };
        assert_eq!(
            check_entry(&p, &s, &req).unwrap_err(),
            LiveRiskRejection::NotArmed
        );
    }

    #[test]
    fn invalid_notionals_and_buckets_are_rejected() {
        let p = policy_100();
        let s = state();
        for bad in [0.0, -5.0, f64::NAN, f64::INFINITY] {
            assert_eq!(
                check_entry(&p, &s, &entry(bad, "regime=2/setup=5", DAY0)).unwrap_err(),
                LiveRiskRejection::InvalidNotional
            );
        }
        for bad_bucket in ["", "has space", "has\nnewline", "x".repeat(129).as_str()] {
            assert_eq!(
                check_entry(&p, &s, &entry(10.0, bad_bucket, DAY0)).unwrap_err(),
                LiveRiskRejection::InvalidBucket
            );
        }
    }

    #[test]
    fn second_open_position_is_blocked() {
        let p = policy_100();
        let mut s = state();
        apply_open(&p, &mut s, &entry(10.0, "regime=2/setup=5", DAY0)).unwrap();
        assert_eq!(s.open_positions, 1);
        assert_eq!(s.open_exposure_usd, 10.0);
        assert_eq!(
            check_entry(&p, &s, &entry(5.0, "regime=1/setup=1", DAY0)).unwrap_err(),
            LiveRiskRejection::MaxOpenPositions
        );
    }

    #[test]
    fn one_rug_trips_the_daily_limit_until_next_day() {
        let p = policy_100();
        let mut s = state();
        apply_open(&p, &mut s, &entry(10.0, "regime=2/setup=5", DAY0)).unwrap();
        let events =
            apply_close(&p, &mut s, &close(10.0, -10.0, "regime=2/setup=5", DAY0)).unwrap();
        assert!(events.contains(&LiveRiskEvent::DailyLossLimitHit));
        assert!(!s.halted);
        assert_eq!(
            check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0)).unwrap_err(),
            LiveRiskRejection::DailyLossLimit
        );
        // Next UTC day the daily block clears on its own; the loss is kept.
        assert!(check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 1)).is_ok());
        assert_eq!(s.realized_net_pnl_usd, -10.0);
    }

    #[test]
    fn five_max_loss_days_trip_the_total_loss_halt() {
        let p = policy_100();
        let mut s = state();
        // A different bucket each day: the $20 per-bucket cap would bind
        // first if one bucket kept losing, and this test is about the $50
        // total cap across buckets.
        for day in 0..5 {
            let bucket = format!("regime=2/setup={day}");
            apply_open(&p, &mut s, &entry(10.0, &bucket, DAY0 + day)).unwrap();
            let events = apply_close(&p, &mut s, &close(10.0, -10.0, &bucket, DAY0 + day)).unwrap();
            if day < 4 {
                assert!(!events.contains(&LiveRiskEvent::TotalLossHalt), "day {day}");
                assert!(!s.halted);
            } else {
                assert!(events.contains(&LiveRiskEvent::TotalLossHalt));
                assert!(s.halted);
                assert_eq!(s.halt_reason, Some(LiveRiskHaltReason::TotalLossLimit));
            }
        }
        // The latch survives day rollovers: still halted the next day.
        assert_eq!(
            check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 5)).unwrap_err(),
            LiveRiskRejection::HaltedTotalLoss
        );
        assert_eq!(
            check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 30)).unwrap_err(),
            LiveRiskRejection::HaltedTotalLoss
        );
    }

    #[test]
    fn bucket_loss_block_is_scoped_to_that_bucket() {
        let p = policy_100();
        let mut s = state();
        for day in 0..2 {
            apply_open(&p, &mut s, &entry(10.0, "regime=2/setup=5", DAY0 + day)).unwrap();
            apply_close(
                &p,
                &mut s,
                &close(10.0, -10.0, "regime=2/setup=5", DAY0 + day),
            )
            .unwrap();
        }
        assert_eq!(s.bucket_realized_loss_usd["regime=2/setup=5"], 20.0);
        assert_eq!(
            check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 2)).unwrap_err(),
            LiveRiskRejection::BucketRealizedLoss
        );
        // Another bucket is unaffected and may still trade.
        assert!(check_entry(&p, &s, &entry(10.0, "regime=1/setup=1", DAY0 + 2)).is_ok());
    }

    #[test]
    fn bucket_wins_do_not_erase_bucket_losses() {
        let p = policy_100();
        let mut s = state();
        apply_open(&p, &mut s, &entry(10.0, "regime=2/setup=5", DAY0)).unwrap();
        apply_close(&p, &mut s, &close(10.0, -10.0, "regime=2/setup=5", DAY0)).unwrap();
        apply_open(&p, &mut s, &entry(10.0, "regime=2/setup=5", DAY0 + 1)).unwrap();
        apply_close(&p, &mut s, &close(10.0, 30.0, "regime=2/setup=5", DAY0 + 1)).unwrap();
        // Net bucket PnL is +$20, but the $10 of realized losses stays tallied.
        assert_eq!(s.bucket_realized_loss_usd["regime=2/setup=5"], 10.0);
        apply_open(&p, &mut s, &entry(10.0, "regime=2/setup=5", DAY0 + 2)).unwrap();
        apply_close(
            &p,
            &mut s,
            &close(10.0, -10.0, "regime=2/setup=5", DAY0 + 2),
        )
        .unwrap();
        assert_eq!(
            check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 3)).unwrap_err(),
            LiveRiskRejection::BucketRealizedLoss
        );
    }

    #[test]
    fn calibration_window_expires_after_sixty_days() {
        let p = policy_100();
        let s = state();
        assert!(check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 59)).is_ok());
        assert_eq!(
            check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 60)).unwrap_err(),
            LiveRiskRejection::CalibrationWindowExpired
        );
    }

    #[test]
    fn rearm_requires_a_halt_operator_and_reason() {
        let mut s = state();
        // Not halted: nothing to re-arm.
        assert_eq!(
            rearm(&mut s, DAY0, "operator", "reviewed losses, resume").unwrap_err(),
            "live_risk_not_halted"
        );
        s.halted = true;
        s.halt_reason = Some(LiveRiskHaltReason::TotalLossLimit);
        s.realized_net_pnl_usd = -50.0;
        s.loss_baseline_usd = 0.0;
        assert_eq!(
            rearm(&mut s, DAY0, "operator", "short").unwrap_err(),
            "live_risk_rearm_reason_required"
        );
        assert_eq!(
            rearm(&mut s, DAY0, "", "reviewed losses, resume").unwrap_err(),
            "live_risk_operator_invalid"
        );
        assert!(s.halted, "failed re-arm attempts must not clear the latch");
    }

    #[test]
    fn rearm_rebaselines_but_never_forgives_the_loss() {
        let p = policy_100();
        let mut s = state();
        for day in 0..5 {
            let bucket = format!("regime=2/setup={day}");
            apply_open(&p, &mut s, &entry(10.0, &bucket, DAY0 + day)).unwrap();
            apply_close(&p, &mut s, &close(10.0, -10.0, &bucket, DAY0 + day)).unwrap();
        }
        assert!(s.halted);
        let receipt = rearm(
            &mut s,
            DAY0 + 5,
            "operator",
            "reviewed: halt tripped on five rugs, resume",
        )
        .unwrap();
        assert_eq!(receipt.realized_net_pnl_usd_at_rearm, -50.0);
        assert_eq!(receipt.new_loss_baseline_usd, -50.0);
        assert!(!s.halted);
        assert_eq!(s.loss_baseline_usd, -50.0);
        assert_eq!(s.realized_net_pnl_usd, -50.0, "cumulative PnL is kept");
        assert!(
            s.bucket_realized_loss_usd.is_empty(),
            "bucket tallies reset"
        );
        // The next $50 of losses from the new baseline halts again.
        assert!(check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 + 5)).is_ok());
        for day in 5..10 {
            let bucket = format!("regime=3/setup={day}");
            apply_open(&p, &mut s, &entry(10.0, &bucket, DAY0 + day)).unwrap();
            apply_close(&p, &mut s, &close(10.0, -10.0, &bucket, DAY0 + day)).unwrap();
        }
        assert!(s.halted);
        assert_eq!(s.realized_net_pnl_usd, -100.0);
    }

    #[test]
    fn close_without_an_open_position_is_rejected() {
        let p = policy_100();
        let mut s = state();
        assert_eq!(
            apply_close(&p, &mut s, &close(10.0, -1.0, "regime=2/setup=5", DAY0)).unwrap_err(),
            "live_risk_no_open_position"
        );
    }

    #[test]
    fn close_above_recorded_exposure_is_rejected() {
        let p = policy_100();
        let mut s = state();
        apply_open(&p, &mut s, &entry(5.0, "regime=2/setup=5", DAY0)).unwrap();
        assert_eq!(
            apply_close(&p, &mut s, &close(10.0, -1.0, "regime=2/setup=5", DAY0)).unwrap_err(),
            "live_risk_close_exceeds_open_exposure"
        );
        // The refused close changed nothing.
        assert_eq!(s.open_positions, 1);
        assert_eq!(s.open_exposure_usd, 5.0);
    }

    #[test]
    fn status_reports_the_remaining_budgets() {
        let p = policy_100();
        let mut s = state();
        apply_open(&p, &mut s, &entry(10.0, "regime=2/setup=5", DAY0)).unwrap();
        apply_close(&p, &mut s, &close(10.0, -4.0, "regime=2/setup=5", DAY0)).unwrap();
        let st = status(&p, &s, DAY0);
        assert!(!st.halted);
        assert_eq!(st.calibration_days_remaining, 60);
        assert_eq!(st.remaining_daily_loss_budget_usd, 6.0);
        assert_eq!(st.remaining_total_loss_budget_usd, 46.0);
        assert_eq!(st.open_positions, 0);
        assert_eq!(st.realized_net_pnl_usd, -4.0);
        assert_eq!(st.closed_trades, 1);
    }

    #[test]
    fn day_before_calibration_start_is_invalid() {
        let p = policy_100();
        let s = state();
        assert_eq!(
            check_entry(&p, &s, &entry(10.0, "regime=2/setup=5", DAY0 - 1)).unwrap_err(),
            LiveRiskRejection::CalibrationDayInvalid
        );
    }
}
