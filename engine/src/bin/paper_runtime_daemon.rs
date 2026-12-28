//! Persistent PAPER supervisor. Startup restores positions and reconciled closed-trade
//! learning before readiness. Quote-only candidates may enter only through the separately
//! stressed conservative PAPER model; LIVE authorization remains unavailable.
use pumppilot_engine::paper_execution::{
    adaptive_entry_freeze_command, PaperBook, PaperOpenRequest, PaperCloseRequest, PaperExitReason,
    ENTRY_FREEZE_STALE,
};
use pumppilot_engine::paper_ledger_client::PaperLedgerClient;
use pumppilot_engine::curve_mirror::{CurveEvent, CurveMirror};
use pumppilot_engine::pump_trade_event::PumpTradeEvent;
use pumppilot_engine::collector_strategy_input::{adapt_collector_strategy_input, adapt_collector_strategy_input_with_max_age, decode_collector_strategy_input_json, CollectorAdapterError, MAX_LOCALNET_INTENT_ENVELOPE_AGE_MS};
use pumppilot_engine::adaptive::{MarketRegime, PositionAction, RegimeObservation};
use pumppilot_engine::paper_snapshot::{MarketContextSnapshot, OhlcvHistory, QuantResearchEvidence, assess_jupiter_round_trip_quote, assess_jupiter_round_trip_quote_model, assess_pumpswap_round_trip_quote_model, jupiter_round_trip_cost_fraction, paper_exit_quote_fee_fraction, paper_exit_quote_model_eligible, paper_round_trip_cost_admits_entry, paper_round_trip_cost_is_admissible, pumpswap_round_trip_cost_components, PumpswapRoundTripQuote, MAX_PUMPSWAP_ROUTE_QUOTE_AGE_MS};
use pumppilot_engine::indicator_intelligence::{analyze as analyze_indicators, IndicatorAlignment};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, UdpSocket};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::Instant;
use pumppilot_engine::strategy_runtime::{diagnose_onchain_flow_gate, AdaptiveNetEdgeRuntime, OnchainFlowEvidence};
use pumppilot_engine::edge_optimizer::SetupKey;
use pumppilot_engine::cost_model::{calibrate_exit_reliability, expected_net_outcome, ExitOutcomeEstimate};
use pumppilot_engine::decision_funnel::{DecisionFunnel, FunnelStage};
use pumppilot_engine::latency::{PipelineLatency, Stage as LatencyStage};
use pumppilot_engine::strategy::{diagnose_entry_gates, CurveMirrorObservation, EntryAction, GateState};
use std::env;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(target_os = "linux")]
#[repr(C)]
struct LinuxTimespec {
    tv_sec: i64,
    tv_nsec: i64,
}

#[cfg(target_os = "linux")]
extern "C" {
    fn clock_gettime(clock_id: i32, tp: *mut LinuxTimespec) -> i32;
}

#[cfg(target_os = "linux")]
fn monotonic_clock_now_ns() -> Option<u64> {
    let mut value = LinuxTimespec { tv_sec: 0, tv_nsec: 0 };
    // CLOCK_MONOTONIC is shared by processes in the same Linux time namespace.
    let result = unsafe { clock_gettime(1, &mut value) };
    if result != 0 || value.tv_sec < 0 || !(0..1_000_000_000).contains(&value.tv_nsec) {
        return None;
    }
    (value.tv_sec as u64).checked_mul(1_000_000_000)?
        .checked_add(value.tv_nsec as u64)
}

#[cfg(not(target_os = "linux"))]
fn monotonic_clock_now_ns() -> Option<u64> {
    None
}

fn host_boot_id() -> Option<String> {
    static HOST_BOOT_ID: OnceLock<Option<String>> = OnceLock::new();
    HOST_BOOT_ID.get_or_init(|| {
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    }).clone()
}

fn host_time_namespace_id() -> Option<String> {
    static TIME_NAMESPACE_ID: OnceLock<Option<String>> = OnceLock::new();
    TIME_NAMESPACE_ID.get_or_init(|| {
        std::fs::read_link("/proc/self/ns/time")
            .ok()
            .map(|value| value.to_string_lossy().into_owned())
            .filter(|value| !value.is_empty())
    }).clone()
}

fn monotonic_clock_alignment_status(
    collector_boot_id: Option<&str>,
    collector_namespace_id: Option<&str>,
    rust_boot_id: Option<&str>,
    rust_namespace_id: Option<&str>,
) -> &'static str {
    match (collector_boot_id, collector_namespace_id, rust_boot_id, rust_namespace_id) {
        (Some(cb), Some(cn), Some(rb), Some(rn)) if cb == rb && cn == rn =>
            "same_boot_and_time_namespace",
        (Some(cb), Some(_), Some(rb), Some(_)) if cb != rb => "boot_id_mismatch",
        (Some(_), Some(cn), Some(_), Some(rn)) if cn != rn => "time_namespace_mismatch",
        _ => "clock_alignment_unknown",
    }
}

fn required(name: &str) -> Result<String, String> {
    env::var(name).map_err(|_| format!("missing_required_env:{name}"))
}

fn exact_token_amount_raw(token_quantity: f64, decimals: u8) -> Result<u128, String> {
    if !token_quantity.is_finite() || token_quantity <= 0.0 || decimals > 18 {
        return Err("invalid_position_token_quantity".into());
    }
    let raw = token_quantity * 10_f64.powi(decimals as i32);
    // f64 cannot represent every integer above 2^53. Refuse ambiguous raw quantities.
    if !raw.is_finite() || raw <= 0.0 || raw > 9_007_199_254_740_991.0 {
        return Err("position_token_quantity_exceeds_exact_float_range".into());
    }
    let rounded = raw.round();
    if (raw - rounded).abs() > 0.25 {
        return Err("position_token_quantity_not_exact_at_mint_decimals".into());
    }
    Ok(rounded as u128)
}

fn adaptive_setup_bucket(candles: &[pumppilot_engine::market::Candle]) -> u16 {
    match pumppilot_engine::market::detect_pattern(candles, 20) {
        pumppilot_engine::market::Pattern::BullishBreakout => 1,
        pumppilot_engine::market::Pattern::BearishBreakdown => 2,
        pumppilot_engine::market::Pattern::BullishPullback => 3,
        pumppilot_engine::market::Pattern::BearishPullback => 4,
        pumppilot_engine::market::Pattern::Range => 5,
        pumppilot_engine::market::Pattern::InsufficientData
        | pumppilot_engine::market::Pattern::InvalidData => 0,
    }
}

fn quote_age_with_elapsed_ms(age_ms: u64, received_at: Instant) -> u64 {
    age_ms.saturating_add(received_at.elapsed().as_millis().min(u64::MAX as u128) as u64)
}

fn json_string_literal(value: &str) -> String {
    let mut out = String::from("\"");
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            character if character.is_control() => out.push_str(&format!("\\u{:04x}", character as u32)),
            character => out.push(character),
        }
    }
    out.push('"');
    out
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

/// Container-local liveness file for the compose healthcheck
/// (2026-12-23): the runtime image has no python/curl, so the daemon
/// touches this file at startup, on every supervisor-loop turn and
/// after each cycle/wakeup; the healthcheck only stats its mtime.
/// Best-effort observability: a failed touch never blocks trading
/// logic, and an empty env value disables it. The durable heartbeat
/// in PostgreSQL remains the authoritative health record.
const RUNTIME_HEARTBEAT_FILE_DEFAULT: &str = "/tmp/paper-runtime-heartbeat";

fn touch_runtime_heartbeat_file() {
    let path = env::var("PAPER_RUNTIME_HEARTBEAT_FILE")
        .unwrap_or_else(|_| RUNTIME_HEARTBEAT_FILE_DEFAULT.to_string());
    if path.is_empty() {
        return;
    }
    if let Err(error) = std::fs::write(&path, now_ms().to_string()) {
        eprintln!("paper_runtime_heartbeat_file_degraded={}", error.kind());
    }
}

/// Record one supervisor cycle's stage timings into the cumulative latency
/// histograms. Observability only: the recorded values are the same
/// `*_ms` figures the cycle log already prints, and nothing here feeds a
/// decision, a gate, or entry/exit authorization.
fn record_cycle_latency(
    latency: &PipelineLatency,
    reconcile_ms: u128,
    market_context_fetch_ms: u128,
    exit_quote_fetch_ms: u128,
    position_processing_ms: u128,
    cycle_ms: u128,
) {
    latency.record_ms(LatencyStage::Reconcile, reconcile_ms);
    latency.record_ms(LatencyStage::MarketContextFetch, market_context_fetch_ms);
    latency.record_ms(LatencyStage::ExitQuoteFetch, exit_quote_fetch_ms);
    latency.record_ms(LatencyStage::PositionProcessing, position_processing_ms);
    latency.record_ms(LatencyStage::Cycle, cycle_ms);
}

/// Cumulative per-stage p50/p95/p99/max report for the cycle log. Separate
/// line so existing cycle-log consumers keep their exact field set.
fn cycle_latency_log_line(cycles: u64, latency: &PipelineLatency) -> String {
    format!(
        "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"cycle_latency_histograms\",\"cycle\":{},\"observability_only\":true,\"report\":{}}}",
        cycles,
        latency.report_json()
    )
}

fn runtime_observation_health<'a>(
    candidate_observations: usize,
    candidate_error: Option<&'a str>,
    local_roundtrip_error: Option<&'a str>,
    new_entries_frozen: bool,
    strategy_paused: bool,
) -> (&'static str, Option<&'a str>) {
    if new_entries_frozen {
        ("degraded", Some("paper_account_entries_frozen"))
    } else if strategy_paused {
        ("degraded", Some("paper_strategy_paused"))
    } else if let Some(error) = candidate_error.or(local_roundtrip_error) {
        ("degraded", Some(error))
    } else if candidate_observations == 0 {
        // A healthy process with no fresh candidates is not a healthy market-data pipeline.
        // Keep managing existing positions, but expose the missing intake as degraded.
        ("degraded", Some("no_fresh_candidate_observations"))
    } else {
        ("healthy", None)
    }
}

/// The startup heartbeat must not claim `ready` while the restored
/// account is frozen or the strategy is paused: a frozen account cannot
/// take new entries, so the runtime starts degraded, not ready. The
/// same holds for the learning-calibration gate, evaluated just before
/// this heartbeat: a runtime that has not yet established calibration
/// must not announce `ready` on its first heartbeat, even though the
/// first cycle heartbeat would correct it a moment later.
fn startup_heartbeat_status(
    new_entries_frozen: bool, strategy_paused: bool, calibration_ready: bool,
) -> (&'static str, Option<&'static str>) {
    if new_entries_frozen {
        ("degraded", Some("paper_account_entries_frozen_at_startup"))
    } else if strategy_paused {
        ("degraded", Some("paper_strategy_paused_at_startup"))
    } else if !calibration_ready {
        ("degraded", Some("learning_calibration_not_ready_at_startup"))
    } else {
        ("ready", None)
    }
}

fn safe_heartbeat_error(value: &str) -> String {
    // Preserve only stable, non-sensitive failure classes from the internal API response.
    // The full response can contain implementation details and must never enter telemetry.
    let code = if value.contains("strategy_observation_idempotency_conflict") {
        "candidate_observation_idempotency_conflict"
    } else if value.contains("invalid_strategy_observation_fields") {
        "candidate_observation_http_400_fields"
    } else if value.contains("invalid internal paper JSON") {
        "candidate_observation_http_400_json"
    } else if value.contains("sensitive_evidence_field_rejected") {
        "candidate_observation_http_400_sensitive"
    } else if value.contains("strategy_observation_evidence_too_large") {
        "candidate_observation_http_400_too_large"
    } else if value.contains("invalid_strategy_observation_types") {
        "candidate_observation_http_400_types"
    } else if value.contains("invalid_strategy_decision_shape") {
        "candidate_observation_http_400_decision_shape"
    } else if value.contains("invalid_strategy_decision") {
        "candidate_observation_http_400_decision"
    } else if value.contains("invalid_internal_strategy_observation") {
        "candidate_observation_http_400_invalid"
    } else if value.contains("HTTP 400") {
        "candidate_observation_http_400"
    } else if value.contains("HTTP 404") {
        "candidate_observation_http_404"
    } else if value.contains("HTTP 409") {
        "candidate_observation_http_409"
    } else if value.contains("HTTP 429") {
        "candidate_observation_http_429"
    } else if value.contains("HTTP 500") || value.contains("HTTP 502") || value.contains("HTTP 503") {
        "candidate_observation_api_unavailable"
    } else if value.contains("exceeds bounds") {
        "candidate_evidence_too_large"
    } else if value.contains("invalid strategy observation payload") {
        "candidate_observation_payload_invalid"
    } else if value.contains("internal runtime DNS") {
        "candidate_api_dns_failure"
    } else if value.contains("internal runtime connect") {
        "candidate_api_connect_failure"
    } else if value.contains("internal runtime read timeout") {
        "candidate_api_read_timeout"
    } else if value.contains("internal runtime write") {
        "candidate_api_write_failure"
    } else if value.contains("internal runtime read:") {
        "candidate_api_read_failure"
    } else if value.contains("internal runtime response too large") {
        "candidate_api_response_too_large"
    } else if value.contains("malformed internal HTTP response") {
        "candidate_api_malformed_response"
    } else if value.contains("invalid internal HTTP headers") {
        "candidate_api_invalid_headers"
    } else if value.contains("missing internal HTTP status") {
        "candidate_api_missing_status"
    } else if value.contains("invalid internal response length") {
        "candidate_api_invalid_content_length"
    } else if value.contains("truncated internal HTTP response") {
        "candidate_api_truncated_response"
    } else if value.contains("internal response is not UTF-8") {
        "candidate_api_invalid_utf8"
    } else {
        value.split(':').next().unwrap_or("runtime_degraded")
    };
    let sanitized = code.chars().take(96)
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
        .collect::<String>();
    if sanitized.is_empty() { "runtime_degraded".into() } else { sanitized }
}

/// Internal endpoint behind the periodic learning-calibration read
/// (`GET /internal/v1/runtime/calibration`). The failure log line names it
/// explicitly: the sanitized error class alone (`candidate_api_read_failure`)
/// was previously misread as a learner-history (edge-history) refresh failure,
/// which is a different call that never failed on the VPS.
const LEARNING_CALIBRATION_ENDPOINT: &str = "/internal/v1/runtime/calibration";

fn calibration_refresh_failure_log(error: &str) -> String {
    format!(
        "paper_runtime_learning_calibration_refresh_failed={};endpoint={}",
        safe_heartbeat_error(error),
        LEARNING_CALIBRATION_ENDPOINT,
    )
}

/// Evaluate the runtime learning-calibration gate and return
/// (ready, error). Calibration is a gate with consequences, not a log
/// line: while it is not ready, the daemon observes only and evaluates
/// no PAPER entry, and the cycle heartbeat is degraded. A failed
/// refresh fails closed (not ready): the daemon must not assume
/// calibration from a stale read. The bounded client timeout (P2-3)
/// keeps this read from racing the 60 s refresh cadence.
/// Result of the periodic learning-calibration read: the feed/provider
/// health gate (`ready`) and the PAPER calibration-mode flag from the
/// same payload. The mode never bypasses `ready` — it only excuses an
/// uncalibrated edge once the feed/provider gate passes. A failed or
/// unreadable read reports the mode as disabled (fail-closed).
#[derive(Debug, PartialEq)]
struct LearningCalibrationEvaluation {
    ready: bool,
    calibration_mode_enabled: bool,
    /// Bootstrap lane state (P3) from the same payload: the ledger's
    /// `lane_open` verdict (mode enabled, calibration active, no kill
    /// criterion reached) ANDed with the calibration flag read here.
    /// Any missing or unreadable field reads as closed (fail-closed);
    /// with the lane closed the daemon behaves exactly as before.
    bootstrap_lane_open: bool,
    error: Option<String>,
}

fn evaluate_learning_calibration(client: &PaperLedgerClient) -> LearningCalibrationEvaluation {
    match client.runtime_calibration_status() {
        Ok(status) => {
            let ready = json_field(&status, "ready") == Some("true");
            let remaining = json_field(&status, "remaining_seconds").unwrap_or("unknown");
            let calibration_mode = json_raw_value(&status, "calibration_mode");
            let calibration_mode_enabled = calibration_mode
                .and_then(|mode| json_field(mode, "enabled"))
                == Some("true");
            let bootstrap_lane_open = calibration_mode_enabled
                && calibration_mode
                    .and_then(|mode| json_raw_value(mode, "bootstrap"))
                    .and_then(|bootstrap| json_field(bootstrap, "lane_open"))
                    == Some("true");
            let blocking = json_raw_value(&status, "blocking_reasons")
                .unwrap_or("[]");
            println!(
                "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"learning_calibration_evaluated\",\"ready\":{},\"calibration_mode_enabled\":{},\"bootstrap_lane_open\":{},\"remaining_seconds\":\"{}\",\"blocking_reasons\":{}}}",
                ready, calibration_mode_enabled, bootstrap_lane_open, remaining, blocking,
            );
            LearningCalibrationEvaluation {
                ready,
                calibration_mode_enabled,
                bootstrap_lane_open,
                error: if ready { None } else { Some("learning_calibration_not_ready".to_string()) },
            }
        }
        Err(error) => {
            eprintln!("{}", calibration_refresh_failure_log(&error.to_string()));
            LearningCalibrationEvaluation {
                ready: false,
                calibration_mode_enabled: false,
                bootstrap_lane_open: false,
                error: Some("learning_calibration_refresh_failed".to_string()),
            }
        }
    }
}
fn adaptive_learning_refreshed_log(new_closed_outcomes: usize, total_closed_outcomes: usize) -> String {
    format!(
        "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"adaptive_learning_refreshed\",\"new_closed_outcomes\":{},\"total_closed_outcomes\":{},\"entries_frozen_on_error\":false}}",
        new_closed_outcomes, total_closed_outcomes
    )
}

/// Freeze the PAPER account and fail closed when the freeze itself is
/// refused. A `let _ =` here lets the daemon run on as if the account
/// were frozen while the server still allows entries — fail-open if the
/// API is down. The failure is logged loudly and returned, so callers
/// stop the daemon instead of operating unfrozen after an integrity
/// failure. Returns the freeze reason on failure for the caller to
/// combine with the original error.
fn freeze_account_checked(
    client: &PaperLedgerClient, account_id: &str, reason: &str,
) -> Result<(), String> {
    client.freeze_account(account_id, reason).map_err(|error| {
        eprintln!(
            "paper_runtime_freeze_failed reason={} error={}",
            reason, safe_heartbeat_error(&error.to_string())
        );
        format!("paper_freeze_failed:{reason}")
    })
}

/// Consecutive in-cycle learner-refresh failures tolerated before the
/// account is frozen. A single transient blip (a slow edge-history
/// page, pool pressure, a `total` change mid-refresh) must not latch
/// the account frozen until an operator unpauses it; the freeze fires
/// only after sustained failure. The freeze itself is unchanged —
/// checked, never silent — it just stops firing on the first blip.
const LEARNER_REFRESH_FREEZE_AFTER_CONSECUTIVE_FAILURES: u32 = 3;

/// Decide whether the sustained-failure threshold for a checked freeze
/// has been reached. Pure, so the hysteresis boundary is unit-testable
/// without a ledger client.
fn learner_refresh_freeze_due(consecutive_failures: u32) -> bool {
    consecutive_failures >= LEARNER_REFRESH_FREEZE_AFTER_CONSECUTIVE_FAILURES
}

/// Shadow-only state for the educational prior (F2): the cached
/// artifact and the last report actually persisted. Nothing here is
/// read by any decision path; it exists so the combined estimates
/// are computed next to every learner refresh and land on the
/// read-only surface without spamming it.
#[derive(Default)]
struct EdgePriorShadowState {
    artifact: Option<pumppilot_engine::edge_prior::BucketPrior>,
    artifact_fetched_at: Option<Instant>,
    last_posted_fingerprint: Option<String>,
    last_posted_at: Option<Instant>,
}

/// Best-effort educational-prior shadow step (F2, design 2026-12-27).
/// Fetches the active prior artifact on a slow cadence, computes the
/// combined (prior + real) estimates from the learner's current
/// state, and persists them for the read surface when they change.
/// Every failure is a degraded log line: this step can never fail a
/// cycle, freeze an account, or influence an entry — `assess` and
/// `learner_edge_for` do not read the prior (invariant I1).
fn update_edge_prior_shadow(
    client: &PaperLedgerClient,
    account_id: &str,
    runtime: &AdaptiveNetEdgeRuntime,
    state: &mut EdgePriorShadowState,
) {
    const ARTIFACT_TTL: Duration = Duration::from_secs(300);
    const REPOST_TTL: Duration = Duration::from_secs(1800);
    let fetch_due = state.artifact_fetched_at
        .map(|at| at.elapsed() >= ARTIFACT_TTL)
        .unwrap_or(true);
    if fetch_due {
        state.artifact_fetched_at = Some(Instant::now());
        match client.edge_prior_artifact() {
            Ok(body) => {
                // A "none"/invalid document parses as no prior:
                // the shadow simply stays silent (I5).
                state.artifact =
                    pumppilot_engine::edge_prior::BucketPrior::from_json(&body).ok();
            }
            Err(error) => {
                eprintln!(
                    "paper_runtime_edge_prior_artifact_fetch_degraded={}",
                    safe_heartbeat_error(&error.to_string())
                );
            }
        }
    }
    let Some(prior) = &state.artifact else { return; };
    let report = pumppilot_engine::edge_prior::assess_shadow(&runtime.learner, prior, now_ms());
    if report.regime_assessments.is_empty() && report.bucket_assessments.is_empty() {
        return;
    }
    // Change detection ignores the observation timestamp, which moves
    // every cycle by construction.
    let fingerprint = report.to_json(account_id, 0);
    let changed = state.last_posted_fingerprint.as_deref() != Some(fingerprint.as_str());
    let repost_due = state.last_posted_at
        .map(|at| at.elapsed() >= REPOST_TTL)
        .unwrap_or(false);
    if !changed && !repost_due {
        return;
    }
    let body = report.to_json(account_id, now_ms());
    match client.record_edge_prior_shadow(&body) {
        Ok(_) => {
            state.last_posted_fingerprint = Some(fingerprint);
            state.last_posted_at = Some(Instant::now());
            println!(
                "paper_runtime_edge_prior_shadow_recorded status={} regimes={} buckets={}",
                report.prior_status.as_str(),
                report.regime_assessments.len(),
                report.bucket_assessments.len()
            );
        }
        Err(error) => {
            eprintln!(
                "paper_runtime_edge_prior_shadow_persist_degraded={}",
                safe_heartbeat_error(&error.to_string())
            );
        }
    }
}

/// State for the event-driven learning recalibration (2026-12-28):
/// the trigger tracker, restored from the durable record on first
/// use. Nothing here is read by any decision path; the recalibration
/// only computes and records the full learning state every
/// `RECALIBRATION_OUTCOME_INTERVAL` newly sealed outcomes, so the
/// time between "the outcomes exist" and "a full recalibration is
/// on record" stops depending on a candidate reaching the quant
/// stage.
#[derive(Default)]
struct LearningRecalibrationState {
    tracker: pumppilot_engine::learning_recalibration::RecalibrationTracker,
    restored: bool,
}

/// Best-effort accelerated-learning recalibration step. When the
/// sealed-outcome count crosses a new interval multiple since the
/// last recorded recalibration, recompute the full learning state
/// (per-bucket and pooled-regime assessments with the exact live
/// math, plus the walk-forward report the allocator itself would
/// fetch) and persist it as a durable record. Every failure is a
/// degraded log line: this step can never fail a cycle, freeze an
/// account, or influence an entry — no authorization path reads the
/// recalibration record back.
fn update_learning_recalibration(
    client: &PaperLedgerClient,
    account_id: &str,
    runtime: &AdaptiveNetEdgeRuntime,
    state: &mut LearningRecalibrationState,
) {
    use pumppilot_engine::learning_recalibration::{
        parse_latest_recalibration_count, RecalibrationReport, WalkForwardRecalibration,
    };
    if !state.restored {
        // Only a successful fetch + parse restores the tracker: on
        // failure the step retries next cycle instead of assuming
        // "nothing recorded", which could re-fire an interval the
        // ledger already has (the record itself is idempotent, but
        // the trigger should not depend on that to stay correct).
        match client.learning_recalibration_latest(account_id) {
            Ok(body) => match parse_latest_recalibration_count(&body) {
                Ok(latest) => {
                    state.tracker.restore(latest);
                    state.restored = true;
                }
                Err(error) => eprintln!(
                    "paper_runtime_learning_recalibration_restore_degraded={}",
                    safe_heartbeat_error(&error)
                ),
            },
            Err(error) => eprintln!(
                "paper_runtime_learning_recalibration_restore_degraded={}",
                safe_heartbeat_error(&error.to_string())
            ),
        }
        if !state.restored {
            return;
        }
    }
    let current = runtime.learner.recorded_count() as u64;
    if !state.tracker.due(current) {
        return;
    }
    // The walk-forward slice is the gate's own on-demand report,
    // fetched through the same client call the allocator uses. If it
    // is unavailable the recalibration is deferred whole: a partial
    // record would misstate the learning state, and the trigger
    // simply fires again next cycle.
    let evidence = match client.quant_research_evidence(account_id) {
        Ok(evidence) => evidence,
        Err(error) => {
            eprintln!(
                "paper_runtime_learning_recalibration_walk_forward_degraded={}",
                safe_heartbeat_error(&error.to_string())
            );
            return;
        }
    };
    let previous = state.tracker.last_recorded_outcome_count().unwrap_or(0);
    let report = RecalibrationReport::build(
        &runtime.learner,
        WalkForwardRecalibration::from_evidence(&evidence),
        now_ms(),
    );
    let body = report.to_json(account_id, previous);
    match client.record_learning_recalibration(&body) {
        Ok(_) => {
            state.tracker.mark_recorded(report.outcome_count);
            println!(
                "paper_runtime_learning_recalibration_recorded outcome_count={} previous_outcome_count={} buckets={} validated_buckets={} walk_forward_status={} walk_forward_graduated={}",
                report.outcome_count,
                previous,
                report.buckets.len(),
                report.validated_bucket_count(),
                report.walk_forward.status,
                report.walk_forward.graduation_passed,
            );
        }
        Err(error) => eprintln!(
            "paper_runtime_learning_recalibration_persist_degraded={}",
            safe_heartbeat_error(&error.to_string())
        ),
    }
}

/// Handle a failed in-cycle learner refresh with hysteresis: count the
/// failure, freeze (checked, never silent) only once the threshold is
/// reached, and never kill the daemon for the refresh error itself.
/// Returns the updated consecutive-failure count. A refused freeze is
/// a loud error, so the caller stops instead of operating unfrozen
/// after an integrity failure.
fn learner_refresh_failure_checked(
    client: &PaperLedgerClient, account_id: &str,
    consecutive_failures: u32, error: &str,
) -> Result<u32, String> {
    let consecutive_failures = consecutive_failures.saturating_add(1);
    eprintln!(
        "paper_runtime_adaptive_learning_refresh_failed={};consecutive_failures={}",
        error, consecutive_failures
    );
    if learner_refresh_freeze_due(consecutive_failures) {
        freeze_account_checked(client, account_id, "adaptive_learning_history_refresh_failed")
            .map_err(|freeze_error| format!("adaptive_learning_history_refresh_failed:{freeze_error}"))?;
        eprintln!(
            "paper_runtime_adaptive_learning_refresh_freeze_applied;consecutive_failures={}",
            consecutive_failures
        );
    }
    Ok(consecutive_failures)
}


// The collector envelope is retained as audit evidence, but its root-level
// entry_authorization_supported flag is metadata, not a credential. The API's
// recursive secret filter reserves the word "authorization"; rename only this
// audit-copy metadata key while leaving the original envelope untouched for the
// typed StrategyInput decoder.
fn audit_safe_collector_envelope(raw: &str) -> String {
    raw.replace("\"entry_authorization_supported\"", "\"entry_gate_supported\"")
}

/// Startup restores race the api container on every deploy: a connect
/// refusal or 503 while api is still starting used to freeze the
/// account and exit, and compose restart-looped the daemon into the
/// same race (2026-12-19). Transient transport errors retry with
/// bounded exponential backoff; integrity/semantic errors keep the
/// immediate freeze-and-exit path unchanged.
fn startup_error_is_transient(error: &str) -> bool {
    [
        "internal runtime DNS",
        "internal runtime connect",
        "internal runtime read timeout",
        "internal runtime write",
        "internal runtime read:",
        "HTTP 429",
        "HTTP 500",
        "HTTP 502",
        "HTTP 503",
    ]
    .iter()
    .any(|needle| error.contains(needle))
}

const STARTUP_RESTORE_MAX_ATTEMPTS: u32 = 6;

fn startup_retry_delay(attempt: u32) -> Duration {
    Duration::from_secs((1u64 << attempt.min(5)).min(30))
}

fn startup_retry_due(error: &str, attempt: u32) -> bool {
    startup_error_is_transient(error) && attempt + 1 < STARTUP_RESTORE_MAX_ATTEMPTS
}

fn record_startup_failure_heartbeat(
    client: &PaperLedgerClient, account_id: &str, instance_id: &str,
    started_at_ms: u64, reason: &str,
) {
    let safe_error = safe_heartbeat_error(reason);
    if client.record_runtime_heartbeat(
        account_id, instance_id, "degraded", started_at_ms, now_ms(), 0,
        0, 0, 0, 0, 0, 0, 0, Some(&safe_error),
    ).is_err() {
        eprintln!("paper_runtime_startup_degraded_heartbeat_persist_failed");
    }
}


fn record_degraded_heartbeat(
    client: &PaperLedgerClient, account_id: &str, instance_id: &str,
    started_at_ms: u64, cycle: u64, book: &PaperBook,
    runtime: &AdaptiveNetEdgeRuntime, restored: u64,
    candidate_observations: usize, local_roundtrips_imported: usize,
    new_closed_outcomes: u64, directives_persisted: usize, reason: &str,
) {
    // A failed reconcile/market cycle must not leave a stale "healthy" heartbeat.
    // Store only a stable sanitized error class; never forward raw provider/API text.
    let safe_error = safe_heartbeat_error(reason);
    let result = client.record_runtime_heartbeat(
        account_id, instance_id, "degraded", started_at_ms, now_ms(), cycle,
        book.positions().len().min(u32::MAX as usize) as u32,
        restored, runtime.learner.recorded_count() as u64,
        candidate_observations as u64, local_roundtrips_imported as u64,
        new_closed_outcomes, directives_persisted as u64, Some(&safe_error),
    );
    if result.is_err() {
        eprintln!("paper_runtime_degraded_heartbeat_persist_failed");
    }
}


/// Find the start offset of the raw JSON value for a top-level member key.
/// Only keys at depth 1 (direct members of the passed object) match: a
/// plain substring search returns the first occurrence anywhere, so a
/// nested member of the same name shadows the top-level field. That is
/// exactly the candidate-queue shape: `readiness_evidence` (which itself
/// carries `strategy_input_ready` / `entry_authorized`) is emitted before
/// the candidate's own top-level `strategy_input_ready` / `entry_authorized`,
/// so the naive reader judged the nested readiness copy, not the column.
fn json_top_level_value_start(object: &str, key: &str) -> Option<usize> {
    let needle = format!("\"{}\":", key);
    let bytes = object.as_bytes();
    let mut index = 0usize;
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        match byte {
            b'"' => {
                if depth == 1 && object[index..].starts_with(&needle) {
                    return Some(index + needle.len());
                }
                in_string = true;
                index += 1;
            }
            b'{' | b'[' => {
                depth += 1;
                index += 1;
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                index += 1;
            }
            _ => index += 1,
        }
    }
    None
}

fn json_field<'a>(object: &'a str, key: &str) -> Option<&'a str> {
    let start = json_top_level_value_start(object, key)?;
    let tail = object[start..].trim_start();
    if let Some(value) = tail.strip_prefix('"') {
        let end = value.find('"')?;
        Some(&value[..end])
    } else {
        let end = tail.find(|ch: char| ch == ',' || ch == '}' || ch.is_whitespace()).unwrap_or(tail.len());
        if end == 0 { None } else { Some(&tail[..end]) }
    }
}

fn json_raw_value<'a>(object: &'a str, key: &str) -> Option<&'a str> {
    let start = json_top_level_value_start(object, key)?;
    let tail = object[start..].trim_start();
    let offset = object.len() - tail.len();
    let bytes = tail.as_bytes();
    let first = *bytes.first()?;
    let end = match first {
        b'"' => {
            let mut escaped = false;
            let mut found = None;
            for (index, byte) in bytes.iter().enumerate().skip(1) {
                if escaped { escaped = false; continue; }
                if *byte == b'\\' { escaped = true; continue; }
                if *byte == b'"' { found = Some(index + 1); break; }
            }
            found?
        }
        b'{' | b'[' => {
            let mut stack = Vec::new();
            let mut in_string = false;
            let mut escaped = false;
            let mut found = None;
            for (index, byte) in bytes.iter().enumerate() {
                if in_string {
                    if escaped { escaped = false; }
                    else if *byte == b'\\' { escaped = true; }
                    else if *byte == b'"' { in_string = false; }
                    continue;
                }
                match *byte {
                    b'"' => in_string = true,
                    b'{' => stack.push(b'}'),
                    b'[' => stack.push(b']'),
                    b'}' | b']' => {
                        if stack.pop() != Some(*byte) { return None; }
                        if stack.is_empty() { found = Some(index + 1); break; }
                    }
                    _ => {}
                }
            }
            found?
        }
        _ => bytes.iter().position(|b| *b == b',' || *b == b'}')?,
    };
    Some(&object[offset..offset + end])
}

fn json_array_objects(array: &str) -> Result<Vec<&str>, String> {
    let bytes = array.as_bytes();
    if bytes.first() != Some(&b'[') {
        return Err("json_array_expected".into());
    }
    let mut index = 1usize;
    let mut objects = Vec::new();
    while index < bytes.len() {
        match bytes[index] {
            b']' => return Ok(objects),
            b' ' | b'\n' | b'\r' | b'\t' | b',' => index += 1,
            b'{' => {
                let start = index;
                let mut depth = 0usize;
                let mut in_string = false;
                let mut escaped = false;
                while index < bytes.len() {
                    let byte = bytes[index];
                    if in_string {
                        if escaped { escaped = false; }
                        else if byte == b'\\' { escaped = true; }
                        else if byte == b'"' { in_string = false; }
                    } else {
                        match byte {
                            b'"' => in_string = true,
                            b'{' => depth += 1,
                            b'}' => {
                                depth = depth.saturating_sub(1);
                                if depth == 0 {
                                    index += 1;
                                    objects.push(&array[start..index]);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    index += 1;
                }
                if depth != 0 {
                    return Err("json_array_object_unterminated".into());
                }
            }
            _ => return Err("json_array_non_object_item".into()),
        }
    }
    Err("json_array_unterminated".into())
}

fn build_event_receive_to_decision_json(
    event_trace_json: &str,
    rust_boot_id: Option<&str>,
    rust_namespace_id: Option<&str>,
    rust_decision_monotonic_ns: Option<u64>,
) -> String {
    let events = match json_array_objects(event_trace_json) {
        Ok(events) => events,
        Err(_) => return "[]".into(),
    };
    let mut rows = Vec::new();
    for event in events {
        let signature = json_field(event, "signature")
            .filter(|value| value.bytes().all(|byte| byte.is_ascii_alphanumeric()))
            .unwrap_or("");
        let slot = json_field(event, "slot")
            .and_then(|value| value.parse::<u64>().ok())
            .map(|value| value.to_string())
            .unwrap_or_else(|| "null".into());
        let provider_json = json_raw_value(event, "provider_observations").unwrap_or("[]");
        let providers = json_array_objects(provider_json).unwrap_or_default();
        for provider in providers {
            let provider_id = json_field(provider, "provider_id")
                .filter(|value| value.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'
                }))
                .unwrap_or("");
            let receive_ns = json_field(provider, "stream_received_monotonic_ns")
                .and_then(|value| value.parse::<u64>().ok());
            let provider_boot_id = json_field(provider, "host_boot_id")
                .filter(|value| *value != "null" && !value.is_empty());
            let provider_namespace_id = json_field(provider, "time_namespace_id")
                .filter(|value| *value != "null" && !value.is_empty());
            let (elapsed, status) = match (
                rust_boot_id, rust_namespace_id, rust_decision_monotonic_ns,
                provider_boot_id, provider_namespace_id, receive_ns,
            ) {
                (None, _, _, _, _, _) | (_, None, _, _, _, _)
                | (_, _, None, _, _, _) => (None, "decision_clock_unavailable"),
                (_, _, _, None, _, _) | (_, _, _, _, None, _)
                | (_, _, _, _, _, None) => (None, "receive_anchor_missing"),
                (Some(rust_boot), Some(rust_ns), Some(decision_ns),
                 Some(provider_boot), Some(provider_ns), Some(received_ns))
                    if rust_boot != provider_boot => (None, "boot_id_mismatch"),
                (Some(_), Some(rust_ns), Some(_), Some(_), Some(provider_ns), _)
                    if rust_ns != provider_ns => (None, "time_namespace_mismatch"),
                (Some(_), Some(_), Some(decision_ns), Some(_), Some(_), Some(received_ns))
                    if decision_ns < received_ns => (None, "monotonic_order_invalid"),
                (Some(_), Some(_), Some(decision_ns), Some(_), Some(_), Some(received_ns)) =>
                    (Some((decision_ns - received_ns) / 1000), "same_boot_and_time_namespace"),
            };
            let elapsed_json = elapsed.map(|value| value.to_string())
                .unwrap_or_else(|| "null".into());
            rows.push(format!(
                "{{\"signature\":\"{}\",\"slot\":{},\"provider_id\":\"{}\",\"receive_to_decision_us\":{},\"clock_alignment_status\":\"{}\"}}",
                signature, slot, provider_id, elapsed_json, status,
            ));
        }
    }
    format!("[{}]", rows.join(","))
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct PaperRiskBudget {
    equity_sol: f64,
    available_capital_sol: f64,
    max_position_sol: f64,
    requested_quote_sol: f64,
}

/// Derive a conservative PAPER notional ceiling from the reconciled fill ledger.
/// Open positions are charged at remaining cost basis and the reserve is already
/// removed from available capital. Unrealized gains are deliberately not counted:
/// the current recovery snapshot does not provide complete mark-to-market equity.
fn assess_paper_risk_budget(
    snapshot: &str,
    quote_size_lamports: u64,
) -> Result<PaperRiskBudget, &'static str> {
    if json_field(snapshot, "reconciliation") != Some("passed")
        || json_field(snapshot, "source") != Some("postgresql_fill_ledger") {
        return Err("paper_account_snapshot_not_reconciled");
    }
    let account = json_raw_value(snapshot, "account")
        .ok_or("paper_account_snapshot_account_missing")?;
    let risk = json_raw_value(snapshot, "risk")
        .ok_or("paper_account_snapshot_risk_missing")?;
    if json_field(risk, "mark_to_market_available") != Some("false")
        || json_field(risk, "risk_snapshot_completeness") != Some("partial") {
        return Err("paper_equity_basis_not_conservative");
    }
    if json_field(account, "account_mode") != Some("research") {
        return Err("paper_risk_budget_requires_research_account");
    }
    if json_field(account, "paused") != Some("false")
        || json_field(account, "entries_frozen") != Some("false") {
        return Err("paper_account_paused_or_frozen");
    }
    let number = |object: &str, key: &str| {
        json_field(object, key).and_then(|value| value.parse::<f64>().ok())
    };
    let equity = number(risk, "equity_realized_only_sol")
        .ok_or("paper_equity_missing")?;
    let available = number(risk, "estimated_available_capital_sol")
        .ok_or("paper_available_capital_missing")?;
    let exposure = number(risk, "open_cost_basis_exposure_sol")
        .ok_or("paper_open_exposure_missing")?;
    let max_single = number(account, "max_single_position_fraction")
        .ok_or("paper_max_single_fraction_missing")?;
    let max_aggregate = number(account, "max_aggregate_exposure_fraction")
        .ok_or("paper_max_aggregate_fraction_missing")?;
    let risk_fraction = number(account, "risk_fraction")
        .ok_or("paper_risk_fraction_missing")?;
    let stop_distance = number(account, "stop_distance_fraction")
        .ok_or("paper_stop_distance_missing")?;
    let daily_pnl = number(risk, "daily_realized_pnl_24h_sol")
        .ok_or("paper_daily_pnl_missing")?;
    let open_positions = json_field(risk, "open_position_count")
        .and_then(|value| value.parse::<usize>().ok())
        .ok_or("paper_open_position_count_missing")?;
    let max_open_positions = json_field(account, "max_open_positions")
        .and_then(|value| value.parse::<usize>().ok())
        .ok_or("paper_max_open_positions_missing")?;
    if max_open_positions == 0 || open_positions >= max_open_positions {
        return Err("paper_open_position_limit_reached");
    }
    if daily_pnl.is_finite() && daily_pnl <= -(equity * 0.02) {
        return Err("paper_daily_loss_limit_reached");
    }
    if !equity.is_finite() || equity <= 0.0
        || !available.is_finite() || available < 0.0
        || !exposure.is_finite() || exposure < 0.0
        || !daily_pnl.is_finite()
        || !max_single.is_finite() || !(0.0..=1.0).contains(&max_single)
        || !max_aggregate.is_finite() || !(0.0..=1.0).contains(&max_aggregate)
        || !risk_fraction.is_finite() || !(0.0..=0.01).contains(&risk_fraction)
        || !stop_distance.is_finite() || stop_distance <= 0.0 || stop_distance > 1.0
    {
        return Err("paper_risk_snapshot_invalid");
    }
    let single_position_cap = equity * max_single;
    let per_trade_risk_cap = equity * risk_fraction / stop_distance;
    let remaining_aggregate_cap = (equity * max_aggregate - exposure).max(0.0);
    let max_position = available
        .min(single_position_cap)
        .min(per_trade_risk_cap)
        .min(remaining_aggregate_cap);
    let requested = quote_size_lamports as f64 / 1_000_000_000.0;
    if !max_position.is_finite() || max_position <= 0.0
        || !requested.is_finite() || requested <= 0.0
    {
        return Err("paper_risk_budget_zero_or_invalid");
    }
    if requested > max_position + 1e-12 {
        return Err("requested_quote_exceeds_current_paper_risk_budget");
    }
    Ok(PaperRiskBudget {
        equity_sol: equity,
        available_capital_sol: available,
        max_position_sol: max_position,
        requested_quote_sol: requested,
    })
}

/// Account-ledger snapshot fetched at most once per candidate cycle
/// (2026-12-23). Previously every entry candidate re-read the
/// snapshot over HTTP, so the second hot mint paid a full account
/// round-trip after the first. The snapshot is fetched lazily by
/// the first entry candidate of the cycle (cycles with no entry
/// candidate pay nothing) and reused by the rest; a fetch failure
/// is cached too, so a down API fails closed for the whole cycle
/// instead of being retried per candidate. Reuse is safe for the
/// risk budget: localnet intents created inside the cycle do not
/// debit the fill ledger the snapshot reads, and the server-side
/// intent gate still revalidates the account on every intent.
struct CycleAccountSnapshot {
    cached: Option<Result<String, String>>,
    fetched_at: Option<Instant>,
    fetch_count: usize,
    fetch_ms: u128,
}

impl CycleAccountSnapshot {
    fn new() -> Self {
        Self { cached: None, fetched_at: None, fetch_count: 0, fetch_ms: 0 }
    }

    /// Returns (snapshot result, served-from-cache, snapshot age µs).
    fn get_or_fetch<F>(&mut self, fetch: F) -> (Result<&str, &str>, bool, u64)
    where
        F: FnOnce() -> Result<String, String>,
    {
        let from_cache = self.cached.is_some();
        if !from_cache {
            let started = Instant::now();
            self.cached = Some(fetch());
            self.fetch_ms = started.elapsed().as_millis();
            self.fetch_count += 1;
            self.fetched_at = Some(Instant::now());
        }
        let age_us = self.fetched_at
            .map(|at| at.elapsed().as_micros().min(u64::MAX as u128) as u64)
            .unwrap_or(0);
        let result = match self.cached.as_ref().expect("snapshot just cached") {
            Ok(snapshot) => Ok(snapshot.as_str()),
            Err(error) => Err(error.as_str()),
        };
        (result, from_cache, age_us)
    }
}

fn candidate_objects(body: &str) -> Result<Vec<&str>, String> {
    let key = "\"candidates\"";
    let key_start = body.find(key).ok_or("candidate_queue_missing_array")? + key.len();
    let after_key = &body[key_start..];
    let colon = after_key.find(':').ok_or("candidate_queue_missing_array")?;
    let array_prefix = after_key[colon + 1..].trim_start();
    let array_start = array_prefix.strip_prefix('[').ok_or("candidate_queue_missing_array")?;
    let start = body.len() - array_start.len();
    let bytes = body.as_bytes();
    let mut index = start;
    let mut objects = Vec::new();
    while index < bytes.len() {
        match bytes[index] {
            b']' => return Ok(objects),
            b' ' | b'\n' | b'\r' | b'\t' | b',' => index += 1,
            b'{' => {
                let object_start = index;
                let mut depth = 0usize;
                let mut in_string = false;
                let mut escaped = false;
                while index < bytes.len() {
                    let byte = bytes[index];
                    if in_string {
                        if escaped { escaped = false; }
                        else if byte == b'\\' { escaped = true; }
                        else if byte == b'"' { in_string = false; }
                    } else {
                        match byte {
                            b'"' => in_string = true,
                            b'{' => depth += 1,
                            b'}' => {
                                depth -= 1;
                                if depth == 0 {
                                    index += 1;
                                    objects.push(&body[object_start..index]);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    index += 1;
                }
                if depth != 0 || in_string { return Err("candidate_queue_malformed_object".into()); }
            }
            _ => return Err("candidate_queue_invalid_array_item".into()),
        }
    }
    Err("candidate_queue_unterminated_array".into())
}

fn stale_strategy_input_observation(component: &'static str) -> (String, String) {
    let stale = [component];
    let components = stale.iter().map(|name| format!("\"{}\"", name))
        .collect::<Vec<_>>().join(",");
    (
        format!("{{\"status\":\"stale\",\"stale_components\":[{}]}}", components),
        incomplete_strategy_decision_json(&stale),
    )
}

/// A stale envelope is its own observation, not a generic fetch failure:
/// the collector produced evidence but it aged past the decoder's 10 s
/// window before evaluation. Persisting it as `stale_envelope` keeps the
/// most common evaluation failure visible in DB observations instead of
/// collapsing it into `collector_strategy_input_unavailable`.
fn stale_envelope_observation() -> (String, String) {
    (
        "{\"status\":\"stale_envelope\"}".to_string(),
        incomplete_strategy_decision_json(&["stale_collector_strategy_input_envelope"]),
    )
}

/// Map a typed adapter rejection to the durable observation it deserves.
/// Returns None for rejections that stay hard evaluation errors (schema,
/// mint, clock, provenance, malformed data): those mean the envelope
/// itself cannot be trusted, not that its evidence went stale.
fn strategy_input_adapter_observation(
    error: &CollectorAdapterError,
) -> Option<(String, String)> {
    match error {
        CollectorAdapterError::MissingComponents(missing) => {
            // Keep every typed blocker in the durable strategy observation.
            // A generic WATCH reason hid which source component must be
            // collected next.
            let missing_json = missing.iter().map(|name| format!("\"{}\"", name))
                .collect::<Vec<_>>().join(",");
            Some((
                format!("{{\"status\":\"incomplete\",\"missing_components\":[{}]}}", missing_json),
                incomplete_strategy_decision_json(&missing),
            ))
        }
        CollectorAdapterError::StaleComponent(component) => {
            // Stale evidence is a normal research observation, not a worker
            // crash. Persist WATCH with the exact stale component; never
            // promote it to entry.
            Some(stale_strategy_input_observation(component))
        }
        CollectorAdapterError::StaleEnvelope => Some(stale_envelope_observation()),
        _ => None,
    }
}

fn incomplete_strategy_decision_json(missing: &[&'static str]) -> String {
    let reasons = missing.iter().map(|name| format!("\"{}\"", name))
        .collect::<Vec<_>>().join(",");
    format!(
        "{{\"action\":\"Watch\",\"score\":0,\"research_mode\":false,\"stages_passed\":0,\"stages_total\":7,\"reasons\":[{}]}}",
        reasons
    )
}

fn preflight_strategy_input(
    client: &PaperLedgerClient,
    account_id: &str,
    book: &PaperBook,
    runtime: &mut AdaptiveNetEdgeRuntime,
    mint: &str,
) -> Result<(), String> {
    if book.risk_state().new_entries_frozen || book.risk_state().strategy_paused {
        return Err("strategy_preflight_account_entries_frozen_or_paused".into());
    }
    let body = client.strategy_input_evidence(mint, account_id)
        .map_err(|error| format!("strategy_preflight_fetch:{error}"))?;
    let envelope = decode_collector_strategy_input_json(body.as_bytes(), mint)
        .map_err(|error| format!("strategy_preflight_envelope:{error:?}"))?;
    let build = adapt_collector_strategy_input(envelope, mint, now_ms())
        .map_err(|error| format!("strategy_preflight_adapter:{error:?}"))?;
    if !build.missing_evidence.is_empty() {
        eprintln!(
            "P0_STRATEGY_PREFLIGHT_REJECTED mint={} missing_evidence={:?}",
            mint, build.missing_evidence,
        );
        return Err("strategy_preflight_missing_typed_evidence".into());
    }
    let analysis = analyze_indicators(&build.input.candles)
        .ok_or_else(|| "strategy_preflight_indicators_unavailable".to_string())?;
    let key = SetupKey { regime: analysis.regime as u8, setup: 0 };
    let decision = runtime.evaluate_entry(&build.input, key);
    println!(
        "P0_STRATEGY_PREFLIGHT mint={} action={:?} estimated_position_sol={} research_mode={} decision={:?}",
        mint, decision.action, decision.estimated_position_sol, decision.research_mode, decision,
    );
    if !matches!(decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch)
        || !decision.estimated_position_sol.is_finite()
        || decision.estimated_position_sol <= 0.0
        || (decision.action == EntryAction::EnterPaperResearch) != decision.research_mode {
        return Err("strategy_preflight_entry_gate_did_not_authorize".into());
    }
    Ok(())
}


/// Batch 23: a prefetched hot envelope older than this at evaluation
/// time is re-fetched just-in-time. Both hot envelopes were prefetched
/// in parallel, then evaluated sequentially; a decision-quote spend
/// on the first (up to 25 s) left the second with a stale envelope
/// (adapter rejects >10 s) or organic decayed by a third of its
/// 30 s window before it was judged.
const HOT_ENVELOPE_REFETCH_AGE_MS: u64 = 3_000;

fn hot_envelope_needs_refetch(
    candidate_is_hot: bool, generated_at_ms: Option<u64>, now_ms: u64,
) -> bool {
    candidate_is_hot
        && generated_at_ms
            .map(|generated| now_ms.saturating_sub(generated)
                > HOT_ENVELOPE_REFETCH_AGE_MS)
            .unwrap_or(false)
}

fn process_local_validator_roundtrips(
    client: &PaperLedgerClient,
    account_id: &str,
    book: &mut PaperBook,
    runtime: &mut AdaptiveNetEdgeRuntime,
    calibration_mode_enabled: bool,
) -> Result<usize, String> {
    let body = client.local_execution_evidence(account_id, 10)
        .map_err(|error| format!("local_execution_evidence_fetch:{error}"))?;
    let round_trips = pumppilot_engine::paper_snapshot::parse_local_execution_evidence_page(&body)?;
    let mut imported = 0usize;
    for pair in round_trips {
        let envelope = match decode_collector_strategy_input_json(
            pair.strategy_input_envelope.as_bytes(), &pair.mint,
        ) {
            Ok(value) => value,
            Err(error) => {
                eprintln!("paper_runtime_local_roundtrip_strategy_envelope_rejected mint={} error={error:?}", pair.mint);
                continue;
            }
        };
        // The localnet runner already revalidated the immutable intent before
        // and after validator startup. Import may happen minutes later, so replay
        // the evidence against its own signed snapshot clock, not wall-clock now;
        // otherwise valid historical provenance would expire while SELL is running.
        let snapshot_clock_ms = envelope.generated_at_ms;
        let mut build = match adapt_collector_strategy_input_with_max_age(
            envelope, &pair.mint, snapshot_clock_ms, MAX_LOCALNET_INTENT_ENVELOPE_AGE_MS,
        ) {
            Ok(value) => value,
            Err(error) => {
                eprintln!("paper_runtime_local_roundtrip_strategy_input_rejected mint={} error={error:?}", pair.mint);
                continue;
            }
        };
        // Replay the decision-boundary fresh quote attested in the intent
        // envelope, then apply learner/calibration exemptions, BEFORE the
        // missing-evidence check. Previously the check ran first against
        // the stored poller quote age, so import was unreachable even for
        // intents the candidate path had authorized (2026-12-17 audit).
        if let Some(attestation) = json_raw_value(&pair.strategy_input_envelope, "fresh_quote_attestation") {
            let sell_output = json_field(attestation, "sell_output_lamports")
                .and_then(|v| v.parse::<u64>().ok());
            let age_ms = json_field(attestation, "age_ms")
                .and_then(|v| v.parse::<u64>().ok());
            let impact = json_field(attestation, "sell_price_impact_pct")
                .and_then(|v| v.parse::<f64>().ok());
            if let (Some(sell_output), Some(age_ms), Some(impact)) = (sell_output, age_ms, impact) {
                let depth = json_field(attestation, "sell_depth_to_position_ratio")
                    .and_then(|v| v.parse::<f64>().ok());
                let cost = json_field(attestation, "round_trip_cost_fraction")
                    .and_then(|v| v.parse::<f64>().ok());
                let buy_impact = json_field(attestation, "buy_price_impact_pct")
                    .and_then(|v| v.parse::<f64>().ok());
                build.refresh_rugpull_sell_quote_tuple(
                    sell_output, age_ms, impact, depth);
                build.refresh_execution_fresh_quote(
                    age_ms, depth, cost, buy_impact, Some(impact));
            }
        }
        let regime = analyze_indicators(&build.input.candles)
            .map(|analysis| analysis.regime as u8).unwrap_or(0);
        let key = SetupKey { regime, setup: adaptive_setup_bucket(&build.input.candles) };
        // Same exemptions as the candidate path: without them the import
        // re-evaluation always failed stage 5 (no cohort edge) and the
        // calibration counters never moved, so a journaled round trip
        // could never become a PAPER position (2026-12-17 audit).
        build.apply_learner_edge(runtime.learner_edge_for(key));
        build.apply_calibration_mode(calibration_mode_enabled);
        if !build.missing_evidence.is_empty() {
            eprintln!("paper_runtime_local_roundtrip_missing_strategy_evidence mint={} missing={:?}",
                pair.mint, build.missing_evidence);
            continue;
        }
        let strategy_evidence = format!(
            "{{\"decision_digest\":\"{}\",\"strategy_input_envelope\":{},\"buy_signature\":\"{}\",\"sell_signature\":\"{}\",\"adaptive_edge\":{{\"regime\":{},\"setup\":{}}}}}",
            pair.decision_digest, pair.strategy_input_envelope,
            pair.buy_signature, pair.sell_signature, key.regime, key.setup,
        );
        match book.persist_validated_round_trip(
            runtime, &build.input, key, client, account_id,
            &pair.idempotency_key, &strategy_evidence, env!("CARGO_PKG_VERSION"),
            &pair.round_trip, pair.cohort_source,
        ) {
            Ok(_) => imported += 1,
            Err(error) => {
                eprintln!("paper_runtime_local_roundtrip_import_deferred mint={} id={} error={error}",
                    pair.mint, pair.idempotency_key);
            }
        }
    }
    Ok(imported)
}

/// Expected source tag of a collector PumpSwap quote. The collector derives
/// the quote from pool, vault, mint and fee accounts read from two
/// independent RPC providers and requires byte-identical state
/// (`fetch_pumpswap_snapshot` / `fetch_dual_rpc_account_batch`).
const PUMPSWAP_QUOTE_DUAL_RPC_SOURCE: &str = "pumpfun_pumpswap_dual_rpc";

/// Legacy model-fill binding kill switch. It remains false because the
/// retired model-only PAPER fill was priced from Jupiter, not PumpSwap.
/// It does NOT control the localnet candidate-intent path: that path binds
/// the exact PumpSwap pool/quote identity, then builds and executes PumpSwap
/// BUY→SELL instructions against a loopback validator. The resulting evidence
/// is localnet PAPER evidence only, never Mainnet execution_ready.
const PUMPSWAP_ROUTE_FILL_BINDING_ENABLED: bool = false;

/// PumpSwap route binding for one candidate decision.
/// `route_identity_verified` covers the fresh dual-RPC pool identity and
/// quote provenance used to enqueue a localnet-only intent.
/// `verified` is a separate legacy verdict requiring the retired PAPER fill
/// itself to have been priced from that same PumpSwap pool; it deliberately
/// remains false while the legacy model-fill path is disabled. The localnet
/// worker uses route identity plus exact route fingerprint and raw amounts,
/// not this legacy `verified` field.
struct PumpswapRouteBinding {
    pool: String,
    slot: u64,
    observed_at_ms: u64,
    quote_input_raw: u64,
    source_verified: bool,
    route_identity_verified: bool,
    verified: bool,
    reason: &'static str,
}

fn pumpswap_route_binding_unverified(reason: &'static str) -> PumpswapRouteBinding {
    PumpswapRouteBinding {
        pool: String::new(),
        slot: 0,
        observed_at_ms: 0,
        quote_input_raw: 0,
        source_verified: false,
        route_identity_verified: false,
        verified: false,
        reason,
    }
}

/// Batch 50: the ledger API only accepted localnet PumpSwap intents
/// for classic-SPL mints with zero transfer fees on both legs, while
/// the Rust route binding checked neither condition, so a Token-2022 /
/// transfer-fee mint passed every Rust gate and then failed the intent
/// POST with HTTP 409 — surfaced as a hard cycle error and skipping the
/// curve fallback for that candidate. Mirror the API's preconditions
/// here so the intent branch defers softly with a named reason instead.
///
/// Batch 51: the API now admits Token-2022 mints (the measured 100% of
/// recent PumpSwap quotes) and nonzero transfer fees, provided the
/// quote's fee arithmetic is internally consistent (gross - buy fee =
/// received, received - sell fee = delivered to pool). Extension-level
/// policy is enforced later by the runner on the cloned mint bytes.
/// Mirror that rule exactly; anything unparseable fails closed.
fn pumpswap_localnet_api_preconditions_met(pumpfun_pumpswap_quote: &str) -> bool {
    let provenance = json_raw_value(pumpfun_pumpswap_quote, "fee_provenance")
        .unwrap_or("");
    if !matches!(
        json_field(provenance, "base_mint_owner"),
        Some("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
            | Some("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
    ) {
        return false;
    }
    let payload = json_raw_value(pumpfun_pumpswap_quote, "quote").unwrap_or("");
    let parse = |key: &str| json_field(payload, key).and_then(|value| value.parse::<u64>().ok());
    let (Some(gross), Some(buy_fee), Some(received), Some(sell_fee), Some(delivered)) = (
        parse("buy_base_gross_raw"),
        parse("buy_transfer_fee_raw"),
        parse("base_received_raw"),
        parse("sell_transfer_fee_raw"),
        parse("base_delivered_to_pool_raw"),
    ) else {
        return false;
    };
    gross.checked_sub(buy_fee) == Some(received)
        && received.checked_sub(sell_fee) == Some(delivered)
}

fn verify_pumpswap_route_binding(
    pumpfun_pumpswap_quote: &str,
    now: u64,
    economics_assessed_on_pumpswap_quote: bool,
) -> PumpswapRouteBinding {
    let quote = pumpfun_pumpswap_quote.trim();
    if quote.is_empty() || quote == "null" {
        return pumpswap_route_binding_unverified("pumpswap_quote_missing");
    }
    if !quote.starts_with('{') || !quote.ends_with('}') {
        return pumpswap_route_binding_unverified("pumpswap_quote_malformed");
    }
    if json_field(quote, "source") != Some(PUMPSWAP_QUOTE_DUAL_RPC_SOURCE) {
        return pumpswap_route_binding_unverified("pumpswap_quote_source_unverified");
    }
    let pool = json_field(quote, "pool_address").unwrap_or("");
    let valid_pool = (32..=44).contains(&pool.len())
        && pool.bytes().all(|b| {
            b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        });
    if !valid_pool {
        return pumpswap_route_binding_unverified("pumpswap_pool_address_invalid");
    }
    let slot = match json_field(quote, "slot").and_then(|value| value.parse::<u64>().ok()) {
        Some(value) if value > 0 => value,
        _ => return pumpswap_route_binding_unverified("pumpswap_slot_missing"),
    };
    let observed_at_ms = match json_field(quote, "observed_at_ms")
        .and_then(|value| value.parse::<u64>().ok())
    {
        Some(value) if value > 0 => value,
        _ => return pumpswap_route_binding_unverified("pumpswap_quote_observed_at_missing"),
    };
    if observed_at_ms > now {
        return pumpswap_route_binding_unverified("pumpswap_quote_observed_at_future");
    }
    if now - observed_at_ms > MAX_PUMPSWAP_ROUTE_QUOTE_AGE_MS {
        return pumpswap_route_binding_unverified("pumpswap_quote_stale");
    }
    let quote_input_raw = match json_field(quote, "quote_input_raw")
        .and_then(|value| value.parse::<u64>().ok())
    {
        Some(value) if value > 0 => value,
        _ => return pumpswap_route_binding_unverified("pumpswap_quote_input_missing"),
    };
    if !json_raw_value(quote, "quote")
        .map(|value| value.starts_with('{') && value.ends_with('}'))
        .unwrap_or(false)
    {
        return pumpswap_route_binding_unverified("pumpswap_quote_payload_missing");
    }
    if !json_raw_value(quote, "fee_provenance")
        .map(|value| value.starts_with('{') && value.ends_with('}'))
        .unwrap_or(false)
    {
        return pumpswap_route_binding_unverified("pumpswap_fee_provenance_missing");
    }
    // `verified` is the worker-facing verdict. It requires both the route
    // identity checks above and a per-entry PumpSwap economics assessment
    // that actually passed (`assess_pumpswap_round_trip_quote_model` in the
    // entry path). The kill-switch constant alone never verifies a binding.
    let economics_assessed =
        PUMPSWAP_ROUTE_FILL_BINDING_ENABLED && economics_assessed_on_pumpswap_quote;
    PumpswapRouteBinding {
        pool: pool.to_string(),
        slot,
        observed_at_ms,
        quote_input_raw,
        source_verified: true,
        route_identity_verified: true,
        verified: economics_assessed,
        reason: if economics_assessed {
            "verified"
        } else if economics_assessed_on_pumpswap_quote {
            "pumpswap_quote_is_gate_only_not_fill_source"
        } else {
            "entry_economics_not_verified_on_pumpswap_quote"
        },
    }
}

/// Render one route object for decision evidence. The localnet worker reads
/// `evidence->'execution_route'->>'venue'` / `->>'verified'` (and the same
/// under `strategy_route`); it enqueues only `venue='pumpswap'` with
/// `verified='true'`, so an unverified binding stays fail-closed there.
fn pumpswap_route_binding_json(binding: &PumpswapRouteBinding) -> String {
    let pool = if binding.pool.is_empty() {
        "null".to_string()
    } else {
        format!("\"{}\"", binding.pool)
    };
    let source = if binding.source_verified {
        format!("\"{}\"", PUMPSWAP_QUOTE_DUAL_RPC_SOURCE)
    } else {
        "null".to_string()
    };
    format!(
        "{{\"venue\":\"pumpswap\",\"verified\":{},\"reason\":\"{}\",\"route_identity_verified\":{},\"pool\":{},\"slot\":{},\"observed_at_ms\":{},\"quote_input_raw\":{},\"source\":{}}}",
        binding.verified,
        binding.reason,
        binding.route_identity_verified,
        pool,
        binding.slot,
        binding.observed_at_ms,
        binding.quote_input_raw,
        source,
    )
}

/// Parse the candidate's dual-RPC PumpSwap round-trip quote payload into the
/// typed economics-model input. Returns None when any field the assessment
/// needs is missing or malformed; the entry path treats that as no entry.
/// Accepts bare JSON numbers and quoted numeric strings: the API emits
/// native numbers, but a quoted form must not silently change the value.
fn parse_pumpswap_round_trip_quote(
    pumpfun_pumpswap_quote: &str,
    now: u64,
) -> Option<PumpswapRoundTripQuote> {
    let quote = json_raw_value(pumpfun_pumpswap_quote, "quote")?;
    let observed_at_ms = json_field(pumpfun_pumpswap_quote, "observed_at_ms")
        .and_then(|value| value.parse::<u64>().ok())?;
    let field_u64 = |key: &str| json_field(quote, key).and_then(|value| value.parse::<u64>().ok());
    let field_i64 = |key: &str| json_field(quote, key).and_then(|value| value.parse::<i64>().ok());
    let field_u64_opt = |key: &str| match json_field(quote, key) {
        Some("null") | None => None,
        Some(value) => value.parse::<u64>().ok(),
    };
    let costs_complete = match json_field(quote, "costs_complete") {
        Some("true") => true,
        Some("false") => false,
        _ => return None,
    };
    let execution_ready = match json_field(quote, "execution_ready") {
        Some("true") => true,
        Some("false") => false,
        _ => return None,
    };
    // The collector producer always emits cash_requirements_complete and
    // both rent deposits (dataclass asdict); absence/null is a legacy
    // payload and keeps the pre-field behaviour in the assessment.
    let cash_requirements_complete = match json_field(quote, "cash_requirements_complete") {
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some("null") | None => None,
        _ => return None,
    };
    Some(PumpswapRoundTripQuote {
        quote_input_raw: field_u64("quote_input_raw")?,
        buy_base_gross_raw: field_u64("buy_base_gross_raw")?,
        buy_transfer_fee_raw: field_u64("buy_transfer_fee_raw")?,
        base_received_raw: field_u64("base_received_raw")?,
        sell_transfer_fee_raw: field_u64("sell_transfer_fee_raw")?,
        base_delivered_to_pool_raw: field_u64("base_delivered_to_pool_raw")?,
        sell_quote_gross_raw: field_u64("sell_quote_gross_raw")?,
        buy_protocol_fee_raw: field_u64("buy_protocol_fee_raw")?,
        buy_lp_fee_raw: field_u64("buy_lp_fee_raw")?,
        buy_creator_fee_raw: field_u64("buy_creator_fee_raw")?,
        sell_protocol_fee_raw: field_u64("sell_protocol_fee_raw")?,
        sell_lp_fee_raw: field_u64("sell_lp_fee_raw")?,
        sell_creator_fee_raw: field_u64("sell_creator_fee_raw")?,
        sell_quote_net_raw: field_u64("sell_quote_net_raw")?,
        trading_net_pnl_raw: field_i64("trading_net_pnl_raw")?,
        trading_net_return_bps: field_i64("trading_net_return_bps")?,
        buy_network_fee_raw: field_u64_opt("buy_network_fee_raw"),
        sell_network_fee_raw: field_u64_opt("sell_network_fee_raw"),
        buy_priority_fee_raw: field_u64_opt("buy_priority_fee_raw"),
        sell_priority_fee_raw: field_u64_opt("sell_priority_fee_raw"),
        buy_jito_tip_raw: field_u64_opt("buy_jito_tip_raw"),
        sell_jito_tip_raw: field_u64_opt("sell_jito_tip_raw"),
        buy_rent_deposit_raw: field_u64_opt("buy_rent_deposit_raw"),
        sell_rent_deposit_raw: field_u64_opt("sell_rent_deposit_raw"),
        cash_requirements_complete,
        costs_complete,
        execution_ready,
        quote_age_ms: now.saturating_sub(observed_at_ms),
    })
}

/// The PumpSwap round-trip quote must be for exactly the size the entry
/// will use. The collector builds the PumpSwap quote from
/// PUMPSWAP_QUOTE_SIZE_SOL while the daemon sizes the Jupiter round-trip
/// quote and the entry from PAPER_QUOTE_SIZE_LAMPORTS; if they disagree,
/// the PumpSwap economics were assessed at a different size than the
/// entry. Fail closed: no entry on a size mismatch.
fn pumpswap_quote_matches_entry_size(
    quote: &PumpswapRoundTripQuote, quote_size_lamports: u64,
) -> bool {
    quote.quote_input_raw == quote_size_lamports
}

#[allow(dead_code)] // Retained for the separately gated model-only research path; localnet intents never call it.
fn evaluate_quant_oos_allocator(
    evidence: &QuantResearchEvidence,
    exit_reliability_rows: &[pumppilot_engine::paper_snapshot::ExitReliabilityEvidence],
    health: &str,
    regime: MarketRegime,
    account: &pumppilot_engine::strategy::AccountRisk,
    provider_agreement_pct: Option<f64>,
    feed_gap_ms: Option<u64>,
    volatility_ratio: Option<f64>,
    indicator_conflict_ratio: Option<f64>,
) -> (String, Option<f64>, bool) {
    // Before graduation the allocator remains shadow-only so PAPER research
    // can accumulate evidence. Once the walk-forward gate graduates, any
    // missing exit-risk bucket or allocator rejection blocks the candidate.
    if evidence.status != "reported" || !evidence.graduation_passed {
        return (
            format!(
                "{{\"status\":\"shadow_only_not_graduated\",\"walk_forward_status\":\"{}\",\"oos_trades\":{},\"graduation_failures\":[{}],\"live_execution_authorized\":false}}",
                evidence.status,
                evidence.oos_selected_closed_trades.unwrap_or(0),
                evidence.graduation_failures.iter()
                    .map(|value| format!("\"{}\"", value))
                    .collect::<Vec<_>>().join(","),
            ),
            None,
            false,
        );
    }

    let expected_count = evidence.oos_selected_closed_trades.unwrap_or(0) as usize;
    if evidence.selected_oos_series.len() < pumppilot_engine::portfolio_allocator::MIN_OOS_TRADES
        || evidence.selected_oos_series.len() != expected_count
        || !account.equity_sol.is_finite() || account.equity_sol <= 0.0 {
        return (
            "{{\"status\":\"graduated_evidence_inconsistent\",\"live_execution_authorized\":false}}".into(),
            None,
            true,
        );
    }

    let mut gross_returns = Vec::with_capacity(evidence.selected_oos_series.len());
    let mut costs = Vec::with_capacity(evidence.selected_oos_series.len());
    let mut exit_success_probabilities = Vec::with_capacity(evidence.selected_oos_series.len());
    let mut expected_nets = Vec::with_capacity(evidence.selected_oos_series.len());
    let mut stressed_nets = Vec::with_capacity(evidence.selected_oos_series.len());
    let mut by_regime: HashMap<u8, Vec<f64>> = HashMap::new();
    for row in &evidence.selected_oos_series {
        let (Some(gross), Some(cost)) =
            (row.gross_return_fraction, row.all_in_cost_fraction) else {
                return (
                    "{{\"status\":\"graduated_oos_cost_evidence_incomplete\",\"live_execution_authorized\":false}}".into(),
                    None,
                    true,
                );
            };
        if !gross.is_finite() || !cost.is_finite() || cost < 0.0
            || (gross - cost - row.net_return_fraction).abs() > 1e-8 {
            return (
                "{{\"status\":\"graduated_oos_cost_reconciliation_failed\",\"live_execution_authorized\":false}}".into(),
                None,
                true,
            );
        }
        let reliability = exit_reliability_rows.iter().find(|item|
            item.regime == row.regime && item.setup == row.setup
        );
        let Some(reliability) = reliability else {
            return (
                "{{\"status\":\"graduated_oos_exit_reliability_bucket_missing\",\"live_execution_authorized\":false}}".into(),
                None,
                true,
            );
        };
        let Some(calibration) = calibrate_exit_reliability(
            reliability.successful_positions,
            reliability.failed_positions,
            reliability.censored_positions,
        ) else {
            return (
                "{{\"status\":\"graduated_oos_exit_reliability_uncalibrated\",\"live_execution_authorized\":false}}".into(),
                None,
                true,
            );
        };
        let probability = calibration.success_probability_lcb95;
        let failure_net = -1.0 - cost;
        let expected = probability * row.net_return_fraction
            + (1.0 - probability) * failure_net;
        let stressed = probability
            * (gross - pumppilot_engine::portfolio_allocator::COST_STRESS_MULTIPLIER * cost)
            + (1.0 - probability) * failure_net;
        if !expected.is_finite() || !stressed.is_finite() {
            return (
                "{{\"status\":\"graduated_oos_exit_adjusted_return_non_finite\",\"live_execution_authorized\":false}}".into(),
                None,
                true,
            );
        }
        gross_returns.push(gross);
        costs.push(cost);
        exit_success_probabilities.push(probability);
        expected_nets.push(expected);
        stressed_nets.push(stressed);
        by_regime.entry(row.regime).or_default().push(stressed);
    }

    let mean_net = expected_nets.iter().sum::<f64>() / expected_nets.len() as f64;
    let edge_lcb = pumppilot_engine::statistics::mean_hac_lower_bound_95(&expected_nets)
        .map(|estimate| estimate.lower_bound_95);
    let edge_validated = mean_net.is_finite()
        && mean_net > 0.0
        && edge_lcb.map(|value| value.is_finite() && value > 0.0).unwrap_or(false);
    let edge = pumppilot_engine::edge_optimizer::EdgeAssessment {
        action: if edge_validated {
            pumppilot_engine::edge_optimizer::EdgeAction::AllowValidated
        } else {
            pumppilot_engine::edge_optimizer::EdgeAction::Block
        },
        sample_count: expected_nets.len(),
        mean_net_return: Some(mean_net),
        mean_profit_score: None,
        lower_confidence_bound: edge_lcb,
        risk_multiplier: if edge_validated { 1.0 } else { 0.0 },
        reason: if edge_validated {
            "walk_forward_oos_exit_adjusted_net_edge_positive"
        } else {
            "walk_forward_oos_exit_adjusted_net_edge_not_positive"
        },
    };

    let regimes_with_positive_lcb = by_regime.values().filter(|values| {
        values.len() >= 30
            && pumppilot_engine::statistics::mean_hac_lower_bound_95(values)
                .map(|estimate| estimate.lower_bound_95.is_finite()
                    && estimate.lower_bound_95 > 0.0)
                .unwrap_or(false)
    }).count();

    let mut equity = 1.0f64;
    let mut peak = 1.0f64;
    let mut max_drawdown = 0.0f64;
    let mut consecutive_losses = 0u32;
    let mut max_consecutive_losses = 0u32;
    for value in &stressed_nets {
        equity *= (1.0 + value).max(0.0);
        peak = peak.max(equity);
        if peak > 0.0 {
            max_drawdown = max_drawdown.max(1.0 - equity / peak);
        }
        if *value < 0.0 {
            consecutive_losses = consecutive_losses.saturating_add(1);
            max_consecutive_losses = max_consecutive_losses.max(consecutive_losses);
        } else {
            consecutive_losses = 0;
        }
    }

    let strategy_input = pumppilot_engine::portfolio_allocator::StrategyInput {
        key: "selective_launch".to_string(),
        gross_returns,
        all_in_cost_fractions: costs,
        exit_success_probabilities,
        max_drawdown_fraction: max_drawdown,
        max_consecutive_losses,
        health: health.to_string(),
        edge: Some(edge),
        regimes_with_positive_lcb: Some(regimes_with_positive_lcb),
        wallet: None,
    };
    let health_score = match health {
        "healthy" => 100.0,
        "degraded" => 60.0,
        _ => 0.0,
    };
    let context = pumppilot_engine::portfolio_allocator::AllocationContext {
        regime,
        daily_loss_fraction: account.daily_loss_fraction,
        health_score,
        trade_risk_fraction: account.risk_fraction,
        fractional_kelly: pumppilot_engine::portfolio_allocator::KELLY_FRACTION,
        provider_agreement_pct,
        feed_gap_ms,
        volatility_ratio,
        indicator_conflict_ratio,
    };
    let state = pumppilot_engine::portfolio_allocator::allocate_portfolio(
        &[strategy_input], &context,
    );
    let weight = pumppilot_engine::portfolio_allocator::paper_allocation_fraction(
        &state, "selective_launch",
    );
    let report = state.allocations.first();
    let reasons = report.map(|value| value.reasons.iter()
        .map(|reason| format!("\"{}\"", reason))
        .collect::<Vec<_>>().join(",")).unwrap_or_default();
    if state.frozen || !weight.is_finite() || weight <= 0.0 {
        return (
            format!(
                "{{\"status\":\"graduated_but_allocator_blocked\",\"oos_trades\":{},\"weight\":0.0,\"freeze_reasons\":[{}],\"strategy_reasons\":[{}],\"live_execution_authorized\":false}}",
                evidence.selected_oos_series.len(),
                state.freeze_reasons.iter().map(|reason| format!("\"{}\"", reason))
                    .collect::<Vec<_>>().join(","),
                reasons,
            ),
            None,
            true,
        );
    }
    let cap_sol = account.equity_sol * weight;
    if !cap_sol.is_finite() || cap_sol <= 0.0 {
        return (
            "{{\"status\":\"allocator_cap_invalid\",\"live_execution_authorized\":false}}".into(),
            None,
            true,
        );
    }
    (
        format!(
            "{{\"status\":\"validated_cap_applied\",\"strategy_key\":\"selective_launch\",\"oos_trades\":{},\"weight\":{},\"cap_sol\":{},\"exit_risk_buckets\":{},\"exit_calibration_before_ms\":{},\"stressed_lcb95\":{},\"profit_factor\":{},\"profit_factor_infinite\":{},\"live_execution_authorized\":false}}",
            evidence.selected_oos_series.len(), weight, cap_sol,
            exit_reliability_rows.len(),
            evidence.oos_start_at_ms.map(|value| value.to_string()).unwrap_or_else(|| "null".into()),
            report.and_then(|value| value.stressed_lcb_95)
                .filter(|value| value.is_finite())
                .map(|value| value.to_string()).unwrap_or_else(|| "null".into()),
            report.and_then(|value| value.profit_factor)
                .filter(|value| value.is_finite())
                .map(|value| value.to_string()).unwrap_or_else(|| "null".into()),
            report.and_then(|value| value.profit_factor)
                .map(|value| value.is_infinite()).unwrap_or(false),
        ),
        Some(cap_sol),
        false,
    )
}

fn open_candidate_paper_position(
    client: &PaperLedgerClient,
    account_id: &str,
    book: &mut PaperBook,
    runtime: &mut AdaptiveNetEdgeRuntime,
    mint: &str,
    candidate_observation_id: &str,
    quote_size_lamports: u64,
    pumpfun_pumpswap_quote: &str,
    calibration_ready: bool,
    calibration_mode_allowed: bool,
) -> Result<Option<String>, String> {
    if book.risk_state().new_entries_frozen || book.risk_state().strategy_paused
        || book.positions().iter().any(|position| !position.closed && position.mint == mint) {
        return Ok(None);
    }
    // The learning-calibration gate has consequences: while the runtime
    // has not observed enough to trust the learner, no PAPER entry is
    // evaluated. WATCH observations still persist (they are the
    // calibration data); only the entry attempt is deferred.
    if !calibration_ready {
        eprintln!("paper_runtime_candidate_entry_deferred mint={} reason=learning_calibration_not_ready",
            &mint[..mint.len().min(10)]);
        return Ok(None);
    }
    let mut quote = client.paper_round_trip_quote(mint, quote_size_lamports, 3)
        .map_err(|error| format!("paper_entry_quote_fetch:{error}"))?;
    let quote_received_at = Instant::now();
    if quote.age_ms > 3_000 {
        return Ok(None);
    }
    let decimals = quote.token_decimals.ok_or("paper_entry_token_decimals_missing")?;
    if decimals > 18 || !quote.token_decimals_verified || !quote.transfer_fee_complete
        || !quote.network_fees_complete || quote.age_ms > 3_000
        || quote.buy_output_raw == 0 || quote.sell_output_lamports == 0 {
        return Ok(None);
    }
    let envelope = client.strategy_input_evidence(mint, account_id)
        .map_err(|error| format!("paper_entry_strategy_input_fetch:{error}"))?;
    let decoded = decode_collector_strategy_input_json(envelope.as_bytes(), mint)
        .map_err(|error| format!("paper_entry_strategy_input_decode:{error:?}"))?;
    let mut build = adapt_collector_strategy_input(decoded, mint, now_ms())
        .map_err(|error| format!("paper_entry_strategy_input_rejected:{error:?}"))?;
    // The rugpull screen's sell-quote freshness gate (<=1,500 ms) must measure the
    // fresh decision-boundary quote fetched above, not the stored Jupiter poller
    // quote (60 s poll, accepted up to 120 s) carried by the envelope. Refresh the
    // snapshot before any gate reads it; the gate itself is unchanged and still
    // judges the age at this decision instant.
    build.refresh_rugpull_sell_quote(
        quote.sell_output_lamports,
        quote_age_with_elapsed_ms(quote.age_ms, quote_received_at),
        quote.sell_price_impact_pct,
    );
    // The execution sell-quote freshness gate (<=3,000 ms) must measure the
    // same fresh decision-boundary quote. The envelope's execution quote is
    // a further ~8-11 s of sell-depth ladder old by the time it is decoded,
    // so without this refresh the build keeps the stale-execution-quote
    // blocker and no entry can ever be evaluated — even though the entry
    // economics below are assessed on the fresh quote.
    build.refresh_execution_sell_quote(
        quote_age_with_elapsed_ms(quote.age_ms, quote_received_at),
    );
    // Brain tanda 2, piece 1 — learner edge producer: when the
    // closed-trade learner validates this exact setup bucket, its HAC
    // 95% lower bound is the strategy's gross edge. The fill runs before
    // the calibration-mode exemption so a calibrated edge takes the
    // normal net-edge path (#392: with a calibrated edge the exemption
    // is a no-op). Without a validated cohort the edge stays None and
    // the entry stays fail-closed (or calibration-governed). Indicators
    // are only read when valid; the entry-boundary check below still
    // owns the invalid-history error.
    if let Some(indicators) = analyze_indicators(&build.input.candles) {
        let key = SetupKey {
            regime: indicators.regime as u8,
            setup: adaptive_setup_bucket(&build.input.candles) as u16,
        };
        build.apply_learner_edge(runtime.learner_edge_for(key));
    }
    // PAPER calibration mode (D1): set the stage-5 exemption flag and
    // drop the exit-quote/cost blocker when the edge is uncalibrated and
    // the measured cost is admissible. The learning-calibration readiness
    // gate above is untouched: the mode never excuses a feed or provider
    // problem, only the missing edge.
    build.apply_calibration_mode(calibration_mode_allowed);
    if !build.missing_evidence.is_empty() {
        return Ok(None);
    }
    let assessment = assess_jupiter_round_trip_quote_model(
        &quote,
        build.input.execution.expected_gross_edge_fraction,
        build.input.execution.minimum_net_edge_fraction,
        build.input.calibration_mode_allowed,
    )?;
    if !assessment.paper_model_eligible {
        return Ok(None);
    }
    let indicators = analyze_indicators(&build.input.candles)
        .ok_or("paper_entry_indicator_history_invalid")?;
    let regime = indicators.regime as u8;
    let setup = adaptive_setup_bucket(&build.input.candles) as u16;
    let token_quantity = quote.buy_output_raw as f64 / 10_f64.powi(decimals as i32);
    let entry_notional_sol = quote.buy_input_raw as f64 / 1_000_000_000.0;
    if !token_quantity.is_finite() || token_quantity <= 0.0
        || !entry_notional_sol.is_finite() || entry_notional_sol <= 0.0 {
        return Err("paper_entry_quote_amount_invalid".into());
    }
    let entry_price = entry_notional_sol / token_quantity;
    let buy_fees = [
        quote.buy_signature_fee_lamports,
        quote.buy_priority_fee_lamports,
        quote.buy_rent_fee_lamports,
    ].iter().try_fold(0u128, |sum, value| {
        value.map(|fee| sum + fee as u128)
    }).ok_or("paper_entry_buy_fees_incomplete")?;
    // The Jupiter output already includes route price impact. Add only a separate
    // conservative 50 bps fill-variance reserve; do not double-charge route impact.
    let slippage_fraction = 0.005;
    let quote_id = quote.quote_id;
    let idempotency_key = format!("paper-entry-{mint}-{quote_id}");
    // Revalidate the dual-provider flow gate immediately before the PAPER ledger
    // boundary; the earlier candidate observation is not a reusable authorization.
    let context = client.market_context(mint).unwrap_or_else(|_| unhealthy_context());
    let flow = OnchainFlowEvidence {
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
    if !context.feed_healthy || !context.market_data_fresh || !context.onchain_evidence_fresh {
        return Ok(None);
    }
    let initial_decision = runtime.evaluate_entry_with_onchain_flow(
        &build.input, SetupKey { regime, setup }, &flow,
    );
    if !matches!(initial_decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch)
        || !initial_decision.estimated_position_sol.is_finite()
        || initial_decision.estimated_position_sol <= 0.0
        || (initial_decision.action == EntryAction::EnterPaperResearch) != initial_decision.research_mode {
        return Ok(None);
    }
    quote.age_ms = quote_age_with_elapsed_ms(quote.age_ms, quote_received_at);
    if quote.age_ms > 3_000 {
        return Ok(None);
    }
    // Never simulate a notional larger than the exact-size quote. The adaptive
    // learner/health gates may reduce this further at the persisted entry boundary.
    let quote_capacity_sol = quote.quote_size_lamports as f64 / 1_000_000_000.0;
    let fill_fraction = (quote_capacity_sol / initial_decision.estimated_position_sol).min(1.0);
    let filled_size_sol = initial_decision.estimated_position_sol * fill_fraction;
    if !filled_size_sol.is_finite() || filled_size_sol <= 0.0 {
        return Ok(None);
    }
    // Signature/priority/rent costs contain fixed components. Normalize them
    // against the actual modeled fill size, not the larger reference quote.
    let fee_fraction = buy_fees as f64 / (filled_size_sol * 1_000_000_000.0);
    let sell_fees = [
        quote.sell_signature_fee_lamports,
        quote.sell_priority_fee_lamports,
        quote.sell_rent_fee_lamports,
    ].iter().try_fold(0u128, |sum, value| {
        value.map(|fee| sum + fee as u128)
    }).ok_or("paper_entry_sell_fees_incomplete")?;
    // If strategy sizing is below the reference quote size, keep the full
    // fixed network-fee estimate while scaling the notional down. The larger
    // quote's route loss remains a conservative price-impact bound.
    let resized_cost = jupiter_round_trip_cost_fraction(
        &quote, filled_size_sol * 1_000_000_000.0,
    );
    let calibration_admits_resized_cost = build.input.calibration_mode_allowed
        && build.input.execution.expected_gross_edge_fraction.is_none()
        && resized_cost.map(paper_round_trip_cost_is_admissible).unwrap_or(false);
    let admits_resized_cost = match (
        resized_cost,
        build.input.execution.expected_gross_edge_fraction,
        build.input.execution.minimum_net_edge_fraction,
    ) {
        (Some(cost), Some(gross), Some(buffer)) => paper_round_trip_cost_admits_entry(cost, gross, buffer),
        _ => calibration_admits_resized_cost,
    };
    if !admits_resized_cost {
        return Ok(None);
    }
    let round_trip_cost_fraction = resized_cost.unwrap_or(f64::NAN);
    // Observational only. A realistic round trip is negative; the gate above
    // compares expected gross edge with the measured cost.
    let actual_stressed_net_return_pct = assessment.route_return_pct
        - (buy_fees + sell_fees) as f64 / (filled_size_sol * 1_000_000_000.0) * 100.0
        - 1.0;
    // PumpSwap-authoritative entry economics. The candidate's dual-RPC
    // PumpSwap quote is the venue the localnet worker executes, so its
    // round-trip cost at the modeled fill size — sizing, edge, route cost
    // and sell depth (the sell leg re-sells the whole received balance into
    // the same pool) — decides whether this entry may carry a verified route
    // binding. The Jupiter gates above stay in place as an additional
    // conservative check, and the 1,500 ms sell-quote rugpull gate still
    // measures the fresh Jupiter quote; neither decides the route verdict.
    // A missing, malformed or ineligible PumpSwap quote is no entry.
    let Some(pumpswap_quote) = parse_pumpswap_round_trip_quote(pumpfun_pumpswap_quote, now_ms())
    else {
        return Ok(None);
    };
    if !pumpswap_quote_matches_entry_size(&pumpswap_quote, quote_size_lamports) {
        eprintln!(
            "paper_runtime_entry_blocked=pumpswap_quote_size_mismatch quote_input_raw={} quote_size_lamports={}",
            pumpswap_quote.quote_input_raw, quote_size_lamports
        );
        return Ok(None);
    }
    let Ok(pumpswap_assessment) = assess_pumpswap_round_trip_quote_model(
        &pumpswap_quote,
        filled_size_sol * 1_000_000_000.0,
        build.input.execution.expected_gross_edge_fraction,
        build.input.execution.minimum_net_edge_fraction,
        build.input.calibration_mode_allowed,
    ) else {
        return Ok(None);
    };
    if !pumpswap_assessment.paper_model_eligible {
        return Ok(None);
    }

    // Quantitative exit-risk overlay. Reliability is calibrated only from
    // terminal position-level PAPER exit intents, with censored positions
    // retained in the denominator. This is not a prediction of landed
    // on-chain fills; it is an additional conservative PAPER risk screen.
    let exit_reliability_rows = client.exit_reliability(account_id)
        .map(|snapshot| snapshot.items)
        .unwrap_or_default();
    let exit_reliability = exit_reliability_rows.iter().find(|row|
        row.regime == regime && row.setup == setup
    );
    let mut quant_status = "exit_reliability_bucket_missing";
    let mut quant_probability = None;
    let mut quant_successes = 0u64;
    let mut quant_failures = 0u64;
    let mut quant_censored = 0u64;
    let mut quant_expected = None;
    let quant_cost = match (resized_cost, pumpswap_assessment.round_trip_cost_fraction) {
        (Some(jupiter), Some(pumpswap)) if jupiter.is_finite() && pumpswap.is_finite() =>
            Some(jupiter.max(pumpswap)),
        _ => None,
    };
    if let Some(reliability) = exit_reliability {
        quant_successes = reliability.successful_positions;
        quant_failures = reliability.failed_positions;
        quant_censored = reliability.censored_positions;
        if let Some(calibration) = calibrate_exit_reliability(
            quant_successes, quant_failures, quant_censored,
        ) {
            quant_probability = Some(calibration.success_probability_lcb95);
            match (
                build.input.execution.expected_gross_edge_fraction,
                quant_cost,
                build.input.execution.minimum_net_edge_fraction,
            ) {
                (Some(gross), Some(cost), Some(buffer)) => {
                    let outcome = expected_net_outcome(ExitOutcomeEstimate {
                        successful_exit_probability: calibration.success_probability_lcb95,
                        gross_return_if_exited_fraction: gross,
                        all_in_cost_fraction: cost,
                        failure_net_return_fraction: -1.0 - cost,
                        uncertainty_buffer_fraction: buffer,
                    });
                    quant_expected = outcome.map(|value| value.expected_net_return_fraction);
                    quant_status = if quant_expected.is_some() {
                        "calibrated"
                    } else {
                        "invalid_expected_net_inputs"
                    };
                }
                _ => quant_status = "validated_gross_edge_or_cost_buffer_missing",
            }
        } else {
            quant_status = "exit_reliability_insufficient_or_censored";
        }
    }
    let quant_pipeline_json = format!(
        "{{\"status\":\"{}\",\"model\":\"paper_terminal_exit_intent_wilson_lcb95\",\"successful_positions\":{},\"failed_positions\":{},\"censored_positions\":{},\"success_probability_lcb95\":{},\"gross_edge_fraction\":{},\"all_in_cost_fraction\":{},\"failure_net_return_fraction\":-1.0,\"failure_cost_fraction\":{},\"modeled_failure_net_return_fraction\":{},\"uncertainty_buffer_fraction\":{},\"expected_net_return_fraction\":{},\"execution_semantics\":\"paper_model_intent_not_onchain_fill_probability\",\"live_execution_authorized\":false}}",
        quant_status, quant_successes, quant_failures, quant_censored,
        quant_probability.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
        build.input.execution.expected_gross_edge_fraction.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
        quant_cost.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
        quant_cost.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
        quant_cost.map(|v| (-1.0 - v).to_string()).unwrap_or_else(|| "null".into()),
        build.input.execution.minimum_net_edge_fraction.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
        quant_expected.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
    );
    let pumpswap_cost = pumpswap_assessment
        .round_trip_cost_fraction
        .map(|value| value.to_string())
        .unwrap_or_else(|| "null".into());
    let pumpswap_stressed = pumpswap_assessment
        .stressed_net_return_pct
        .map(|value| value.to_string())
        .unwrap_or_else(|| "null".into());
    let pumpswap_reasons = pumpswap_assessment
        .reasons
        .iter()
        .map(|reason| format!("\"{}\"", reason))
        .collect::<Vec<_>>()
        .join(",");
    let pumpswap_assessment_json = format!(
        "{{\"status\":\"assessed\",\"venue\":\"pumpswap\",\"quote_input_raw\":{},\"sell_quote_net_raw\":{},\"quote_age_ms\":{},\"costs_complete\":{},\"route_return_pct\":{},\"round_trip_cost_fraction\":{},\"model_stressed_net_return_pct\":{},\"quote_model_eligible\":{},\"model_only\":true,\"live_execution_authorized\":false,\"reasons\":[{}]}}",
        pumpswap_quote.quote_input_raw,
        pumpswap_quote.sell_quote_net_raw,
        pumpswap_quote.quote_age_ms,
        pumpswap_quote.costs_complete,
        pumpswap_assessment.route_return_pct,
        pumpswap_cost,
        pumpswap_stressed,
        pumpswap_assessment.paper_model_eligible,
        pumpswap_reasons,
    );
    let request = PaperOpenRequest {
        idempotency_key: idempotency_key.clone(),
        mint: mint.to_string(),
        decision: initial_decision,
        entry_quote_price: entry_price,
        quote_age_ms: quote.age_ms,
        quote_fresh: quote.age_ms <= 3_000,
        fill_fraction,
        fee_fraction,
        slippage_fraction,
    };
    // Persist the observed PumpSwap pool identity for audit, but do not
    // authorize it as the PAPER fill route: the fill fields are sourced from
    // Jupiter. The worker predicate requires verified=true, which remains
    // disabled until the actual fill is priced from this same PumpSwap pool.
    let route_binding = verify_pumpswap_route_binding(
        pumpfun_pumpswap_quote,
        now_ms(),
        pumpswap_assessment.paper_model_eligible,
    );
    let route_binding_json = pumpswap_route_binding_json(&route_binding);
    let evidence = format!(
        "{{\"source\":\"conservative_dual_quote_paper_model\",\"fill_quote_venue\":\"jupiter\",\"pumpswap_quote_role\":\"independent_economic_gate_only\",\"calibration_mode\":{},\"candidate_observation_id\":\"{}\",\"quote_id\":{},\"quote_age_ms\":{},\"quote_size_lamports\":{},\"buy_output_raw\":{},\"sell_output_lamports\":{},\"network_fees_complete\":true,\"transfer_fee_complete\":true,\"quote_only\":true,\"indicative_only\":true,\"transaction_built\":false,\"simulated\":false,\"execution_ready\":false,\"model_only\":true,\"live_execution_authorized\":false,\"slippage_reserve_bps_per_leg\":50,\"round_trip_cost_fraction\":{},\"stressed_net_return_pct\":{},\"pumpswap_round_trip_quote_assessment\":{},\"quant_pipeline\":{},\"execution_route\":{},\"strategy_route\":{}}}",
        build.input.calibration_mode_allowed, candidate_observation_id, quote.quote_id, quote.age_ms, quote.quote_size_lamports,
        quote.buy_output_raw, quote.sell_output_lamports,
        round_trip_cost_fraction, actual_stressed_net_return_pct,
        &pumpswap_assessment_json, &quant_pipeline_json, &route_binding_json, &route_binding_json,
    );
    match book.open_adaptive_persisted(
        runtime, &build.input, SetupKey { regime, setup }, client, account_id,
        request, &evidence, env!("CARGO_PKG_VERSION"), quant_expected,
        // The bootstrap lane state is threaded through the candidate
        // preselection path, not this legacy model-fill helper (no
        // live callers); the lane stays closed here.
        false,
    ) {
        Ok(fill) => Ok(Some(fill.position_id)),
        Err(error) if error.contains("adaptive_strategy_did_not_authorize_entry") => Ok(None),
        Err(error) if error.contains("strategy_input_missing_components") => Ok(None),
        Err(error) => Err(format!("paper_entry_persist_or_gate:{error}")),
    }
}

#[derive(Clone, Debug)]
struct TimedStrategyInputFetch {
    result: Result<String, String>,
    elapsed_us: Option<u64>,
}

fn load_candidate_strategy_inputs<F>(
    mints: &[String], concurrency: usize, fetch: F,
) -> HashMap<String, TimedStrategyInputFetch>
where
    F: Fn(&str) -> Result<String, String> + Sync,
{
    let concurrency = concurrency.clamp(1, 8);
    let mut seen = HashSet::new();
    let unique = mints.iter()
        .filter(|mint| seen.insert((*mint).clone()))
        .cloned()
        .collect::<Vec<_>>();
    let mut results = HashMap::with_capacity(unique.len());
    for batch in unique.chunks(concurrency) {
        let fetched = thread::scope(|scope| {
            let handles = batch.iter().map(|mint| {
                let mint = mint.clone();
                let fetch = &fetch;
                scope.spawn(move || {
                    let started = Instant::now();
                    let result = fetch(&mint);
                    (mint, result, started.elapsed().as_micros().min(u64::MAX as u128) as u64)
                })
            }).collect::<Vec<_>>();
            handles.into_iter().map(|handle| handle.join()).collect::<Vec<_>>()
        });
        for (index, result) in fetched.into_iter().enumerate() {
            match result {
                Ok((mint, envelope, elapsed_us)) => {
                    results.insert(mint, TimedStrategyInputFetch {
                        result: envelope, elapsed_us: Some(elapsed_us),
                    });
                }
                Err(_) => {
                    results.insert(batch[index].clone(), TimedStrategyInputFetch {
                        result: Err("strategy_input_fetch_worker_panicked".into()),
                        elapsed_us: None,
                    });
                }
            }
        }
    }
    results
}

/// Fresh decision-boundary quote with its complete execution tuple
/// (depth/cost/impacts from the same reserves, 2026-12-19).
#[derive(Clone, Copy, Debug, PartialEq)]
struct FreshDecisionQuote {
    sell_output_lamports: u64,
    age_ms: u64,
    sell_price_impact_pct: f64,
    buy_price_impact_pct: Option<f64>,
    round_trip_cost_fraction: Option<f64>,
    sell_depth_to_position_ratio: Option<f64>,
}

impl FreshDecisionQuote {
    fn usable(&self) -> bool {
        self.sell_output_lamports > 0 && self.age_ms <= 1_500
            && self.sell_price_impact_pct.is_finite()
            && self.sell_price_impact_pct >= 0.0
    }
    /// Diagnostic quote validation, decoupled from Enter: a fresh
    /// quote whose complete tuple passes the same bars the entry
    /// gates apply (depth >=2, cost <=0.20, impacts 3/5 pp).
    fn tuple_validates(&self) -> bool {
        self.usable()
            && self.sell_depth_to_position_ratio
                .map(|v| v.is_finite() && v >= 2.0).unwrap_or(false)
            && self.round_trip_cost_fraction
                .map(|v| v.is_finite() && (0.0..=0.20).contains(&v))
                .unwrap_or(false)
            && self.buy_price_impact_pct
                .map(|v| v.is_finite() && (0.0..=3.0).contains(&v))
                .unwrap_or(false)
            && self.sell_price_impact_pct <= 5.0
    }
}

/// A decision-boundary quote only refreshes the rugpull screen when
/// it is inside that screen's 1,500 ms freshness gate with a real
/// sell output and a finite impact. The api endpoints accept up to
/// 3,000 ms, so an Ok quote can still be unusable here; the other
/// venue must then be tried instead of keeping the stale screen
/// (2026-12-18). Gates unchanged.
fn pick_fresh_quote(
    first: Option<FreshDecisionQuote>,
    second: impl FnOnce() -> Option<FreshDecisionQuote>,
) -> Option<FreshDecisionQuote> {
    // Tuple-complete precedence (2026-12-22): a merely usable first
    // quote (Jupiter carries no depth) must not mask a complete
    // curve/PumpSwap tuple from the other venue. If neither tuple
    // validates, keep the first usable quote for the age/rugpull
    // refresh exactly as before; gates unchanged.
    if let Some(quote) = first {
        if quote.tuple_validates() {
            return Some(quote);
        }
    }
    match second() {
        Some(quote) if quote.tuple_validates() => Some(quote),
        second => match first {
            Some(quote) if quote.usable() => Some(quote),
            _ => match second {
                Some(quote) if quote.usable() => Some(quote),
                _ => first,
            },
        },
    }
}

/// Demand bars the strategy entry gate itself applies
/// (strategy.rs: organic_buyers_30s >= 8 and unique_buyers_5m >= 20).
/// A fresh quote cannot manufacture buyers: spending while demand is
/// below either bar (organic 3-7 passed the rugpull weak-demand
/// screen yet could never enter) burned the shared 75/90 s quote
/// window for the later coherent cycle (2026-12-19). Missing
/// behaviour values are unconfirmed demand, fail-closed.
fn decision_quote_demand_confirmed(
    organic_buyers_30s: Option<u32>, unique_buyers_5m: Option<u32>,
) -> bool {
    organic_buyers_30s.map(|v| v >= 8).unwrap_or(false)
        && unique_buyers_5m.map(|v| v >= 20).unwrap_or(false)
}

fn decision_quote_worth_spending(
    missing_evidence: &[&str], rugpull_could_unblock: bool, is_hot: bool,
    demand_confirmed: bool,
) -> bool {
    // Spend policy only; entry gates unchanged (2026-12-19).
    // Relaxed: subset of {fresh quote, cohort, token control} with
    // a relevant gap (fresh or token missing), OR a hot candidate
    // whose rugpull screen a fresh quote could unblock while fresh
    // or token evidence is missing. Duplicate spend is prevented
    // downstream, not here: one spender runtime
    // (PAPER_DECISION_QUOTE_SPENDER), the shared claim, and the
    // endpoint's >=75 s shared last-attempt gate.
    let fresh_missing = missing_evidence.iter().any(|entry|
        *entry == "fresh_size_specific_exit_quote_depth_and_all_in_costs");
    let token_missing = missing_evidence.iter().any(|entry|
        *entry == "complete_token_control_ownership_and_exit_risk");
    let relevant = fresh_missing || token_missing;
    // 2026-12-19: diagnostic spend in cycles that cannot pass
    // rugpull burned the shared 75/90 s window for the coherent
    // cycle. Real RPC only when a fresh quote could unblock;
    // persisted reuse (zero RPC) still serves other cycles.
    // Batch 50: the old {fresh, cohort, token} subset filter was
    // computed and discarded (`let _ = subset`); removed so the
    // code states the relaxed policy the comment describes.
    relevant && is_hot && rugpull_could_unblock && demand_confirmed
}

/// Batch 19 poller substitution: quote_validated stayed 0 because
/// the decision quote was never attempted -- organic never reached
/// 8 in the evidence population, so the spend gate never opened,
/// while the poller kept refreshing the same hot mint on its own
/// cadence. When unique >= 20 (the scarce coincidence input is
/// present), the stored quote is already poller-due (age >= 45 s,
/// the earliest hot due-override, or absent), and a fresh quote
/// could unblock rugpull, the decision endpoint attempt replaces
/// -- not adds to -- the poller attempt: the shared claim stamps
/// last_attempt_source=decision_endpoint with next_attempt +90 s
/// and both pollers' due-overrides exclude that source, so the
/// mint is not re-spent inside the window. Same claim, same
/// throttle, zero extra free-tier quota. Entry gates unchanged:
/// organic >= 8 is still required to enter; this only lets the
/// quote tuple validate and persist for the coherent cycle.
/// Batch 32: are critical fields a quote cannot supply actually
/// missing (None), as opposed to present-but-blocking gate values?
/// The batch-28 coverage guard keyed on the incomplete_* labels,
/// but those labels fire whenever behaviour/rugpull blocks for
/// any reason -- WeakOrganicDemand and SellQuoteStale included --
/// so production 2026-12-25 named coverage_cannot_unblock in
/// ~854 hot cycles/hour and the preparation substitution batch
/// 20/21 built never fired again, even on coverage-complete
/// mints whose only missing fields were the sell-quote trio the
/// spend itself supplies. Judging the typed fields directly
/// keeps the batch-28 waste guard (None launch/token-control
/// fields from incomplete slot coverage still skip the spend)
/// without re-blocking preparation on gate values. Absent
/// behaviour/rugpull is missing, fail-closed. Demand counts and
/// the sell-quote trio/depth are excluded: demand is judged by
/// the preparation bars and the quote supplies the trio.
fn quote_preparation_coverage_fields_missing(
    behaviour: Option<&pumppilot_engine::behavior::LaunchBehaviour>,
    rugpull: Option<&pumppilot_engine::rugpull::RugpullSnapshot>,
) -> bool {
    let (Some(b), Some(r)) = (behaviour, rugpull) else {
        return true;
    };
    b.creator_prior_launches_60m.is_none()
        || b.creator_sold_within_60s.is_none()
        || b.creator_bundle_supply_pct.is_none()
        || b.first_block_external_buyers.is_none()
        || b.sniper_wallets_first_3_blocks.is_none()
        || b.top10_holder_pct.is_none()
        || b.wash_trade_suspected.is_none()
        || r.controls.mint_authority_active.is_none()
        || r.controls.freeze_authority_active.is_none()
        || r.controls.permanent_delegate.is_none()
        || r.controls.transfer_hook_present.is_none()
        || r.controls.default_frozen.is_none()
        || r.controls.non_transferable.is_none()
        || r.controls.transfer_fee_pct.is_none()
        || r.controls.metadata_mutable.is_none()
        || r.ownership.creator_sold_supply_pct_60s.is_none()
        || r.ownership.creator_sold_supply_pct_5m.is_none()
        || r.ownership.related_wallet_supply_pct.is_none()
        || r.ownership.related_wallet_sold_supply_pct_5m.is_none()
        || r.ownership.top1_holder_pct.is_none()
        || r.ownership.top5_holder_pct.is_none()
        || r.ownership.top10_holder_pct.is_none()
        || r.ownership.creator_funding_cluster_detected.is_none()
        || r.market.liquidity_now_quote.is_none()
        || r.market.liquidity_60s_ago_quote.is_none()
        || r.market.price_drawdown_60s_pct.is_none()
        || r.market.wash_trading_suspected.is_none()
}

fn decision_quote_poller_substitution_eligible(
    missing_evidence: &[&str], rugpull_could_unblock: bool,
    is_hot: bool, spender: bool, organic_buyers_30s: Option<u32>,
    unique_buyers_5m: Option<u32>,
    stored_sell_quote_age_ms: Option<u64>,
    coverage_fields_missing: bool,
) -> bool {
    let relevant = missing_evidence.iter().any(|entry|
        *entry == "fresh_size_specific_exit_quote_depth_and_all_in_costs"
        || *entry == "complete_token_control_ownership_and_exit_risk"
        || *entry == "execution_readiness"
        || *entry == "incomplete_execution_exit_depth_and_all_in_costs");
    let poller_due = stored_sell_quote_age_ms
        .map(|age| age >= 45_000).unwrap_or(true);
    // Organic unknown is fail-closed (no substitution), matching
    // demand confirmation; organic >= 8 takes the normal path.
    // Batch 20: decoupled from rugpull_could_unblock. Production
    // 2026-12-24: 96% of hot cycles were cannot_unblock (fields
    // no quote can supply), so the substitution never fired and
    // the execution tuple never validated -- when organic finally
    // crosses, two things would be missing at once. The attempt
    // still replaces the poller attempt under the shared claim
    // (zero extra quota), entry still needs organic >= 8.
    // Batch 21: preparation bar organic >= 2 with unique >= 20
    // (21 observed cycles vs 2 at >= 3): the quote fetch takes
    // ~12 s against a 3 s freshness gate, so preparation must
    // start before the spike, not during it. Preparation only;
    // entry bars and claim cadence unchanged.
    // Batch 28: measured waste -- the only mint over both bars
    // spent 309 preparation attempts (283 unavailable) while
    // launch/token-control fields were None from incomplete
    // slot coverage, so no quote could unblock it. Skip the
    // substitution until coverage completes those fields;
    // coverage claim priority (worker) is the root fix.
    // Batch 32: judged on the typed fields (see
    // quote_preparation_coverage_fields_missing), not the
    // incomplete_* labels, which also fire on present-but-
    // blocking gate values and re-blocked every preparation.
    let coverage_blocked =
        !rugpull_could_unblock && coverage_fields_missing;
    relevant && !coverage_blocked && is_hot && spender
        && organic_buyers_30s.map(|v| v >= 2).unwrap_or(false)
        && unique_buyers_5m.map(|v| v >= 20).unwrap_or(false)
        && poller_due
}

/// Why the decision quote was not spent, as a funnel blocker
/// counter (batch 19). Before this, decision_quote_attempts=0 was
/// indistinguishable from a broken producer; now every hot
/// evidence cycle that does not spend names the binding gate.
fn decision_quote_no_spend_reason(
    spender: bool, is_hot: bool, rugpull_could_unblock: bool,
    organic_buyers_30s: Option<u32>, unique_buyers_5m: Option<u32>,
    missing_evidence: &[&str], coverage_fields_missing: bool,
) -> Option<&'static str> {
    // Batch 21: name the binding preparation gate. Batch 28:
    // when launch/token-control fields are incomplete from slot
    // coverage and no quote can unblock, name that instead of
    // pretending the cycle was spendable. Batch 32: typed-field
    // judgement, same as the substitution guard; the label no
    // longer masks preparation-eligible cycles.
    let _ = missing_evidence;
    if spender && is_hot && !rugpull_could_unblock
        && coverage_fields_missing
    {
        return Some(
            "decision_quote_no_spend_coverage_cannot_unblock");
    }
    if !spender {
        return Some("decision_quote_no_spend_not_spender");
    }
    if !is_hot {
        return Some("decision_quote_no_spend_not_hot");
    }
    match (organic_buyers_30s, unique_buyers_5m) {
        (Some(organic), Some(unique)) if organic >= 8 && unique >= 20 => None,
        (Some(_), Some(unique)) if unique < 20 =>
            Some("decision_quote_no_spend_unique_below_20"),
        (Some(organic), Some(_)) if organic < 2 =>
            Some("decision_quote_no_spend_organic_below_2_preparation"),
        (Some(_), Some(_)) =>
            Some("decision_quote_no_spend_not_due_or_no_relevant_gap"),
        _ => Some("decision_quote_no_spend_demand_unknown"),
    }
}

/// Exactly one runtime spends decision quotes (the research /
/// calibration runtime; compose sets it). Fail-closed parse:
/// anything but explicit true/1 means do not call.
fn decision_quote_spender_enabled(value: Option<&str>) -> bool {
    matches!(value, Some("true") | Some("1"))
}

/// Batch 50: research max position after the exit-reliability
/// multiplier and the OOS allocator cap. The research lot is the
/// exact quote size: the pre-multiplier max already equals that
/// lot, so any calibrated multiplier < 1 pushed the max below
/// `size_research_only`'s exact minimum and became a permanent
/// veto for the bucket (a probability LCB cannot scale a fixed
/// lot; the expected-net gate above is the binding control and
/// still rejects non-positive outcomes). Floor the multiplier's
/// effect at the quote lot when the pre-multiplier max funded
/// it. The allocator cap is a capital limit, not a probability:
/// it still applies after the floor and can still veto.
fn research_max_position_sol(
    pre_multiplier_max_sol: f64, quant_exit_risk_multiplier: f64,
    quant_allocator_cap_sol: Option<f64>, quote_capacity_sol: f64,
) -> f64 {
    let scaled = pre_multiplier_max_sol * quant_exit_risk_multiplier;
    let floored = if pre_multiplier_max_sol >= quote_capacity_sol {
        scaled.max(quote_capacity_sol)
    } else {
        scaled
    };
    floored.min(quant_allocator_cap_sol.unwrap_or(f64::INFINITY))
}

/// Circularity break (2026-12-19): adapt Err where the only hard
/// missing component is execution_readiness (plus incomplete_*
/// field detail) on a hot candidate whose rugpull screen a fresh
/// quote could unblock. Spending then re-adapting once can close
/// the loop; any other hard missing component cannot.
fn decision_quote_adapt_retry_eligible(
    missing: &[&str], is_hot: bool, rugpull_could_unblock: bool,
    spender: bool, demand_confirmed: bool,
) -> bool {
    if !is_hot || !rugpull_could_unblock || !spender || !demand_confirmed {
        return false;
    }
    let mut execution_gap = false;
    for entry in missing {
        match *entry {
            "execution_readiness"
            | "incomplete_execution_exit_depth_and_all_in_costs" => {
                execution_gap = true;
            }
            name if name.starts_with("incomplete_") => {}
            _ => return false,
        }
    }
    execution_gap
}

/// Venue-aware fresh decision quote fetch shared by the Ok-path
/// spend and the adapt-Err circularity retry. Known curve/PumpSwap
/// venue: curve producer only (Jupiter cannot route it). Otherwise
/// Jupiter first, curve fallback. Mint/size contract and honest
/// age are enforced; a mismatched or future-dated quote is None.
/// Batch 28 two-stage evidence slimming: digesting only the
/// collector envelope still left 18 persist failures
/// (candidate_evidence_too_large) in the richest cycles, exactly
/// when quote_validated fired. Digest sections in order until
/// under the API cap; audit-only sections, gates already judged
/// on the full values before this point.
fn slim_evidence_json(mut evidence_json: String, sections: &[&str]) -> String {
    for section in sections {
        if evidence_json.len() <= 44 * 1024 {
            break;
        }
        if section.len() < 128 || !evidence_json.contains(section) {
            continue;
        }
        let digest = section.bytes().fold(0xcbf29ce484222325u64, |h, b| {
            (h ^ b as u64).wrapping_mul(0x100000001b3)
        });
        let slim = format!(
            "{{\"status\":\"digest_only\",\"bytes\":{},\"fnv1a64\":\"{:016x}\"}}",
            section.len(), digest
        );
        evidence_json = evidence_json.replace(section, &slim);
    }
    evidence_json
}

fn fetch_fresh_decision_quote(
    client: &PaperLedgerClient, mint: &str, quote_size_lamports: u64,
    venue_quote_first: bool, substitution: bool, demand_confirmed: bool,
) -> Option<FreshDecisionQuote> {
    let curve_quote = |client: &PaperLedgerClient| client
        .paper_curve_round_trip_quote(
            mint, quote_size_lamports, substitution, demand_confirmed)
        .ok()
        .filter(|quote| quote.mint == mint
            && quote.quote_size_lamports == quote_size_lamports)
        .and_then(|quote| {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let honest_age = match quote.observed_at_ms {
                Some(observed) if observed <= now_ms + 250 =>
                    quote.age_ms.max(now_ms.saturating_sub(observed)),
                Some(_) => return None,
                None => quote.age_ms,
            };
            Some((quote, honest_age))
        })
        .map(|(quote, honest_age)| FreshDecisionQuote {
            sell_output_lamports: quote.sell_output_lamports,
            age_ms: honest_age,
            sell_price_impact_pct: quote.sell_price_impact_pct,
            buy_price_impact_pct: quote.buy_price_impact_pct,
            round_trip_cost_fraction: quote.round_trip_cost_fraction,
            sell_depth_to_position_ratio:
                quote.sell_depth_to_position_ratio,
        });
    let jupiter_quote = |client: &PaperLedgerClient| client
        .paper_round_trip_quote(mint, quote_size_lamports, 3)
        .ok()
        .filter(|quote| quote.mint == mint
            && quote.quote_size_lamports == quote_size_lamports)
        .map(|quote| FreshDecisionQuote {
            sell_output_lamports: quote.sell_output_lamports,
            age_ms: quote.age_ms,
            sell_price_impact_pct: quote.sell_price_impact_pct,
            buy_price_impact_pct: Some(quote.buy_price_impact_pct),
            round_trip_cost_fraction: jupiter_round_trip_cost_fraction(
                &quote, quote_size_lamports as f64),
            sell_depth_to_position_ratio: None,
        });
    if substitution {
        // Batch 19: substitution replaces the curve/PumpSwap
        // poller attempt only; Jupiter is a separate gateway and
        // asking it would add spend, so curve endpoint only.
        curve_quote(client)
    } else if venue_quote_first {
        // Curve first, but a stale/unusable curve quote (e.g. the
        // mint graduated) must not block a usable Jupiter quote.
        pick_fresh_quote(curve_quote(client), || jupiter_quote(client))
    } else {
        pick_fresh_quote(jupiter_quote(client), || curve_quote(client))
    }
}

/// Named rugpull blockers with values, for the could_unblock=false
/// case that previously hid which field kept the screen closed.
fn rugpull_blocker_log(
    mint: &str, snapshot: &pumppilot_engine::rugpull::RugpullSnapshot,
) -> String {
    let assessment = pumppilot_engine::rugpull::assess_rugpull(snapshot);
    let flags = assessment.flags.iter()
        .map(|flag| format!("{flag:?}")).collect::<Vec<_>>().join(",");
    format!(
        "paper_runtime_rugpull_blockers mint={} flags=[{}] coverage_pct={}          observed_at_ms={} mint_authority={:?} freeze_authority={:?}          permanent_delegate={:?} transfer_hook={:?} default_frozen={:?}          non_transferable={:?} transfer_fee_pct={:?}          funding_cluster={:?} sell_quote_available={:?}          organic_buyers_30s={:?} related_wallet_supply_pct={:?}          top1={:?} top5={:?} top10={:?} creator_sold_60s={:?}          creator_sold_5m={:?} related_sold_5m={:?}          sell_quote_age_ms={:?} sell_impact_pct={:?} depth_ratio={:?}          liquidity_now={:?} liquidity_60s_ago={:?} drawdown_60s={:?}          wash={:?} feed_gap={}",
        &mint[..mint.len().min(10)], flags, assessment.data_coverage_pct,
        snapshot.observed_at_ms,
        snapshot.controls.mint_authority_active,
        snapshot.controls.freeze_authority_active,
        snapshot.controls.permanent_delegate,
        snapshot.controls.transfer_hook_present,
        snapshot.controls.default_frozen,
        snapshot.controls.non_transferable,
        snapshot.controls.transfer_fee_pct,
        snapshot.ownership.creator_funding_cluster_detected,
        snapshot.market.sell_quote_available,
        snapshot.market.organic_buyers_30s,
        snapshot.ownership.related_wallet_supply_pct,
        snapshot.ownership.top1_holder_pct,
        snapshot.ownership.top5_holder_pct,
        snapshot.ownership.top10_holder_pct,
        snapshot.ownership.creator_sold_supply_pct_60s,
        snapshot.ownership.creator_sold_supply_pct_5m,
        snapshot.ownership.related_wallet_sold_supply_pct_5m,
        snapshot.market.sell_quote_age_ms,
        snapshot.market.sell_price_impact_pct,
        snapshot.market.sell_depth_to_position_ratio,
        snapshot.market.liquidity_now_quote,
        snapshot.market.liquidity_60s_ago_quote,
        snapshot.market.price_drawdown_60s_pct,
        snapshot.market.wash_trading_suspected,
        snapshot.market.feed_gap_detected,
    )
}

/// Pre-persist non-hot WATCH records in parallel (2026-12-19).
/// Hot candidates keep their in-loop persist so they are evaluated
/// first; non-hot watch rows are idempotent by preselection_id and
/// their sequential HTTP persists previously delayed the hot set.
/// Returns the preselection ids durably persisted; failures are
/// retried inline by the main loop, surfacing the same error.
fn prepersist_nonhot_watch(
    client: &PaperLedgerClient, account_id: &str, candidates: &[&str],
    concurrency: usize,
) -> HashSet<String> {
    let jobs = candidates.iter()
        .filter(|object| json_field(object, "state")
            != Some("awaiting_engine_input"))
        .filter_map(|object| {
            let mint = json_field(object, "mint")?.to_owned();
            let state = json_field(object, "state")?.to_owned();
            let score = json_field(object, "preselection_score")?
                .parse::<u8>().ok()?;
            let flow = json_field(object, "dual_provider_flow_events")?
                .parse::<u32>().ok()?;
            let buyers = json_field(object, "unique_buyers_5m")?
                .parse::<u32>().ok()?;
            let sellers = json_field(object, "unique_sellers_5m")?
                .parse::<u32>().ok()?;
            let candles = json_field(object, "candles_1m_count")?
                .parse::<u32>().ok()?;
            let age = match json_field(object, "market_data_age_ms") {
                Some("null") => None,
                Some(value) => Some(value.parse::<u64>().ok()?),
                None => return None,
            };
            let last_seen = json_field(object, "last_seen_at_ms")?
                .parse::<u64>().ok()?;
            let readiness = json_raw_value(object, "readiness_evidence")
                .filter(|v| v.starts_with('{') && v.ends_with('}'))?;
            let missing = json_raw_value(object, "missing_evidence")
                .filter(|v| v.starts_with('[') && v.ends_with(']'))?;
            let curve_quote = json_raw_value(object, "pumpfun_curve_quote")
                .filter(|v| v.starts_with('{') && v.ends_with('}'))
                .unwrap_or("null");
            let pumpswap_quote =
                json_raw_value(object, "pumpfun_pumpswap_quote")
                    .filter(|v| v.starts_with('{') && v.ends_with('}'))
                    .unwrap_or("null");
            let readiness_evidence = format!(
                "{{\"base\":{},\"pumpfun_pumpswap_quote\":{}}}",
                audit_safe_collector_envelope(readiness), pumpswap_quote);
            let preselection_id = preselection_observation_id(
                &mint, &state, score, flow, buyers, sellers, candles,
                age, last_seen, readiness, missing, curve_quote,
                pumpswap_quote);
            Some((mint, preselection_id, state, score, flow, buyers,
                  sellers, candles, age, readiness_evidence,
                  missing.to_owned(), curve_quote.to_owned()))
        })
        .collect::<Vec<_>>();
    let mut persisted_ids = HashSet::new();
    for batch in jobs.chunks(concurrency.clamp(1, 8)) {
        let results = thread::scope(|scope| {
            let handles = batch.iter().map(|job| {
                scope.spawn(move || {
                    client.record_candidate_preselection_watch(
                        account_id, &job.0, &job.1, &job.2, job.3,
                        job.4, job.5, job.6, job.7, job.8, &job.9,
                        &job.10, &job.11, now_ms())
                        .map(|_| job.1.clone())
                })
            }).collect::<Vec<_>>();
            handles.into_iter().map(|h| h.join()).collect::<Vec<_>>()
        });
        for result in results {
            if let Ok(Ok(id)) = result {
                persisted_ids.insert(id);
            }
        }
    }
    persisted_ids
}

/// One candidate's durable decision persist plus its optional
/// localnet intent, as an owned job (2026-12-23). Hot candidates
/// run this on a spawned thread so the first hot mint's HTTP
/// persist/intent round-trips no longer block evaluation of the
/// second hot mint (whose evidence ages meanwhile); the learner
/// itself stays sequential on the main thread. Order inside the
/// job is unchanged: the strategy observation is durable before
/// any intent is created, PumpSwap is preferred, and the Pump
/// curve fallback only runs when no PumpSwap intent queued.
/// Non-hot entry candidates run the same job inline.
/// One bootstrap-shadow eligibility measurement (P2) carried by a
/// persist job: the decision's shape plus the veto codes and the
/// compact evidence document the shadow endpoint stores.
struct BootstrapShadowJob {
    veto_codes: Vec<&'static str>,
    evidence_json: String,
    action: String,
    score: u8,
    stages_passed: u32,
    stages_total: u32,
}

struct HotPersistIntentJob {
    account_id: String,
    mint: String,
    observation_id: String,
    decision_json: String,
    evidence_json: String,
    source_envelope: String,
    pumpswap_assessment_json: String,
    pumpfun_pumpswap_quote: String,
    pumpfun_curve_quote: String,
    trace_id: String,
    /// When the strategy decision was final; decision->intent
    /// latency is measured from here to the intent being queued.
    decision_ready_at: Instant,
    entry_candidate: bool,
    pump_fallback_eligible: bool,
    quote_size_lamports: u64,
    /// Bootstrap shadow assessment (P2): the veto codes when the final
    /// decision's only blockers were the unproven-edge annotations,
    /// with a compact evidence document. The job persists the
    /// measurement right after the decision itself; it never
    /// influences whether an intent is created.
    bootstrap_shadow: Option<BootstrapShadowJob>,
    /// Cohort label for the localnet intent (P1/P3): Bootstrap only
    /// when the lane was open for this decision and it was
    /// shadow-eligible; Normal otherwise.
    bootstrap_cohort: pumppilot_engine::bootstrap::CohortSource,
}

struct HotPersistIntentOutcome {
    intent_queued: bool,
    decision_to_intent_us: Option<u64>,
}

fn decision_to_intent_log_line(
    trace_id: &str, venue: &str, duration_us: u64, observation_id: &str,
) -> String {
    format!(
        "paper_runtime_trace_stage trace_id={} stage=decision_to_intent venue={} duration_us={} observation_id={}",
        trace_id, venue, duration_us, observation_id
    )
}

fn execute_hot_persist_intent_job(
    client: &PaperLedgerClient, job: HotPersistIntentJob,
) -> Result<HotPersistIntentOutcome, String> {
    let persist_started = Instant::now();
    let persist_result = client.record_candidate_strategy_decision(
        &job.account_id, &job.mint, &job.observation_id,
        &job.decision_json, &job.evidence_json, now_ms(),
    );
    let persist_duration_us = persist_started.elapsed().as_micros();
    match persist_result {
        Ok(()) => eprintln!(
            "paper_runtime_trace_stage trace_id={} stage=observation_persist duration_us={} observation_id={}",
            job.trace_id, persist_duration_us, job.observation_id),
        Err(error) => {
            eprintln!(
                "paper_runtime_trace_stage trace_id={} stage=observation_persist_failed duration_us={} observation_id={}",
                job.trace_id, persist_duration_us, job.observation_id);
            return Err(format!("candidate_decision_persist:{error}"));
        }
    }
    let mut outcome = HotPersistIntentOutcome {
        intent_queued: false,
        decision_to_intent_us: None,
    };
    // Bootstrap shadow (P2): record the eligibility measurement once
    // the decision itself is durable. Best-effort by design — a failed
    // shadow write loses one measurement, never the decision, and it
    // must not fail the job or block the intent path.
    if let Some(shadow) = &job.bootstrap_shadow {
        match client.record_bootstrap_shadow_observation(
            &job.account_id, &job.observation_id, &job.mint,
            &shadow.action, shadow.score, shadow.stages_passed, shadow.stages_total,
            &shadow.veto_codes, &shadow.evidence_json, now_ms(),
        ) {
            Ok(_) => eprintln!(
                "paper_runtime_bootstrap_shadow_recorded mint={} observation_id={}",
                &job.mint[..job.mint.len().min(10)], job.observation_id),
            Err(error) => eprintln!(
                "paper_runtime_bootstrap_shadow_persist_failed mint={} error={}",
                &job.mint[..job.mint.len().min(10)], safe_heartbeat_error(&error.to_string())),
        }
    }
    if job.entry_candidate {
        // Route identity is re-verified at intent time, not at
        // decision time: a quote that aged past its bound while
        // the job waited fails closed here.
        let route_binding = verify_pumpswap_route_binding(
            &job.pumpfun_pumpswap_quote, now_ms(), true);
        if !route_binding.source_verified || !route_binding.route_identity_verified
            || route_binding.pool.is_empty() || route_binding.slot == 0
            || route_binding.quote_input_raw != job.quote_size_lamports {
            eprintln!("paper_runtime_localnet_intent_deferred mint={} reason=pumpswap_route_identity_unverified",
                &job.mint[..job.mint.len().min(10)]);
        } else if !pumpswap_localnet_api_preconditions_met(&job.pumpfun_pumpswap_quote) {
            // Batch 50: the API would 409 this intent (Token-2022
            // mint or non-zero transfer fee); defer softly so the
            // curve fallback below still gets its chance.
            eprintln!("paper_runtime_localnet_intent_deferred mint={} reason=pumpswap_localnet_api_preconditions_unmet",
                &job.mint[..job.mint.len().min(10)]);
        } else {
            client.record_localnet_candidate_intent(
                &job.account_id, &job.mint, &job.observation_id, &job.source_envelope,
                "pumpswap", &route_binding.pool, route_binding.slot, route_binding.observed_at_ms,
                route_binding.quote_input_raw, &job.pumpswap_assessment_json,
                job.bootstrap_cohort,
            ).map_err(|error| format!("localnet_candidate_intent_persist:{error}"))?;
            outcome.intent_queued = true;
            outcome.decision_to_intent_us = Some(job.decision_ready_at.elapsed()
                .as_micros().min(u64::MAX as u128) as u64);
            eprintln!("{}", decision_to_intent_log_line(
                &job.trace_id, "pumpswap",
                outcome.decision_to_intent_us.unwrap_or(0), &job.observation_id));
            eprintln!("paper_runtime_localnet_intent_queued venue=pumpswap mint={} pool={} observation_id={}",
                &job.mint[..job.mint.len().min(10)], route_binding.pool, job.observation_id);
        }
    }
    // Pump curve is evaluated independently and remains a safe fallback
    // when PumpSwap economics or route identity do not pass. Prefer a
    // valid PumpSwap intent when both venues are independently eligible.
    if job.pump_fallback_eligible && !outcome.intent_queued
        && pump_curve_localnet_intent_eligible(&job.decision_json) {
        match pump_curve_localnet_assessment(&job.pumpfun_curve_quote, now_ms()) {
            Some((curve, slot, observed_at_ms, quote_input, assessment_json)) => {
                client.record_localnet_candidate_intent(
                    &job.account_id, &job.mint, &job.observation_id, &job.source_envelope,
                    "pump", &curve, slot, observed_at_ms, quote_input, &assessment_json,
                    job.bootstrap_cohort,
                ).map_err(|error| format!("pump_curve_localnet_intent_persist:{error}"))?;
                outcome.intent_queued = true;
                outcome.decision_to_intent_us = Some(job.decision_ready_at.elapsed()
                    .as_micros().min(u64::MAX as u128) as u64);
                eprintln!("{}", decision_to_intent_log_line(
                    &job.trace_id, "pump",
                    outcome.decision_to_intent_us.unwrap_or(0), &job.observation_id));
                eprintln!("paper_runtime_localnet_intent_queued venue=pump mint={} curve={} observation_id={}",
                    &job.mint[..job.mint.len().min(10)], curve, job.observation_id);
            }
            None => eprintln!("paper_runtime_localnet_intent_deferred venue=pump mint={} reason=curve_quote_not_localnet_eligible",
                &job.mint[..job.mint.len().min(10)]),
        }
    }
    Ok(outcome)
}

/// Join spawned hot persist/intent jobs at cycle end. Their
/// outcomes merge into the funnel exactly like the previous inline
/// path (intent stage, persist-failure blocker, first error), so
/// moving the work off the hot evaluation path changes timing,
/// not accounting.
fn join_hot_persist_intent_jobs(
    handles: Vec<thread::JoinHandle<Result<HotPersistIntentOutcome, String>>>,
    hot_funnel: &mut DecisionFunnel,
    cycle_funnel: &mut DecisionFunnel,
    first_error: &mut Option<String>,
    decision_to_intent_samples_us: &mut Vec<u64>,
) {
    for handle in handles {
        match handle.join() {
            Ok(Ok(outcome)) => {
                if outcome.intent_queued {
                    hot_funnel.record_stage(FunnelStage::LocalnetIntentQueued);
                    cycle_funnel.record_stage(FunnelStage::LocalnetIntentQueued);
                }
                if let Some(duration_us) = outcome.decision_to_intent_us {
                    decision_to_intent_samples_us.push(duration_us);
                }
            }
            Ok(Err(error)) => {
                hot_funnel.record_blocker("candidate_persist_failed");
                cycle_funnel.record_blocker("candidate_persist_failed");
                eprintln!(
                    "paper_runtime_candidate_persist_failed error={}",
                    safe_heartbeat_error(&error));
                if first_error.is_none() {
                    *first_error = Some(error);
                }
            }
            Err(_) => {
                hot_funnel.record_blocker("candidate_persist_failed");
                cycle_funnel.record_blocker("candidate_persist_failed");
                if first_error.is_none() {
                    *first_error = Some(
                        "candidate_persist_intent_worker_panicked".into());
                }
            }
        }
    }
}

fn process_candidate_preselection(
    client: &PaperLedgerClient, account_id: &str,
    runtime: &mut AdaptiveNetEdgeRuntime, calibration_mode_allowed: bool,
    bootstrap_lane_open: bool,
    curve_mirror: &CurveMirror, trade_event_cursor: Option<(u64, u64, u32)>,
    mirror_observations_valid: bool,
) -> Result<(usize, Option<String>), String> {
    let candidate_batch_size: usize = env::var("PAPER_CANDIDATE_BATCH_SIZE")
        .unwrap_or_else(|_| "20".into()).parse()
        .map_err(|_| "invalid_candidate_batch_size")?;
    if !(1..=50).contains(&candidate_batch_size) {
        return Err("candidate_batch_size_must_be_1_to_50".into());
    }
    let intake_started = Instant::now();
    let queue_fetch_started = Instant::now();
    let body = client.candidate_queue(candidate_batch_size)
        .map_err(|e| format!("candidate_queue_fetch:{e}"))?;
    let queue_fetch_ms = queue_fetch_started.elapsed().as_millis();
    if json_field(&body, "entry_authorization_supported") != Some("false") {
        return Err("candidate_queue_authorization_contract_violation".into());
    }
    let mut candidates = candidate_objects(&body)?;
    // Hot-first intake (2026-12-19): the hot set is evaluated and
    // quote-spent before the other 18 candidates' persists and
    // envelope fetches age its evidence. Stable within each class,
    // so learner evaluation order stays deterministic.
    candidates.sort_by_key(|object| {
        if json_field(object, "state") == Some("awaiting_engine_input") {
            0
        } else {
            1
        }
    });
    let strategy_input_concurrency: usize = env::var("PAPER_STRATEGY_INPUT_FETCH_CONCURRENCY")
        .unwrap_or_else(|_| "4".into()).parse()
        .map_err(|_| "invalid_strategy_input_fetch_concurrency")?;
    if !(1..=8).contains(&strategy_input_concurrency) {
        return Err("strategy_input_fetch_concurrency_must_be_1_to_8".into());
    }
    // Fetch hot envelopes first, evaluate hot on the single mutable
    // learner, then fetch the rest: prefetching all 20 first aged
    // hot evidence by the non-hot assembly time (2026-12-19).
    let candidate_mints = candidates.iter()
        .filter_map(|object| json_field(object, "mint").map(str::to_owned))
        .collect::<Vec<_>>();
    let hot_mints = candidates.iter()
        .filter(|object| json_field(object, "state")
            == Some("awaiting_engine_input"))
        .filter_map(|object| json_field(object, "mint").map(str::to_owned))
        .collect::<Vec<_>>();
    let nonhot_mints = candidates.iter()
        .filter(|object| json_field(object, "state")
            != Some("awaiting_engine_input"))
        .filter_map(|object| json_field(object, "mint").map(str::to_owned))
        .collect::<Vec<_>>();
    let prefetch_started = Instant::now();
    let mut source_envelopes = load_candidate_strategy_inputs(
        &hot_mints, strategy_input_concurrency,
        |mint| client.strategy_input_evidence(mint, account_id).map_err(|error| error.to_string()),
    );
    let hot_prefetch_ms = prefetch_started.elapsed().as_millis();
    let mut nonhot_prefetch_ms = 0u128;
    let mut nonhot_prefetched = false;
    // Non-hot WATCH prepersist runs after the hot set is evaluated
    // (at the hot->non-hot transition below, alongside the deferred
    // non-hot persists): running it between the hot prefetch and the
    // hot evaluation aged hot evidence by the whole parallel watch
    // persist (2026-12-19). Persistence semantics are unchanged:
    // same ids, still before any non-hot candidate is evaluated, so
    // the inline retry of a failed prepersist is preserved.
    let mut prepersisted_watch: HashSet<String> = HashSet::new();
    let mut watch_prepersist_ms = 0u128;
    let deferred_decision_persists: std::cell::RefCell<Vec<(
        String, String, String, String, u64, String)>> =
        std::cell::RefCell::new(Vec::new());
    // Account snapshot: at most one fetch per cycle, shared by every
    // entry candidate (see CycleAccountSnapshot).
    let cycle_account_snapshot =
        std::cell::RefCell::new(CycleAccountSnapshot::new());
    let cycle_exit_reliability = std::cell::RefCell::new(
        None::<Result<pumppilot_engine::paper_snapshot::ExitReliabilitySnapshot, String>>
    );
    let cycle_oos_exit_reliability = std::cell::RefCell::new(
        None::<Result<pumppilot_engine::paper_snapshot::ExitReliabilitySnapshot, String>>
    );
    let cycle_quant_research = std::cell::RefCell::new(
        None::<Result<QuantResearchEvidence, String>>
    );
    let cycle_strategy_health = std::cell::RefCell::new(None::<Result<String, String>>);
    // Hot persist/intent jobs spawned off the evaluation path;
    // joined after the loop so no hot mint waits on another's HTTP.
    let hot_persist_intent_jobs: std::cell::RefCell<Vec<
        thread::JoinHandle<Result<HotPersistIntentOutcome, String>>>> =
        std::cell::RefCell::new(Vec::new());
    let mut decision_to_intent_samples_us: Vec<u64> = Vec::new();
    let mut hot_processing_ms = 0u128;
    let candidate_processing_started = Instant::now();
    let quote_size_lamports: u64 = env::var("PAPER_QUOTE_SIZE_LAMPORTS")
        .unwrap_or_else(|_| "30000000".into()).parse()
        .map_err(|_| "invalid_paper_quote_size_lamports")?;
    if quote_size_lamports == 0 { return Err("paper_quote_size_must_be_positive".into()); }
    let decision_quote_spender = decision_quote_spender_enabled(
        env::var("PAPER_DECISION_QUOTE_SPENDER").ok().as_deref());
    let mut persisted = 0usize;
    let mut first_error: Option<String> = None;
    let mut cycle_funnel = DecisionFunnel::default();
    // Hot set (awaiting_engine_input, capped at 4) is the only subset that
    // can hold simultaneously fresh evidence; funnel it separately so
    // production can tell hot blockers from the other 16 candidates.
    let mut hot_funnel = DecisionFunnel::default();
    for object in &candidates {
        let object = *object;
        let candidate_is_hot = json_field(object, "state") == Some("awaiting_engine_input");
        if !candidate_is_hot && !nonhot_prefetched {
            hot_processing_ms =
                candidate_processing_started.elapsed().as_millis();
            let nonhot_started = Instant::now();
            source_envelopes.extend(load_candidate_strategy_inputs(
                &nonhot_mints, strategy_input_concurrency,
                |mint| client.strategy_input_evidence(mint, account_id)
                    .map_err(|error| error.to_string()),
            ));
            nonhot_prefetch_ms = nonhot_started.elapsed().as_millis();
            nonhot_prefetched = true;
            let watch_prepersist_started = Instant::now();
            prepersisted_watch = prepersist_nonhot_watch(
                client, account_id, &candidates,
                strategy_input_concurrency);
            watch_prepersist_ms =
                watch_prepersist_started.elapsed().as_millis();
        }
        let mint_hint = json_field(object, "mint").unwrap_or("unknown");
        let candidate_result = (|| -> Result<DecisionFunnel, String> {
        let mint = json_field(object, "mint").ok_or("candidate_missing_mint")?;
        let mut decision_funnel = DecisionFunnel::default();
        let mut sizing_policy_allowed = false;
        let mut sizing_policy_json = "{\"status\":\"not_assessed\",\"allowed\":false}".to_string();
        decision_funnel.record_stage(FunnelStage::Received);
        let curve_mirror_observation = build_curve_mirror_observation_if_valid(
            mirror_observations_valid, mint, curve_mirror, trade_event_cursor, now_ms(),
        );
        let curve_mirror_observation_json =
            curve_mirror_observation_json(curve_mirror_observation.as_ref());
        let curve_mirror_round_trip_json = curve_mirror_round_trip_json(
            mirror_observations_valid, mint, curve_mirror, trade_event_cursor, quote_size_lamports,
        );
        let state = json_field(object, "state").ok_or("candidate_missing_state")?;
        let score = json_field(object, "preselection_score").ok_or("candidate_missing_score")?
            .parse::<u8>().map_err(|_| "candidate_invalid_score")?;
        let flow = json_field(object, "dual_provider_flow_events").ok_or("candidate_missing_flow_count")?
            .parse::<u32>().map_err(|_| "candidate_invalid_flow_count")?;
        let buyers = json_field(object, "unique_buyers_5m").ok_or("candidate_missing_buyers")?
            .parse::<u32>().map_err(|_| "candidate_invalid_buyers")?;
        let sellers = json_field(object, "unique_sellers_5m").ok_or("candidate_missing_sellers")?
            .parse::<u32>().map_err(|_| "candidate_invalid_sellers")?;
        let candles = json_field(object, "candles_1m_count").ok_or("candidate_missing_candles")?
            .parse::<u32>().map_err(|_| "candidate_invalid_candles")?;
        let age = match json_field(object, "market_data_age_ms") {
            Some("null") => None,
            Some(value) => Some(value.parse::<u64>().map_err(|_| "candidate_invalid_market_age")?),
            None => return Err("candidate_missing_market_age".into()),
        };
        let last_seen = json_field(object, "last_seen_at_ms").ok_or("candidate_missing_last_seen")?
            .parse::<u64>().map_err(|_| "candidate_invalid_last_seen")?;
        let readiness_evidence = json_raw_value(object, "readiness_evidence")
            .filter(|value| value.starts_with('{') && value.ends_with('}'))
            .ok_or("candidate_missing_readiness_evidence")?;
        let missing_evidence = json_raw_value(object, "missing_evidence")
            .filter(|value| value.starts_with('[') && value.ends_with(']'))
            .ok_or("candidate_missing_evidence_gaps")?;
        let pumpfun_curve_quote = json_raw_value(object, "pumpfun_curve_quote")
            .filter(|value| value.starts_with('{') && value.ends_with('}'))
            .unwrap_or("null");
        let pumpfun_pumpswap_quote = json_raw_value(object, "pumpfun_pumpswap_quote")
            .filter(|value| value.starts_with('{') && value.ends_with('}'))
            .unwrap_or("null");
        // Keep the raw envelope untouched for typed decoding. Persist an audit-safe
        // copy because the API recursively rejects keys containing "authorization".
        let audit_readiness_evidence = audit_safe_collector_envelope(readiness_evidence);
        let candidate_readiness_evidence = format!(
            "{{\"base\":{},\"pumpfun_pumpswap_quote\":{}}}",
            audit_readiness_evidence, pumpfun_pumpswap_quote
        );
        let strategy_input_ready = json_field(object, "strategy_input_ready")
            .ok_or("candidate_missing_strategy_input_readiness")?;
        if !matches!(strategy_input_ready, "true" | "false")
            || json_field(object, "entry_authorized") != Some("false") {
            return Err("candidate_authorization_invariant_violation".into());
        }
        // Persist a deterministic WATCH record before the typed StrategyInput fetch.
        // If that fetch is unavailable, the research history still records the candidate and
        // exact evidence gaps; this fallback can never authorize a PAPER entry.
        let preselection_id = preselection_observation_id(
            mint, state, score, flow, buyers, sellers, candles, age, last_seen,
            readiness_evidence, missing_evidence, pumpfun_curve_quote, pumpfun_pumpswap_quote,
        );
        if !prepersisted_watch.contains(&preselection_id) {
            client.record_candidate_preselection_watch(
                account_id, mint, &preselection_id, state, score, flow, buyers, sellers,
                candles, age, &candidate_readiness_evidence, missing_evidence, pumpfun_curve_quote, now_ms(),
            ).map_err(|e| format!("candidate_watch_observation_persist:{e}"))?;
        }
        persisted += 1;
        // Pull the versioned source envelope and decode it through the typed Rust boundary.
        // Missing behaviour/rug/authority/exit/account data is preserved as missing.
        // This preselection observation records the decision; the separately gated
        // PaperBook entry boundary below owns any actual persisted PAPER position.
        let paper_entry_submitted = false;
        // A single malformed/missing candidate envelope must not abort the whole
        // batch before any WATCH decisions reach Neon. Convert source/adapter errors
        // into durable, explicitly blocked observations; never promote them to entries.
        let mut trace_id = "trace_unavailable".to_string();
        let mut strategy_input_fetch_us: Option<u64> = None;
        let mut collector_server_duration_ms: Option<u64> = None;
        let mut collector_server_timings = "{}".to_string();
        let mut collector_timestamp_clock_domains_json = "{}".to_string();
        let mut rust_decode_us: Option<u64> = None;
        let mut rust_adapter_initial_us: Option<u64> = None;
        let mut decision_quote_fetch_us: Option<u64> = None;
        let mut rust_decision_eval_us: Option<u64> = None;
        let mut rust_market_context_us: Option<u64> = None;
        let mut rust_round_trip_quote_us: Option<u64> = None;
        let mut rust_risk_budget_us: Option<u64> = None;
        let mut rust_strategy_input_refresh_us: Option<u64> = None;
        let mut refresh_trace_id = "none".to_string();
        let mut refresh_event_trace_digest = "none".to_string();
        let mut refresh_event_trace_json = "[]".to_string();
        let mut refresh_server_duration_ms: Option<u64> = None;
        let mut refresh_server_timings = "{}".to_string();
        let mut collector_request_received_at_ms: Option<u64> = None;
        let mut collector_request_received_monotonic_ns: Option<u64> = None;
        let mut collector_host_boot_id: Option<String> = None;
        let mut collector_time_namespace_id: Option<String> = None;
        let mut collector_generated_at_ms: Option<u64> = None;
        let mut collector_event_trace_status = "unknown".to_string();
        let mut collector_event_trace_digest = "none".to_string();
        let mut collector_event_trace_json = "[]".to_string();
        let mut collector_launch_slot_coverage_json =
            "{\"status\":\"unavailable_missing_envelope_field\"}".to_string();
        let candidate_compute_started = Instant::now();
        let evaluation = (|| -> Result<(String, String, String, String, String, String, Option<(String, String)>, Option<BootstrapShadowJob>, pumppilot_engine::bootstrap::CohortSource), String> {
            let fetch_result = source_envelopes.get(mint).cloned()
                .unwrap_or_else(|| TimedStrategyInputFetch {
                    result: Err("candidate_strategy_input_prefetch_missing".into()),
                    elapsed_us: None,
                });
            strategy_input_fetch_us = fetch_result.elapsed_us;
            let mut source_envelope = fetch_result.result
                .map_err(|error| format!("strategy_input_evidence_fetch:{error}"))?;
            if hot_envelope_needs_refetch(
                candidate_is_hot,
                json_field(&source_envelope, "generated_at_ms")
                    .and_then(|value| value.parse::<u64>().ok()),
                now_ms(),
            ) {
                let refetch_started = Instant::now();
                if let Ok(fresh_envelope) =
                    client.strategy_input_evidence(mint, account_id)
                {
                    source_envelope = fresh_envelope;
                    strategy_input_fetch_us = Some(
                        strategy_input_fetch_us.unwrap_or(0).saturating_add(
                            refetch_started.elapsed().as_micros()
                                .min(u64::MAX as u128) as u64));
                }
            }
            trace_id = json_field(&source_envelope, "trace_id")
                .filter(|value| value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit()))
                .unwrap_or("trace_unavailable")
                .to_string();
            collector_server_duration_ms = json_field(&source_envelope, "server_duration_ms")
                .and_then(|value| value.parse::<u64>().ok());
            collector_request_received_at_ms = json_field(&source_envelope, "request_received_at_ms")
                .and_then(|value| value.parse::<u64>().ok());
            collector_request_received_monotonic_ns = json_field(
                &source_envelope, "request_received_monotonic_ns")
                .and_then(|value| value.parse::<u64>().ok());
            collector_host_boot_id = json_field(
                &source_envelope, "monotonic_clock_host_boot_id")
                .filter(|value| *value != "null" && !value.is_empty())
                .map(str::to_string);
            collector_time_namespace_id = json_field(
                &source_envelope, "monotonic_clock_time_namespace_id")
                .filter(|value| *value != "null" && !value.is_empty())
                .map(str::to_string);
            collector_generated_at_ms = json_field(&source_envelope, "generated_at_ms")
                .and_then(|value| value.parse::<u64>().ok());
            collector_event_trace_status = json_field(&source_envelope, "event_trace_status")
                .unwrap_or("unknown").to_string();
            collector_event_trace_digest = json_field(&source_envelope, "event_trace_digest")
                .filter(|value| value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()))
                .unwrap_or("none").to_string();
            collector_event_trace_json = json_raw_value(&source_envelope, "event_trace")
                .filter(|value| value.starts_with('[') && value.ends_with(']'))
                .unwrap_or("[]").to_string();
            collector_launch_slot_coverage_json = json_raw_value(
                &source_envelope, "launch_slot_coverage")
                .filter(|value| value.starts_with('{') && value.ends_with('}'))
                .unwrap_or("{\"status\":\"unavailable_missing_envelope_field\"}").to_string();
            collector_server_timings = json_raw_value(&source_envelope, "server_timings_ms")
                .filter(|value| value.starts_with('{') && value.ends_with('}'))
                .unwrap_or("{}")
                .to_string();
            collector_timestamp_clock_domains_json = json_raw_value(
                &source_envelope, "trace_timestamp_clock_domains")
                .filter(|value| value.starts_with('{') && value.ends_with('}'))
                .unwrap_or("{}").to_string();
            // Do not spend Jupiter rate-limit capacity on candidates that the
            // typed StrategyInput and on-chain flow gates already reject.
            let mut quote_assessment_json = "{\"status\":\"not_requested_strategy_watch\",\"quote_model_eligible\":false,\"live_execution_authorized\":false}".to_string();
            let decode_started = Instant::now();
            let decoded_result = decode_collector_strategy_input_json(source_envelope.as_bytes(), mint);
            rust_decode_us = Some(decode_started.elapsed().as_micros()
                .min(u64::MAX as u128) as u64);
            let decoded = decoded_result
                .map_err(|error| format!("strategy_input_evidence_decode:{error:?}"))?;
            // Circularity break: execution_readiness missing only
            // because the quote is stale made adapt Err, and the
            // spend lived inside Ok, so nothing ever refreshed it.
            // Hot + could_unblock + spender: spend once, re-request
            // the envelope, re-adapt once. Any failure keeps the
            // original Err (fail-closed).
            let mut decision_quote_already_spent = false;
            let mut adapt_retry_fresh_quote: Option<FreshDecisionQuote> = None;
            let adapter_started = Instant::now();
            let mut adapted = adapt_collector_strategy_input(
                decoded.clone(), mint, now_ms());
            rust_adapter_initial_us = Some(adapter_started.elapsed().as_micros()
                .min(u64::MAX as u128) as u64);
            if let Err(CollectorAdapterError::MissingComponents(missing)) =
                &adapted
            {
                let could_unblock = decoded.parts.rugpull.as_ref()
                    .map(|rugpull| pumppilot_engine::rugpull::
                        fresh_sell_quote_could_unblock(rugpull))
                    .unwrap_or(false);
                // Demand from the decoded launch behaviour (the
                // same values adapt copies into build.input.behaviour
                // on the Ok path); absent behaviour never confirms.
                let demand_confirmed = decoded.parts.behaviour.as_ref()
                    .map(|behaviour| decision_quote_demand_confirmed(
                        behaviour.organic_buyers_30s,
                        behaviour.unique_buyers_5m))
                    .unwrap_or(false);
                let coverage_fields_missing =
                    quote_preparation_coverage_fields_missing(
                        decoded.parts.behaviour.as_ref(),
                        decoded.parts.rugpull.as_ref());
                let adapt_substitution =
                    decision_quote_poller_substitution_eligible(
                        missing, could_unblock, candidate_is_hot,
                        decision_quote_spender,
                        decoded.parts.behaviour.as_ref()
                            .and_then(|b| b.organic_buyers_30s),
                        decoded.parts.behaviour.as_ref()
                            .and_then(|b| b.unique_buyers_5m),
                        decoded.parts.rugpull.as_ref()
                            .and_then(|r| r.market.sell_quote_age_ms),
                        coverage_fields_missing);
                if !decision_quote_adapt_retry_eligible(
                    missing, candidate_is_hot, could_unblock,
                    decision_quote_spender, demand_confirmed)
                    && !adapt_substitution
                {
                    if let Some(reason) = decision_quote_no_spend_reason(
                        decision_quote_spender, candidate_is_hot,
                        could_unblock,
                        decoded.parts.behaviour.as_ref()
                            .and_then(|b| b.organic_buyers_30s),
                        decoded.parts.behaviour.as_ref()
                            .and_then(|b| b.unique_buyers_5m),
                        missing, coverage_fields_missing)
                    {
                        decision_funnel.record_blocker(reason);
                    }
                }
                if decision_quote_adapt_retry_eligible(
                    missing, candidate_is_hot, could_unblock,
                    decision_quote_spender, demand_confirmed)
                    || adapt_substitution
                {
                    let venue_quote_first =
                        pumpfun_pumpswap_quote != "null"
                        || pumpfun_curve_quote != "null";
                    let quote_fetch_started = Instant::now();
                    let adapt_retry_quote = fetch_fresh_decision_quote(
                        client, mint, quote_size_lamports,
                        venue_quote_first,
                        adapt_substitution && !demand_confirmed,
                        demand_confirmed);
                    let elapsed_us = quote_fetch_started.elapsed().as_micros()
                        .min(u64::MAX as u128) as u64;
                    decision_quote_fetch_us = Some(
                        decision_quote_fetch_us.unwrap_or(0).saturating_add(elapsed_us));
                    if adapt_retry_quote.is_some()
                    {
                        decision_quote_already_spent = true;
                        // Carry the spent quote into the Ok build
                        // below instead of discarding it (2026-12-19:
                        // re-adapted envelope aged past 1.5 s and
                        // stayed SellQuoteStale despite the spend).
                        adapt_retry_fresh_quote = adapt_retry_quote;
                        let refresh_started = Instant::now();
                        let refreshed_result =
                            client.strategy_input_evidence(mint, account_id);
                        rust_strategy_input_refresh_us = Some(refresh_started.elapsed()
                            .as_micros().min(u64::MAX as u128) as u64);
                        if let Ok(refreshed) = refreshed_result {
                            refresh_trace_id = json_field(&refreshed, "trace_id")
                                .filter(|value| value.len() == 32
                                    && value.bytes().all(|b| b.is_ascii_hexdigit()))
                                .unwrap_or("trace_unavailable").to_string();
                            refresh_event_trace_digest = json_field(
                                &refreshed, "event_trace_digest")
                                .filter(|value| value.len() == 64
                                    && value.bytes().all(|b| b.is_ascii_hexdigit()))
                                .unwrap_or("none").to_string();
                            refresh_event_trace_json = json_raw_value(
                                &refreshed, "event_trace")
                                .filter(|value| value.starts_with('[') && value.ends_with(']'))
                                .unwrap_or("[]").to_string();
                            refresh_server_duration_ms = json_field(
                                &refreshed, "server_duration_ms")
                                .and_then(|value| value.parse::<u64>().ok());
                            refresh_server_timings = json_raw_value(
                                &refreshed, "server_timings_ms")
                                .filter(|value| value.starts_with('{') && value.ends_with('}'))
                                .unwrap_or("{}").to_string();
                            if let Ok(redecoded) =
                                decode_collector_strategy_input_json(
                                    refreshed.as_bytes(), mint)
                            {
                                let readapted =
                                    adapt_collector_strategy_input(
                                        redecoded, mint, now_ms());
                                if readapted.is_ok() {
                                    source_envelope = refreshed;
                                    adapted = readapted;
                                }
                            }
                        }
                    }
                }
            }
            let mut fresh_venue_quotes: Option<(String, String)> = None;
            let mut quant_pipeline_json = "{\"status\":\"not_evaluated\",\"execution_semantics\":\"paper_model_intent_not_onchain_fill_probability\",\"live_execution_authorized\":false}".to_string();
            let (adapter_status, decision_json, pumpswap_assessment_json, bootstrap_shadow_job, bootstrap_cohort) = match adapted {
                Ok(mut build) => {
                    decision_funnel.record_stage(FunnelStage::EvidenceValidated);
                    // Attach confirmed CurveMirror state as provenance only. It is
                    // deliberately excluded from every strategy gate and quote model.
                    build.input.curve_mirror_observation = curve_mirror_observation.clone();
                    // Use the same restored, outcome-trained learner as the position supervisor.
                    // Regime is inferred from validated candles; setup IDs are stable pattern buckets.
                    let indicators = analyze_indicators(&build.input.candles);
                    let mut decision_quote_usable = false;
                    let mut decision_quote_tuple_validates = false;
                    let regime = indicators.as_ref().map(|value| value.regime as u8).unwrap_or(0);
                    let setup = adaptive_setup_bucket(&build.input.candles);
                    // The rugpull screen's sell-quote gate measures the stored Jupiter
                    // poller quote, so it almost always reports SellQuoteStale. Spend
                    // one fresh decision-boundary quote only when it is the sole
                    // remaining rugpull blocker; the refreshed screen is judged on the
                    // real quote, and every other missing-evidence entry still forces
                    // WATCH. A failed fetch keeps the stored-quote screen, fail-closed.
                    let rugpull_could_unblock =
                        pumppilot_engine::rugpull::fresh_sell_quote_could_unblock(
                            &build.input.rugpull);
                    if !rugpull_could_unblock && build.missing_evidence.iter().any(
                        |entry| *entry
                            == "complete_token_control_ownership_and_exit_risk") {
                        eprintln!("{}", rugpull_blocker_log(
                            mint, &build.input.rugpull));
                    }
                    let coverage_fields_missing =
                        quote_preparation_coverage_fields_missing(
                            Some(&build.input.behaviour),
                            Some(&build.input.rugpull));
                    let ok_substitution =
                        decision_quote_poller_substitution_eligible(
                            &build.missing_evidence, rugpull_could_unblock,
                            candidate_is_hot, decision_quote_spender,
                            build.input.behaviour.organic_buyers_30s,
                            build.input.behaviour.unique_buyers_5m,
                            build.input.rugpull.market.sell_quote_age_ms,
                            coverage_fields_missing);
                    let ok_worth_spending = decision_quote_spender
                        && !decision_quote_already_spent
                        && (decision_quote_worth_spending(
                            &build.missing_evidence, rugpull_could_unblock,
                            candidate_is_hot,
                            decision_quote_demand_confirmed(
                                build.input.behaviour.organic_buyers_30s,
                                build.input.behaviour.unique_buyers_5m))
                            || ok_substitution);
                    if adapt_retry_fresh_quote.is_none()
                        && !ok_worth_spending
                    {
                        if let Some(reason) =
                            decision_quote_no_spend_reason(
                                decision_quote_spender, candidate_is_hot,
                                rugpull_could_unblock,
                                build.input.behaviour.organic_buyers_30s,
                                build.input.behaviour.unique_buyers_5m,
                                &build.missing_evidence,
                                coverage_fields_missing)
                        {
                            decision_funnel.record_blocker(reason);
                        }
                    }
                    if adapt_retry_fresh_quote.is_some()
                        || ok_worth_spending
                    {
                        // Venue semantics: Jupiter cannot route a
                        // pre-graduation bonding-curve mint
                        // (jupiter_no_route_or_quote_error), so a failed
                        // Jupiter decision quote falls back to the
                        // dual-RPC curve producer for the same <=3 s
                        // freshness refresh. Either venue's quote is
                        // judged by the same gates; both failing keeps
                        // the stored-quote screen, fail-closed.
                        // Venue-aware: a candidate already carrying a
                        // dual-RPC curve/PumpSwap quote cannot be routed
                        // by Jupiter (boost pool / pre-graduation);
                        // asking Jupiter first burns gateway turns and
                        // the 1.5 s freshness budget.
                        let venue_quote_first = pumpfun_pumpswap_quote != "null"
                            || pumpfun_curve_quote != "null";
                        decision_funnel.record_quote_attempt();
                        let quote_fetch_started = Instant::now();
                        let fresh_quote = match adapt_retry_fresh_quote.take() {
                            Some(carried) => Some(carried),
                            None => fetch_fresh_decision_quote(
                                client, mint, quote_size_lamports,
                                venue_quote_first,
                                ok_substitution
                                    && !decision_quote_demand_confirmed(
                                        build.input.behaviour
                                            .organic_buyers_30s,
                                        build.input.behaviour
                                            .unique_buyers_5m),
                                decision_quote_demand_confirmed(
                                    build.input.behaviour
                                        .organic_buyers_30s,
                                    build.input.behaviour
                                        .unique_buyers_5m)),
                        };
                        let elapsed_us = quote_fetch_started.elapsed().as_micros()
                            .min(u64::MAX as u128) as u64;
                        decision_quote_fetch_us = Some(
                            decision_quote_fetch_us.unwrap_or(0).saturating_add(elapsed_us));
                        match fresh_quote {
                            Some(fresh) => {
                                let sell_output_lamports = fresh.sell_output_lamports;
                                let sell_price_impact_pct = fresh.sell_price_impact_pct;
                                decision_funnel.record_quote_age_ms(fresh.age_ms);
                                let received_at = Instant::now();
                                let age_ms = quote_age_with_elapsed_ms(fresh.age_ms, received_at);
                                let fresh = FreshDecisionQuote { age_ms, ..fresh };
                                decision_quote_usable = fresh.usable();
                                decision_quote_tuple_validates = fresh.tuple_validates();
                                if !decision_quote_usable {
                                    decision_funnel.record_quote_unusable();
                                } else if !decision_quote_tuple_validates {
                                    decision_funnel.record_quote_tuple_invalid();
                                }
                                build.refresh_rugpull_sell_quote_tuple(
                                    sell_output_lamports,
                                    age_ms,
                                    sell_price_impact_pct,
                                    fresh.sell_depth_to_position_ratio,
                                );
                                // Complete tuple refresh: depth/cost/
                                // impacts from the same reserves, not
                                // only the age (2026-12-19).
                                build.refresh_execution_fresh_quote(
                                    age_ms,
                                    fresh.sell_depth_to_position_ratio,
                                    fresh.round_trip_cost_fraction,
                                    fresh.buy_price_impact_pct,
                                    Some(sell_price_impact_pct),
                                );
                                // Persist the decision-boundary fresh quote
                                // in the envelope copy that backs the
                                // intent, so localnet import can replay
                                // the exact refresh instead of judging the
                                // stored poller quote age (2026-12-17
                                // audit: import was unreachable).
                                if source_envelope.ends_with('}') {
                                    source_envelope.pop();
                                    // Batch 23: attest the complete tuple.
                                    // Depth/cost/buy-impact used to be
                                    // refreshed only in memory, so import
                                    // replay saw missing evidence and
                                    // discarded the executed roundtrip.
                                    let opt_f64 = |v: Option<f64>| v
                                        .filter(|x| x.is_finite())
                                        .map(|x| x.to_string())
                                        .unwrap_or_else(|| "null".to_string());
                                    source_envelope.push_str(&format!(
                                        ",\"fresh_quote_attestation\":{{\"sell_output_lamports\":{},\"age_ms\":{},\"sell_price_impact_pct\":{},\"sell_depth_to_position_ratio\":{},\"round_trip_cost_fraction\":{},\"buy_price_impact_pct\":{}}}}}", 
                                        sell_output_lamports, age_ms, sell_price_impact_pct,
                                        opt_f64(fresh.sell_depth_to_position_ratio),
                                        opt_f64(fresh.round_trip_cost_fraction),
                                        opt_f64(fresh.buy_price_impact_pct)));
                                }
                            }
                            None => {
                                decision_funnel.record_quote_unavailable();
                                eprintln!("paper_runtime_preselection_rugpull_quote_unavailable mint={}",
                                    &mint[..mint.len().min(10)]);
                            }
                        }
                    }
                    // Brain tanda 2, piece 1 — learner edge producer:
                    // same fill as the persisted entry boundary, for the
                    // same setup key the runtime evaluation below uses,
                    // before the calibration-mode exemption and before
                    // build.evaluate(), so a validated bucket can clear
                    // the exit-quote/cost entry via net_edge_clears.
                    // Without a validated cohort the edge stays None.
                    build.apply_learner_edge(runtime.learner_edge_for(SetupKey { regime, setup }));
                    // PAPER calibration mode (D1): apply the mode to the
                    // assembled build before evaluation, so the stage-5
                    // exemption can clear the exit-quote/cost entry when
                    // the edge is uncalibrated and the cost is measured
                    // and admissible. The learner-readiness gate is
                    // untouched: this only excuses the missing edge.
                    build.apply_calibration_mode(calibration_mode_allowed);
                    // The builder's missing-evidence gate is authoritative. Never bypass it
                    // by invoking the learner directly on a partially populated StrategyInput.
                    let decision_started = Instant::now();
                    let base_decision = build.evaluate();
                    // Learner diagnostics are derived from the exact restored learner
                    // state and candle features used by runtime.evaluate_entry. If an
                    // upstream StrategyInput gate blocks, downstream learner gates are
                    // explicitly NOT_EVALUATED rather than being counted as UNKNOWN.
                    let runtime_gate_diagnostics = if matches!(
                        base_decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) {
                        Some(runtime.diagnose_runtime_entry_gates(
                            &build.input, SetupKey { regime, setup },
                        ))
                    } else {
                        None
                    };
                    let decision_eval_us = decision_started.elapsed().as_micros()
                        .min(u64::MAX as u128) as u64;
                    rust_decision_eval_us = Some(decision_eval_us);
                    decision_funnel.record_decision_ms(decision_eval_us / 1000);
                    decision_funnel.record_stage(FunnelStage::StrategyEvaluated);
                    let decision = if matches!(
                        base_decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) {
                        // Candidate decisions must consume the same fresh, dual-provider
                        // on-chain flow gate used by the persisted PAPER entry boundary.
                        // A failed context fetch becomes an unhealthy snapshot and therefore WATCH.
                        let context_started = Instant::now();
                        let context = client.market_context(mint).unwrap_or_else(|_| unhealthy_context());
                        rust_market_context_us = Some(context_started.elapsed().as_micros()
                            .min(u64::MAX as u128) as u64);
                        let flow = OnchainFlowEvidence {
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
                        let flow_diagnostic = diagnose_onchain_flow_gate(&flow);
                        let flow_state = match flow_diagnostic.state {
                            GateState::Pass => "PASS",
                            GateState::Fail => "FAIL",
                            GateState::Unknown => "UNKNOWN",
                        };
                        let flow_reasons = flow_diagnostic.reasons.iter()
                            .map(|reason| format!("\"{}\"", reason))
                            .collect::<Vec<_>>().join(",");
                        let flow_diagnostics_json = format!(
                            "{{\"state\":\"{}\",\"reasons\":[{}]}}",
                            flow_state, flow_reasons
                        );
                        let gated = runtime.evaluate_entry_with_onchain_flow(
                            &build.input, SetupKey { regime, setup }, &flow,
                        );
                        let flow_json = format!(
                            "{{\"fresh\":{},\"provider_coverage_pct\":{},\"event_count_5m\":{},\"unique_buyers_30s\":{},\"unique_sellers_30s\":{},\"net_flow_ratio_pct\":{},\"top_wallet_share_pct\":{},\"buyer_change_pct\":{},\"creator_sold_60s\":{},\"price_change_pct\":{}}}",
                            context.onchain_evidence_fresh,
                            flow.provider_coverage_pct.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                            flow.event_count_5m, flow.unique_buyers_30s, flow.unique_sellers_30s,
                            flow.net_flow_ratio_pct.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                            flow.top_wallet_share_pct.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                            flow.buyer_change_pct.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                            flow.creator_sold_60s.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                            flow.price_change_pct.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                        );
                        (gated, flow_json, flow_diagnostics_json)
                    } else {
                        (base_decision, "null".to_string(), "{\"state\":\"NOT_EVALUATED\",\"status\":\"not_evaluated_upstream_block\",\"reasons\":[\"strategy_not_entry_candidate\"]}".to_string())
                    };
                    let (mut decision, flow_json, flow_diagnostics_json) = decision;
                    for reason in &decision.reasons { decision_funnel.record_blocker(reason); }
                    if matches!(
                        decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) && decision_quote_tuple_validates {
                        // Batch 25: the local venue tuple already
                        // validated; the Jupiter pair below is
                        // diagnostic only and must not delay
                        // sizing/intent or burn gateway turns that
                        // exit quotes need. Gates unchanged.
                        quote_assessment_json =
                            "{\"status\":\"skipped_local_tuple_validated\",\"quote_model_eligible\":false,\"live_execution_authorized\":false}".into();
                    } else if matches!(
                        decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) {
                        // Only strategy-approved candidates pay for a fresh exact-notional
                        // Jupiter pair. This keeps quote traffic bounded and preserves the
                        // three-second freshness budget for candidates that may enter.
                        let round_trip_quote_started = Instant::now();
                        quote_assessment_json = match client.paper_round_trip_quote(
                            mint, quote_size_lamports, 3,
                        ) {
                            Ok(quote) => {
                                let strict = assess_jupiter_round_trip_quote(&quote).ok();
                                match assess_jupiter_round_trip_quote_model(
                                    &quote,
                                    build.input.execution.expected_gross_edge_fraction,
                                    build.input.execution.minimum_net_edge_fraction,
                                    build.input.calibration_mode_allowed,
                                ) {
                                    Ok(model) => {
                                        let reasons = model.reasons.iter()
                                            .map(|reason| format!("\"{}\"", reason))
                                            .collect::<Vec<_>>().join(",");
                                        let stressed = model.stressed_net_return_pct
                                            .map(|value| value.to_string())
                                            .unwrap_or_else(|| "null".into());
                                        let cost = model.round_trip_cost_fraction
                                            .map(|value| value.to_string())
                                            .unwrap_or_else(|| "null".into());
                                        format!(
                                            "{{\"status\":\"assessed\",\"quote_id\":{},\"age_ms\":{},\"route_return_pct\":{},\"round_trip_cost_fraction\":{},\"model_stressed_net_return_pct\":{},\"strict_transaction_simulation_eligible\":{},\"quote_model_eligible\":{},\"slippage_reserve_bps_per_leg\":{},\"model_only\":true,\"live_execution_authorized\":false,\"reasons\":[{}]}}",
                                            quote.quote_id, quote.age_ms, model.route_return_pct, cost, stressed,
                                            strict.map(|value| value.paper_simulation_eligible).unwrap_or(false),
                                            model.paper_model_eligible, model.slippage_reserve_bps_per_leg, reasons
                                        )
                                    }
                                    Err(_) => "{\"status\":\"invalid_quote_contract\",\"quote_model_eligible\":false,\"live_execution_authorized\":false}".into(),
                                }
                            }
                            Err(_) => "{\"status\":\"quote_unavailable\",\"quote_model_eligible\":false,\"live_execution_authorized\":false}".into(),
                        };
                        rust_round_trip_quote_us = Some(round_trip_quote_started.elapsed()
                            .as_micros().min(u64::MAX as u128) as u64);
                    }
                    // The Jupiter quote above is retained as independent diagnostic
                    // evidence only. A PumpSwap localnet intent must be gated by the
                    // exact PumpSwap route below, never by a different venue's quote.
                    // This path creates no PAPER fill or position.
                    // A localnet intent is eligible only after PumpSwap economics
                    // are assessed on the exact route the runner will use.
                    // quote_validated is venue-aware (2026-12-18): a
                    // PumpSwap/curve entry whose exact venue quote
                    // validates counts even when Jupiter cannot route
                    // the mint; recorded once per candidate below.
                    let mut quote_validated = quote_assessment_json
                        .contains("\"quote_model_eligible\":true")
                        || decision_quote_tuple_validates
                        || (decision_quote_usable && matches!(
                            decision.action,
                            pumppilot_engine::strategy::EntryAction::EnterPaper
                                | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                        ));
                    let mut pumpswap_assessment_json =
                        "{\"status\":\"not_assessed\",\"venue\":\"pumpswap\",\"quote_model_eligible\":false}".to_string();
                    let mut pumpswap_cost_fraction = None;
                    let mut pumpswap_cost_components = None;
                    if matches!(
                        decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) {
                        let (json, cost, components, validated) =
                            assess_pumpswap_intent_quote(
                                pumpfun_pumpswap_quote, quote_size_lamports,
                                decision.estimated_position_sol,
                                build.input.execution.expected_gross_edge_fraction,
                                build.input.execution.minimum_net_edge_fraction,
                                build.input.calibration_mode_allowed);
                        pumpswap_assessment_json = json;
                        pumpswap_cost_fraction = cost;
                        pumpswap_cost_components = components;
                        if validated { quote_validated = true; }
                    }
                    let mut quant_exit_risk_multiplier = 1.0f64;
                    let mut quant_exit_reliability_rows = Vec::new();
                    let mut quant_allocator_cap_sol: Option<f64> = None;
                    let mut quant_allocator_exit_rows = Vec::new();
                    let mut quant_allocation_json = "{\"status\":\"not_evaluated\",\"live_execution_authorized\":false}".to_string();
                    if matches!(
                        decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) {
                        let reliability_rows = {
                            let mut cache = cycle_exit_reliability.borrow_mut();
                            if cache.is_none() {
                                *cache = Some(client.exit_reliability(account_id)
                                    .map_err(|error| error.to_string()));
                            }
                            cache.as_ref().cloned().unwrap_or_else(|| Err("exit_reliability_cache_empty".into()))
                        };
                        match reliability_rows {
                            Ok(snapshot) => {
                                quant_exit_reliability_rows = snapshot.items.clone();
                                if let Some(row) = snapshot.items.iter().find(|row|
                                    row.regime == regime && row.setup == setup
                                ) {
                                    match calibrate_exit_reliability(
                                        row.successful_positions,
                                        row.failed_positions,
                                        row.censored_positions,
                                    ) {
                                        Some(calibration) => {
                                            let cost = match (
                                                build.input.execution.round_trip_cost_fraction,
                                                pumpswap_cost_fraction,
                                            ) {
                                                (Some(jupiter), Some(pumpswap)) =>
                                                    Some(jupiter.max(pumpswap)),
                                                (Some(value), None) | (None, Some(value)) => Some(value),
                                                (None, None) => None,
                                            };
                                            match (
                                                build.input.execution.expected_gross_edge_fraction,
                                                cost,
                                                build.input.execution.minimum_net_edge_fraction,
                                            ) {
                                                (Some(gross), Some(all_in_cost), Some(buffer)) => {
                                                    let expected = expected_net_outcome(ExitOutcomeEstimate {
                                                        successful_exit_probability: calibration.success_probability_lcb95,
                                                        gross_return_if_exited_fraction: gross,
                                                        all_in_cost_fraction: all_in_cost,
                                                        // An unsellable token is conservatively modelled as a total loss.
                                                        failure_net_return_fraction: -1.0 - all_in_cost,
                                                        uncertainty_buffer_fraction: buffer,
                                                    });
                                                    if let Some(outcome) = expected {
                                                        quant_exit_risk_multiplier =
                                                            calibration.success_probability_lcb95;
                                                        quant_pipeline_json = format!(
                                                            "{{\"status\":\"calibrated\",\"model\":\"paper_terminal_exit_intent_wilson_lcb95\",\"successful_positions\":{},\"failed_positions\":{},\"censored_positions\":{},\"success_probability_lcb95\":{},\"risk_multiplier\":{},\"gross_edge_fraction\":{},\"all_in_cost_fraction\":{},\"failure_net_return_fraction\":-1.0,\"failure_cost_fraction\":{},\"modeled_failure_net_return_fraction\":{},\"uncertainty_buffer_fraction\":{},\"expected_net_return_fraction\":{},\"execution_semantics\":\"paper_model_intent_not_onchain_fill_probability\",\"live_execution_authorized\":false}}",
                                                            calibration.successful_positions,
                                                            calibration.failed_positions,
                                                            calibration.censored_positions,
                                                            calibration.success_probability_lcb95,
                                                            quant_exit_risk_multiplier,
                                                            gross, all_in_cost, all_in_cost, -1.0 - all_in_cost, buffer,
                                                            outcome.expected_net_return_fraction,
                                                        );
                                                        if outcome.expected_net_return_fraction <= 0.0 {
                                                            decision.action = pumppilot_engine::strategy::EntryAction::Reject;
                                                            decision.estimated_position_sol = 0.0;
                                                            decision.research_mode = false;
                                                            decision.reasons.push("quant_expected_net_outcome_non_positive");
                                                            decision_funnel.record_blocker("quant_expected_net_outcome_non_positive");
                                                        } else {
                                                            decision.reasons.push("quant_expected_net_outcome_positive_after_exit_risk");
                                                            decision.reasons.push("quant_exit_reliability_size_adjustment_applied");
                                                        }
                                                    } else {
                                                        quant_pipeline_json = "{\"status\":\"invalid_expected_net_inputs\",\"live_execution_authorized\":false}".into();
                                                        quant_exit_risk_multiplier = 1.0;
                                                    }
                                                }
                                                _ => {
                                                    quant_pipeline_json = format!(
                                                        "{{\"status\":\"gross_edge_or_complete_cost_buffer_missing\",\"successful_positions\":{},\"failed_positions\":{},\"censored_positions\":{},\"success_probability_lcb95\":{},\"live_execution_authorized\":false}}",
                                                        calibration.successful_positions,
                                                        calibration.failed_positions,
                                                        calibration.censored_positions,
                                                        calibration.success_probability_lcb95,
                                                    );
                                                }
                                            }
                                        }
                                        None => {
                                            quant_pipeline_json = format!(
                                                "{{\"status\":\"exit_reliability_insufficient_or_censored\",\"successful_positions\":{},\"failed_positions\":{},\"censored_positions\":{},\"minimum_resolved_positions\":50,\"max_censor_rate\":0.20,\"live_execution_authorized\":false}}",
                                                row.successful_positions,
                                                row.failed_positions,
                                                row.censored_positions,
                                            );
                                        }
                                    }
                                } else {
                                    quant_pipeline_json = "{\"status\":\"exit_reliability_bucket_missing\",\"live_execution_authorized\":false}".into();
                                }
                            }
                            Err(_) => {
                                quant_pipeline_json = "{\"status\":\"exit_reliability_api_unavailable\",\"live_execution_authorized\":false}".into();
                            }
                        }
                    }
                    if matches!(
                        decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) {
                        let research = {
                            let mut cache = cycle_quant_research.borrow_mut();
                            if cache.is_none() {
                                *cache = Some(client.quant_research_evidence(account_id)
                                    .map_err(|error| error.to_string()));
                            }
                            cache.as_ref().cloned().unwrap_or_else(|| Err("quant_research_cache_empty".into()))
                        };
                        match research {
                            Ok(evidence) => {
                                let needs_health = evidence.status == "reported"
                                    && evidence.graduation_passed;
                                let mut pre_oos_error: Option<&str> = None;
                                if needs_health {
                                    match evidence.oos_start_at_ms {
                                        Some(cutoff_ms) => {
                                            let snapshot_result = {
                                                let mut cache = cycle_oos_exit_reliability.borrow_mut();
                                                if cache.is_none() {
                                                    *cache = Some(client.exit_reliability_before(account_id, cutoff_ms)
                                                        .map_err(|error| error.to_string()));
                                                }
                                                cache.as_ref().cloned()
                                                    .unwrap_or_else(|| Err("pre_oos_exit_reliability_cache_empty".into()))
                                            };
                                            match snapshot_result {
                                                Ok(snapshot) if snapshot.as_of_before_ms == Some(cutoff_ms) => {
                                                    quant_allocator_exit_rows = snapshot.items;
                                                }
                                                _ => pre_oos_error = Some("pre_oos_exit_reliability_unavailable_or_cutoff_mismatch"),
                                            }
                                        }
                                        None => pre_oos_error = Some("walk_forward_oos_start_timestamp_missing"),
                                    }
                                }
                                let health = if needs_health {
                                    let mut cache = cycle_strategy_health.borrow_mut();
                                    if cache.is_none() {
                                        *cache = Some(client.strategy_health_status(account_id)
                                            .map_err(|error| error.to_string()));
                                    }
                                    cache.as_ref().and_then(|value| value.as_ref().ok())
                                        .cloned().unwrap_or_else(|| "unavailable".into())
                                } else {
                                    "insufficient_data".to_string()
                                };
                                let allocator_regime = match indicators.as_ref().map(|value| value.regime) {
                                    Some(pumppilot_engine::indicator_intelligence::IndicatorRegime::Expansion) => MarketRegime::Expansion,
                                    Some(pumppilot_engine::indicator_intelligence::IndicatorRegime::Range) => MarketRegime::Range,
                                    Some(pumppilot_engine::indicator_intelligence::IndicatorRegime::Distribution) => MarketRegime::Distribution,
                                    Some(pumppilot_engine::indicator_intelligence::IndicatorRegime::HighVolatility) => MarketRegime::HighVolatility,
                                    None => MarketRegime::Unknown,
                                };
                                let (allocation_json, allocation_cap, allocator_blocked) =
                                    if let Some(error) = pre_oos_error {
                                        (
                                            format!(
                                                "{{\"status\":\"{}\",\"oos_start_at_ms\":{},\"live_execution_authorized\":false}}",
                                                error,
                                                evidence.oos_start_at_ms.map(|value| value.to_string())
                                                    .unwrap_or_else(|| "null".into()),
                                            ),
                                            None,
                                            true,
                                        )
                                    } else {
                                        evaluate_quant_oos_allocator(
                                            &evidence,
                                            &quant_allocator_exit_rows,
                                            &health,
                                            allocator_regime,
                                            &build.input.account,
                                            build.input.execution.provider_agreement_coverage_pct,
                                            Some(build.input.snapshot.source_lag_ms),
                                            indicators.as_ref().map(|value| value.volatility_ratio),
                                            indicators.as_ref().map(|value| value.conflict_ratio),
                                        )
                                    };
                                quant_allocation_json = allocation_json;
                                quant_allocator_cap_sol = allocation_cap;
                                if allocator_blocked {
                                    decision.action = pumppilot_engine::strategy::EntryAction::Reject;
                                    decision.estimated_position_sol = 0.0;
                                    decision.research_mode = false;
                                    decision.reasons.push("paper_oos_allocator_blocked");
                                    decision_funnel.record_blocker("paper_oos_allocator_blocked");
                                } else if quant_allocator_cap_sol.is_some() {
                                    decision.reasons.push("paper_oos_allocator_cap_applied");
                                }
                            }
                            Err(_) => {
                                quant_allocation_json = "{\"status\":\"quant_research_api_unavailable\",\"live_execution_authorized\":false}".into();
                            }
                        }
                    }
                    quant_pipeline_json = format!(
                        "{{\"exit_reliability\":{},\"capital_allocation\":{}}}",
                        quant_pipeline_json, quant_allocation_json,
                    );
                    if quote_validated {
                        decision_funnel.record_stage(FunnelStage::QuoteValidated);
                    }
                    if matches!(
                        decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) {
                        let quote_capacity_sol = quote_size_lamports as f64 / 1_000_000_000.0;
                        let available_exposure_sol = (
                            build.input.account.max_exposure_sol
                                - build.input.account.current_exposure_sol
                        ).max(0.0);
                        // Research sizing must not cap by estimated_position_sol:
                        // without a cohort the edge gate already shrank it
                        // ~10x, so the cap made the fixed quote minimum
                        // unreachable. The research risk cap below is the
                        // binding constraint, as designed.
                        let max_position_sol = if decision.action == pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                            || decision.research_mode
                        {
                            build.input.account.max_position_sol
                                .min(available_exposure_sol)
                                .min(quote_capacity_sol)
                        } else {
                            decision.estimated_position_sol
                                .min(build.input.account.max_position_sol)
                                .min(available_exposure_sol)
                                .min(quote_capacity_sol)
                        };
                        // Apply the conservative empirical exit-reliability
                        // multiplier to both validated and research sizing.
                        // Batch 50: the research branch re-derives its max
                        // with research_max_position_sol (multiplier floored
                        // at the exact quote lot; allocator cap still hard).
                        let pre_multiplier_max_position_sol = max_position_sol;
                        let max_position_sol = max_position_sol * quant_exit_risk_multiplier;
                        let max_position_sol = max_position_sol.min(
                            quant_allocator_cap_sol.unwrap_or(f64::INFINITY)
                        );
                        if decision.action == pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                            || decision.research_mode
                        {
                            // Batch 50: re-derive the research max with the
                            // multiplier floored at the exact quote lot (see
                            // research_max_position_sol); the shared max
                            // above keeps the unfloored scaling for the
                            // validated branch, whose sizes are not pinned.
                            let research_max_position_sol = research_max_position_sol(
                                pre_multiplier_max_position_sol,
                                quant_exit_risk_multiplier,
                                quant_allocator_cap_sol, quote_capacity_sol);
                            if research_max_position_sol > max_position_sol {
                                decision.reasons.push(
                                    "quant_exit_reliability_multiplier_floored_at_quote_lot");
                            }
                            let max_position_sol = research_max_position_sol;
                            // Research entries are explicit exploration, not validated
                            // edge. They still require a measured admissible quote and
                            // are capped by the same account risk budget and exact quote size.
                            // Sizing needs a measured cost, not specifically
                            // PumpSwap's: requiring it converted the decision
                            // to Reject whenever PumpSwap was ineligible and
                            // made the Pump curve fallback unreachable. The
                            // evidence execution cost is the same measured
                            // round-trip the strategy gate already validated.
                            match pumpswap_cost_fraction
                                .or(build.input.execution.round_trip_cost_fraction) {
                                Some(all_in_cost) if all_in_cost.is_finite() && all_in_cost >= 0.0 => {
                                    // Split exact PumpSwap fixed fees from variable route/venue
                                    // costs. For Jupiter fallback, retain the all-in fraction.
                                    let (variable_cost, fixed_cost_sol) = pumpswap_cost_components
                                        .map(|parts| (parts.variable_cost_fraction, parts.fixed_cost_sol))
                                        .unwrap_or((all_in_cost, 0.0));
                                    // Batch 31 confidence sizing: measured
                                    // evidence quality scales capital inside
                                    // the existing caps (never above, never
                                    // an edge claim); the floor keeps the
                                    // exact quote minimum fundable.
                                    let confidence = pumppilot_engine::sizing_policy::confidence_sizing(
                                        pumppilot_engine::sizing_policy::ConfidenceInputs {
                                            organic_buyers_30s: build.input.behaviour.organic_buyers_30s,
                                            unique_buyers_5m: build.input.behaviour.unique_buyers_5m,
                                            sell_depth_to_position_ratio: build.input.execution.sell_depth_to_position_ratio,
                                            sell_quote_age_ms: build.input.execution.sell_quote_age_ms,
                                            round_trip_cost_fraction: Some(all_in_cost),
                                        });
                                    let base_risk_fraction = build.input.account.risk_fraction.min(0.001);
                                    let result = pumppilot_engine::sizing_policy::size_research_only(
                                        pumppilot_engine::sizing_policy::ResearchSizingInput {
                                            equity_sol: build.input.account.equity_sol,
                                            // Same cap the strategy applies; the account
                                            // default (0.005) otherwise fails
                                            // size_research_only input validation.
                                            risk_fraction: pumppilot_engine::sizing_policy::confidence_scaled_risk_fraction(
                                                base_risk_fraction,
                                                confidence.capital_multiplier,
                                                build.input.account.equity_sol,
                                                build.input.account.stop_distance_fraction,
                                                variable_cost, fixed_cost_sol,
                                                quote_capacity_sol),
                                            stop_loss_fraction: build.input.account.stop_distance_fraction,
                                            variable_round_trip_cost_fraction: variable_cost,
                                            fixed_round_trip_cost_sol: fixed_cost_sol,
                                            max_position_sol,
                                            minimum_notional_sol: quote_capacity_sol,
                                        }
                                    );
                                    if result.allowed {
                                        sizing_policy_allowed = true;
                                        decision.estimated_position_sol = result.notional_sol;
                                        decision.reasons.push("paper_research_risk_sized");
                                        sizing_policy_json = format!(
                                            "{{\"status\":\"research_only\",\"allowed\":true,\"notional_sol\":{},\"risk_cap_sol\":{},\"estimated_stop_loss_sol\":{},\"estimated_round_trip_cost_sol\":{},\"variable_round_trip_cost_fraction\":{},\"fixed_round_trip_cost_sol\":{},\"all_in_round_trip_cost_fraction_at_reference_size\":{},\"validated_edge_claimed\":false}}",
                                            result.notional_sol, result.risk_cap_sol,
                                            result.estimated_stop_loss_sol, result.estimated_round_trip_cost_sol,
                                            variable_cost, fixed_cost_sol, all_in_cost
                                        );
                                        sizing_policy_json = format!(
                                            "{{\"confidence_score\":{},\"capital_multiplier\":{},\"break_even_gross_move_fraction\":{},\"sizing\":{}}}",
                                            confidence.score, confidence.capital_multiplier,
                                            confidence.break_even_gross_move_fraction
                                                .map(|v| v.to_string())
                                                .unwrap_or_else(|| "null".into()),
                                            sizing_policy_json);
                                        decision_funnel.record_stage(FunnelStage::SizingAccepted);
                                    } else {
                                        decision.action = pumppilot_engine::strategy::EntryAction::Reject;
                                        decision.estimated_position_sol = 0.0;
                                        decision.research_mode = false;
                                        decision.reasons.push("paper_research_minimum_notional_or_risk_cap_failed");
                                        sizing_policy_json = format!(
                                            "{{\"status\":\"blocked\",\"allowed\":false,\"mode\":\"research_only\",\"reason\":\"{:?}\",\"risk_cap_sol\":{},\"minimum_notional_sol\":{}}}",
                                            result.reject, result.risk_cap_sol, quote_capacity_sol
                                        );
                                        decision_funnel.record_blocker("paper_research_minimum_notional_or_risk_cap_failed");
                                    }
                                }
                                _ => {
                                    decision.action = pumppilot_engine::strategy::EntryAction::Reject;
                                    decision.estimated_position_sol = 0.0;
                                    decision.research_mode = false;
                                    decision.reasons.push("paper_research_quote_cost_incomplete");
                                    sizing_policy_json = "{\"status\":\"blocked\",\"allowed\":false,\"mode\":\"research_only\",\"reason\":\"exact_pumpswap_cost_missing\"}".into();
                                    decision_funnel.record_blocker("paper_research_quote_cost_incomplete");
                                }
                            }
                        } else {
                            let sizing_cost_components = match (
                                pumpswap_cost_fraction,
                                pumpswap_cost_components,
                            ) {
                                (Some(_), Some(parts)) => Some((
                                    parts.variable_cost_fraction, parts.fixed_cost_sol,
                                )),
                                (Some(_), None) => None,
                                (None, _) => build.input.execution.round_trip_cost_fraction
                                    .map(|all_in_cost| (all_in_cost, 0.0)),
                            };
                            let sizing = match (
                                sizing_cost_components,
                                build.input.execution.expected_gross_edge_fraction,
                                build.input.execution.minimum_net_edge_fraction,
                            ) {
                                (Some((variable_cost, fixed_cost_sol)), Some(gross_edge), Some(buffer)) => {
                                    Some(pumppilot_engine::sizing_policy::size(
                                        pumppilot_engine::sizing_policy::SizingInput {
                                            equity_sol: build.input.account.equity_sol,
                                            risk_fraction: build.input.account.risk_fraction,
                                            stop_loss_fraction: build.input.account.stop_distance_fraction,
                                            gross_edge_fraction: gross_edge,
                                            // Route/venue/transfer loss and slippage remain
                                            // variable; network/priority/Jito fees are fixed.
                                            variable_round_trip_cost_fraction: variable_cost,
                                            fixed_round_trip_cost_sol: fixed_cost_sol,
                                            uncertainty_buffer_fraction: buffer,
                                            max_position_sol,
                                            minimum_notional_sol: quote_capacity_sol,
                                        }
                                    ))
                                }
                                _ => None,
                            };
                            let (variable_cost, fixed_cost_sol) =
                                sizing_cost_components.unwrap_or((0.0, 0.0));
                            match sizing {
                                Some(result) if result.allowed => {
                                    sizing_policy_allowed = true;
                                    decision.estimated_position_sol = result.notional_sol;
                                    decision.reasons.push("paper_cost_aware_sizing_applied");
                                    sizing_policy_json = format!(
                                        "{{\"status\":\"allowed\",\"allowed\":true,\"notional_sol\":{},\"risk_cap_sol\":{},\"minimum_viable_notional_sol\":{},\"break_even_gross_edge_fraction\":{},\"expected_net_edge_fraction\":{},\"estimated_net_edge_sol\":{},\"variable_round_trip_cost_fraction\":{},\"fixed_round_trip_cost_sol\":{},\"minimum_quote_notional_sol\":{}}}",
                                        result.notional_sol, result.risk_cap_sol,
                                        result.minimum_viable_notional_sol,
                                        result.break_even_gross_edge_fraction,
                                        result.expected_net_edge_fraction, result.estimated_net_edge_sol,
                                        variable_cost, fixed_cost_sol, quote_capacity_sol
                                    );
                                    decision_funnel.record_stage(FunnelStage::SizingAccepted);
                                }
                                Some(result) => {
                                    decision.action = pumppilot_engine::strategy::EntryAction::Reject;
                                    decision.estimated_position_sol = 0.0;
                                    decision.research_mode = false;
                                    decision.reasons.push("paper_cost_aware_sizing_rejected");
                                    sizing_policy_json = format!(
                                        "{{\"status\":\"blocked\",\"allowed\":false,\"reason\":\"{:?}\",\"break_even_gross_edge_fraction\":{},\"expected_net_edge_fraction\":{},\"minimum_notional_sol\":{}}}",
                                        result.reject, result.break_even_gross_edge_fraction,
                                        result.expected_net_edge_fraction, quote_capacity_sol
                                    );
                                    decision_funnel.record_blocker("paper_cost_aware_sizing_rejected");
                                }
                                None => {
                                    decision.action = pumppilot_engine::strategy::EntryAction::Reject;
                                    decision.estimated_position_sol = 0.0;
                                    decision.research_mode = false;
                                    decision.reasons.push("paper_cost_aware_sizing_evidence_incomplete");
                                    sizing_policy_json = "{\"status\":\"blocked\",\"allowed\":false,\"reason\":\"exact_pumpswap_cost_or_strategy_edge_missing\"}".into();
                                    decision_funnel.record_blocker("paper_cost_aware_sizing_evidence_incomplete");
                                }
                            }
                        }
                    }
                    // Batch 27 intent fresh-quote re-fetch: strategy
                    // and sizing judged the decision-boundary tuple,
                    // but intent eligibility above judged the quote
                    // captured when the cycle fetched the queue. If
                    // reserves moved, an Enter with sizing allowed
                    // lost its intent to a stale queue quote no
                    // safety gate requires losing. Re-read the
                    // persisted queue row once (collector DB only,
                    // no RPC) and re-judge with the identical
                    // assessment; only an eligible fresh quote
                    // replaces the queue-captured one for the job.
                    if matches!(
                        decision.action,
                        pumppilot_engine::strategy::EntryAction::EnterPaper
                            | pumppilot_engine::strategy::EntryAction::EnterPaperResearch
                    ) && sizing_policy_allowed
                        && !pumpswap_assessment_json
                            .contains("\"quote_model_eligible\":true")
                    {
                        if let Some((fresh_curve, fresh_pumpswap)) =
                            refetch_candidate_venue_quotes(client, mint)
                        {
                            if fresh_pumpswap != pumpfun_pumpswap_quote
                                && fresh_pumpswap != "null"
                            {
                                let (json, cost, components, validated) =
                                    assess_pumpswap_intent_quote(
                                        &fresh_pumpswap, quote_size_lamports,
                                        decision.estimated_position_sol,
                                        build.input.execution
                                            .expected_gross_edge_fraction,
                                        build.input.execution
                                            .minimum_net_edge_fraction,
                                        build.input.calibration_mode_allowed);
                                if validated {
                                    pumpswap_assessment_json = json;
                                    pumpswap_cost_fraction = cost;
                                    pumpswap_cost_components = components;
                                    if !quote_validated {
                                        quote_validated = true;
                                        decision_funnel.record_stage(
                                            FunnelStage::QuoteValidated);
                                    }
                                    fresh_venue_quotes =
                                        Some((fresh_curve, fresh_pumpswap));
                                    eprintln!(
                                        "paper_runtime_intent_fresh_quote_refetch mint={} venue=pumpswap eligible=true",
                                        &mint[..mint.len().min(10)]);
                                }
                            } else if fresh_curve != pumpfun_curve_quote
                                && fresh_curve != "null"
                            {
                                // Curve fallback judges its quote in
                                // the persist job; hand it the
                                // fresher persisted row too.
                                fresh_venue_quotes =
                                    Some((fresh_curve, fresh_pumpswap));
                            }
                        }
                    }
                    // A fresh quote-only route may pass the separate conservative PAPER
                    // model when its measured round-trip cost, plus the minimum net-edge
                    // buffer, is strictly below the strategy's expected gross edge.
                    // A negative instant round trip is a cost, not a reason to reject by itself.
                    // This is a modelled paper fill, never an RPC simulation,
                    // transaction build, LIVE authorization, or evidence of an actual fill.
                    let reasons = decision.reasons.iter().map(|reason| format!("\"{}\"", reason))
                        .collect::<Vec<_>>().join(",");
                    // Bootstrap shadow (P2) and lane labels (P1/P3),
                    // assessed on the final decision: the shadow
                    // measurement is recorded by the persist job either
                    // way; the labels ride inside the persisted
                    // decision document only when the lane is open for
                    // this candidate.
                    let bootstrap_shadow_assessment =
                        pumppilot_engine::bootstrap::assess_bootstrap_shadow(&decision);
                    let bootstrap_lane_applies = bootstrap_lane_open
                        && bootstrap_shadow_assessment.is_some();
                    let decision_labels_fragment = if bootstrap_lane_applies {
                        ",\"cohort_source\":\"bootstrap\",\"edge_exception\":\"bootstrap_no_cohort\""
                    } else {
                        ""
                    };
                    let decision_json = format!(
                        "{{\"action\":\"{:?}\",\"score\":{},\"research_mode\":{},\"calibration_mode\":{},\"stages_passed\":{},\"stages_total\":{},\"reasons\":[{}]{}}}",
                        decision.action, decision.score, decision.research_mode,
                        decision.calibration_mode,
                        decision.stages_passed, decision.stages_total, reasons,
                        decision_labels_fragment
                    );
                    let gate_diagnostics = diagnose_entry_gates(&build.input);
                    let gate_pass_count = gate_diagnostics.iter().filter(|gate| gate.state == GateState::Pass).count();
                    let gate_fail_count = gate_diagnostics.iter().filter(|gate| gate.state == GateState::Fail).count();
                    let gate_unknown_count = gate_diagnostics.iter().filter(|gate| gate.state == GateState::Unknown).count();
                    let gate_diagnostics_json = gate_diagnostics.iter()
                        .map(|gate| {
                            let state = match gate.state {
                                GateState::Pass => "PASS",
                                GateState::Fail => "FAIL",
                                GateState::Unknown => "UNKNOWN",
                            };
                            let evidence = build.gate_provenance(gate.gate, now_ms()).iter()
                                .map(|item| format!(
                                    "{{\"component\":\"{}\",\"status\":\"{}\",\"source\":{},\"observed_at_ms\":{},\"age_ms\":{},\"field_path\":{},\"slot\":{}}}",
                                    item.component, item.status,
                                    item.source.as_deref().map(json_string_literal).unwrap_or_else(|| "null".into()),
                                    item.observed_at_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                                    item.age_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                                    item.field_path.as_deref().map(json_string_literal).unwrap_or_else(|| "null".into()),
                                    item.slot.map(|v| v.to_string()).unwrap_or_else(|| "null".into())
                                ))
                                .collect::<Vec<_>>().join(",");
                            format!(
                                "{{\"gate\":\"{}\",\"state\":\"{}\",\"reason\":\"{}\",\"evidence\":[{}]}}",
                                gate.gate, state, gate.reason, evidence
                            )
                        })
                        .collect::<Vec<_>>().join(",");
                    let gate_diagnostics_json = format!("[{}]", gate_diagnostics_json);
                    // Shadow payload for the persist job: the decision
                    // plus its gate diagnostics is the complete
                    // eligibility evidence, bounded well under the
                    // endpoint's evidence cap.
                    let bootstrap_shadow_job = bootstrap_shadow_assessment.map(|shadow| {
                        let evidence = format!(
                            "{{\"decision\":{},\"gate_diagnostics\":{},\"lane_open\":{}}}",
                            decision_json, gate_diagnostics_json, bootstrap_lane_open);
                        BootstrapShadowJob {
                            veto_codes: shadow.veto_codes,
                            evidence_json: evidence,
                            action: format!("{:?}", decision.action),
                            score: decision.score,
                            stages_passed: decision.stages_passed as u32,
                            stages_total: decision.stages_total as u32,
                        }
                    });
                    let bootstrap_cohort = if bootstrap_lane_applies {
                        pumppilot_engine::bootstrap::CohortSource::Bootstrap
                    } else {
                        pumppilot_engine::bootstrap::CohortSource::Normal
                    };
                    let gate_diagnostics_counts_json = format!(
                        "{{\"pass\":{},\"fail\":{},\"unknown\":{},\"total\":{}}}",
                        gate_pass_count, gate_fail_count, gate_unknown_count, gate_diagnostics.len()
                    );
                    let learner_training_clock_json = runtime.learner_training_clock_diagnostics(now_ms()).iter()
                        .map(|clock| format!(
                            "{{\"learner\":\"{}\",\"status\":\"{}\",\"sample_count\":{},\"last_closed_at_ms\":{},\"age_ms\":{}}}",
                            clock.learner, clock.status, clock.sample_count,
                            clock.last_closed_at_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
                            clock.age_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into())
                        ))
                        .collect::<Vec<_>>().join(",");
                    let runtime_gate_diagnostics_json = match runtime_gate_diagnostics.as_ref() {
                        Some(gates) => {
                            let pass = gates.iter().filter(|gate| gate.state == GateState::Pass).count();
                            let fail = gates.iter().filter(|gate| gate.state == GateState::Fail).count();
                            let unknown = gates.iter().filter(|gate| gate.state == GateState::Unknown).count();
                            let entries = gates.iter().map(|gate| {
                                let state = match gate.state {
                                    GateState::Pass => "PASS",
                                    GateState::Fail => "FAIL",
                                    GateState::Unknown => "UNKNOWN",
                                };
                                format!(
                                    "{{\"gate\":\"{}\",\"state\":\"{}\",\"reason\":\"{}\"}}",
                                    gate.gate, state, gate.reason
                                )
                            }).collect::<Vec<_>>().join(",");
                            format!(
                                "{{\"status\":\"evaluated\",\"counts\":{{\"pass\":{},\"fail\":{},\"unknown\":{},\"not_evaluated\":0,\"total\":{}}},\"gates\":[{}],\"training_data\":[{}]}}",
                                pass, fail, unknown, gates.len(), entries, learner_training_clock_json
                            )
                        }
                        None => format!(
                            "{{\"status\":\"not_evaluated_upstream_block\",\"counts\":{{\"pass\":0,\"fail\":0,\"unknown\":0,\"not_evaluated\":2,\"total\":2}},\"gates\":[{{\"gate\":\"net_edge_learner\",\"state\":\"NOT_EVALUATED\"}},{{\"gate\":\"adaptive_indicator_learner\",\"state\":\"NOT_EVALUATED\"}}],\"training_data\":[{}]}}",
                            learner_training_clock_json
                        ),
                    };
                    (
                        format!("{{\"status\":\"evaluated\",\"action\":\"{:?}\",\"setup\":{},\"regime\":{},\"evidence_generated_at_ms\":{},\"onchain_flow\":{},\"onchain_flow_gate_diagnostics\":{},\"strategy_input_gate_diagnostics\":{},\"strategy_input_gate_counts\":{},\"runtime_learner_gate_diagnostics\":{}}}", decision.action, setup, regime, build.evidence_generated_at_ms, flow_json, flow_diagnostics_json, gate_diagnostics_json, gate_diagnostics_counts_json, runtime_gate_diagnostics_json),
                        decision_json,
                        pumpswap_assessment_json,
                        bootstrap_shadow_job,
                        bootstrap_cohort,
                    )
                }
                Err(error) => {
                    // Name the exact gate in the cycle funnel: a Watch with
                    // empty blockers hid why evidence never validated.
                    match &error {
                        CollectorAdapterError::MissingComponents(missing) => {
                            for name in missing {
                                decision_funnel.record_blocker(&format!("missing_component-{name}"));
                            }
                        }
                        CollectorAdapterError::StaleComponent(component) => {
                            decision_funnel.record_blocker(&format!("stale_component-{component}"));
                        }
                        CollectorAdapterError::StaleEnvelope => {
                            decision_funnel.record_blocker("stale_envelope");
                        }
                        other => {
                            decision_funnel.record_blocker(&format!("strategy_input_adapter_rejected-{other:?}"));
                        }
                    }
                    match strategy_input_adapter_observation(&error) {
                    Some((adapter, decision)) => (
                        adapter,
                        decision,
                        "{\"status\":\"not_assessed\",\"venue\":\"pumpswap\",\"quote_model_eligible\":false}".to_string(),
                        None,
                        pumppilot_engine::bootstrap::CohortSource::Normal,
                    ),
                    None => return Err(format!("strategy_input_adapter_rejected:{error:?}")),
                    }
                }
            };
    
            Ok((source_envelope, quote_assessment_json, adapter_status, decision_json, pumpswap_assessment_json, quant_pipeline_json, fresh_venue_quotes, bootstrap_shadow_job, bootstrap_cohort))
        })();
        let (source_envelope, quote_assessment_json, adapter_status, decision_json, pumpswap_assessment_json, quant_pipeline_json, fresh_venue_quotes, bootstrap_shadow_job, bootstrap_cohort) = match evaluation {
            Ok(values) => values,
            Err(error) => {
                decision_funnel.record_blocker(error.split(':').next().unwrap_or("strategy_input_unavailable"));
                eprintln!("paper_runtime_candidate_strategy_input_degraded mint={} error={}", &mint[..mint.len().min(10)], error);
                let missing = ["collector_strategy_input_unavailable"];
                (
                    "null".to_string(),
                    "{\"status\":\"not_assessed\",\"paper_simulation_eligible\":false}".to_string(),
                    "{\"status\":\"unavailable\",\"reason\":\"collector_strategy_input_unavailable\"}".to_string(),
                    incomplete_strategy_decision_json(&missing),
                    "{\"status\":\"not_assessed\",\"venue\":\"pumpswap\",\"quote_model_eligible\":false}".to_string(),
                    "{\"status\":\"not_evaluated\",\"live_execution_authorized\":false}".to_string(),
                    None,
                    None,
                    pumppilot_engine::bootstrap::CohortSource::Normal,
                )
            }
        };
        // Batch 27: intent/evidence carry the fresher persisted
        // venue quotes when the re-fetch replaced the queue quote.
        let (fresh_curve_quote, fresh_pumpswap_quote) =
            match fresh_venue_quotes {
                Some((curve, pumpswap)) => (Some(curve), Some(pumpswap)),
                None => (None, None),
            };
        let pumpfun_curve_quote = fresh_curve_quote
            .as_deref().unwrap_or(pumpfun_curve_quote);
        let pumpfun_pumpswap_quote = fresh_pumpswap_quote
            .as_deref().unwrap_or(pumpfun_pumpswap_quote);
        // Store the source envelope once at the evidence root below. Duplicating it
        // inside readiness_evidence can exceed the 48 KiB API evidence / 64 KiB
        // authenticated request limits for otherwise valid candidate observations.
        // The durable account ledger is read at most once per cycle
        // (CycleAccountSnapshot, lazily by the first entry candidate)
        // and shared by the rest: the fixed-size route quote may only
        // be used when it fits the conservative account risk budget;
        // missing or stale ledger evidence never authorizes an intent.
        let strategy_entry_candidate = matches!(
            json_field(&decision_json, "action"),
            Some("EnterPaper") | Some("EnterPaperResearch")
        );
        // Decision is final here; decision->intent latency (risk
        // budget, evidence build, persist, intent) starts now.
        let decision_ready_at = Instant::now();
        let risk_budget_started = Instant::now();
        let mut account_snapshot_source = "not_applicable";
        let mut account_snapshot_age_us: Option<u64> = None;
        let (paper_risk_budget_allowed, paper_risk_budget_json) = if strategy_entry_candidate {
            let snapshot_result = {
                let mut cycle_snapshot = cycle_account_snapshot.borrow_mut();
                let (result, from_cache, age_us) = cycle_snapshot.get_or_fetch(|| {
                    client.account_snapshot(account_id)
                        .map_err(|error| error.to_string())
                });
                account_snapshot_source = if from_cache {
                    "cycle_cache"
                } else {
                    "cycle_fetch"
                };
                account_snapshot_age_us = Some(age_us);
                result.map(str::to_owned).map_err(str::to_owned)
            };
            match snapshot_result {
                Ok(snapshot) => match assess_paper_risk_budget(&snapshot, quote_size_lamports) {
                    Ok(budget) => (
                        true,
                        format!(
                            "{{\"status\":\"allowed\",\"equity_basis\":\"realized_only_cost_basis_conservative\",\"equity_sol\":{},\"available_capital_sol\":{},\"max_position_sol\":{},\"requested_quote_sol\":{},\"mark_to_market_used\":false}}",
                            budget.equity_sol, budget.available_capital_sol,
                            budget.max_position_sol, budget.requested_quote_sol
                        ),
                    ),
                    Err(reason) => (
                        false,
                        format!("{{\"status\":\"blocked\",\"reason\":\"{}\",\"mark_to_market_used\":false}}", reason),
                    ),
                },
                Err(_) => (
                    false,
                    "{\"status\":\"blocked\",\"reason\":\"paper_account_snapshot_unavailable\",\"mark_to_market_used\":false}".to_string(),
                ),
            }
        } else {
            (false, "{\"status\":\"not_applicable\",\"mark_to_market_used\":false}".to_string())
        };
        rust_risk_budget_us = Some(risk_budget_started.elapsed().as_micros()
            .min(u64::MAX as u128) as u64);
        if paper_risk_budget_allowed { decision_funnel.record_stage(FunnelStage::RiskBudgetPassed); }
        else if strategy_entry_candidate { decision_funnel.record_blocker("paper_account_risk_budget_blocked"); }
        let decision_funnel_json = decision_funnel.snapshot_json();
        // Deduplicated: adapter/quote/funnel/sizing already ride
        // top-level in evidence_json; repeating them here (PumpSwap
        // quote three times total) pushed hot evidence past the
        // API 48 KiB cap and decision persistence failed.
        let rust_decision_monotonic_ns = monotonic_clock_now_ns();
        let rust_boot_id = host_boot_id();
        let rust_time_namespace_id = host_time_namespace_id();
        let monotonic_alignment = monotonic_clock_alignment_status(
            collector_host_boot_id.as_deref(),
            collector_time_namespace_id.as_deref(),
            rust_boot_id.as_deref(),
            rust_time_namespace_id.as_deref(),
        );
        let collector_request_to_decision_us = if monotonic_alignment
            == "same_boot_and_time_namespace" {
            match (collector_request_received_monotonic_ns, rust_decision_monotonic_ns) {
                (Some(received), Some(decision)) if decision >= received =>
                    Some((decision - received) / 1000),
                _ => None,
            }
        } else {
            None
        };
        let event_receive_to_decision_rows_json = build_event_receive_to_decision_json(
            &collector_event_trace_json, rust_boot_id.as_deref(),
            rust_time_namespace_id.as_deref(), rust_decision_monotonic_ns,
        );
        let refresh_event_receive_to_decision_rows_json = build_event_receive_to_decision_json(
            &refresh_event_trace_json, rust_boot_id.as_deref(),
            rust_time_namespace_id.as_deref(), rust_decision_monotonic_ns,
        );
        let readiness_evidence = candidate_readiness_evidence.clone();
        let fingerprint = format!("{}|{}|{}|{}|{}|{}|{}|{:?}|{}|{}|{}|{}|{}|{}|{}", mint, state, score, flow, buyers, sellers, candles, age, last_seen, readiness_evidence, missing_evidence, pumpfun_curve_quote, decision_json, quote_assessment_json, paper_risk_budget_json);
        let observation_id = candidate_observation_id_from_fingerprint(&fingerprint);
        // Candidate observations preserve the learner's actual decision and whether a
        // quote-only simulated entry was durably recorded. No live authorization is emitted.
        let audit_source_envelope = audit_safe_collector_envelope(&source_envelope);
        let candidate_compute_us = candidate_compute_started.elapsed()
            .as_micros().min(u64::MAX as u128) as u64;
        let latency_trace_json = format!(
            "{{\"trace_id\":\"{}\",\"clock_model\":\"process_monotonic_durations_utc_wall_timestamps_verified_shared_clock_only\",\"collector_request_received_at_ms\":{},\"collector_generated_at_ms\":{},\"collector_event_trace_status\":\"{}\",\"collector_event_trace_digest\":\"{}\",\"collector_event_trace\":{},\"launch_slot_coverage\":{},\"collector_server_duration_ms\":{},\"collector_server_timings_ms\":{},\"collector_timestamp_clock_domains\":{},\"collector_host_boot_id\":{},\"collector_time_namespace_id\":{},\"collector_request_received_monotonic_ns\":{},\"rust_host_boot_id\":{},\"rust_time_namespace_id\":{},\"rust_decision_monotonic_ns\":{},\"monotonic_clock_alignment\":\"{}\",\"collector_request_to_decision_us\":{},\"event_receive_to_decision\":{},\"refresh_event_receive_to_decision\":{},\"rust_strategy_input_fetch_us\":{},\"rust_decode_us\":{},\"rust_adapter_initial_us\":{},\"rust_decision_quote_fetch_us\":{},\"rust_decision_eval_us\":{},\"rust_market_context_us\":{},\"rust_round_trip_quote_us\":{},\"rust_risk_budget_us\":{},\"account_snapshot_source\":\"{}\",\"account_snapshot_age_us\":{},\"rust_strategy_input_refresh_us\":{},\"refresh_trace_id\":\"{}\",\"refresh_event_trace_digest\":\"{}\",\"refresh_event_trace\":{},\"refresh_server_duration_ms\":{},\"refresh_server_timings_ms\":{},\"candidate_compute_us\":{}}}",
            trace_id,
            collector_request_received_at_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            collector_generated_at_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            collector_event_trace_status, collector_event_trace_digest,
            collector_event_trace_json,
            collector_launch_slot_coverage_json,
            collector_server_duration_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            collector_server_timings, collector_timestamp_clock_domains_json,
            collector_host_boot_id.as_deref().map(|v| format!("\"{}\"", v)).unwrap_or_else(|| "null".into()),
            collector_time_namespace_id.as_deref().map(|v| format!("\"{}\" ", v).trim().to_string()).unwrap_or_else(|| "null".into()),
            collector_request_received_monotonic_ns.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_boot_id.as_deref().map(|v| format!("\"{}\" ", v).trim().to_string()).unwrap_or_else(|| "null".into()),
            rust_time_namespace_id.as_deref().map(|v| format!("\"{}\" ", v).trim().to_string()).unwrap_or_else(|| "null".into()),
            rust_decision_monotonic_ns.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            monotonic_alignment,
            collector_request_to_decision_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            event_receive_to_decision_rows_json, refresh_event_receive_to_decision_rows_json,
            strategy_input_fetch_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_decode_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_adapter_initial_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            decision_quote_fetch_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_decision_eval_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_market_context_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_round_trip_quote_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_risk_budget_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            account_snapshot_source,
            account_snapshot_age_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            rust_strategy_input_refresh_us.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            refresh_trace_id, refresh_event_trace_digest,
            refresh_event_trace_json,
            refresh_server_duration_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            refresh_server_timings, candidate_compute_us,
        );
        let mut evidence_json = format!(
            "{{\"source\":\"collector_autonomous_candidate_preselection\",\"candidate_state\":\"{}\",\"preselection_score\":{},\"dual_provider_flow_events\":{},\"unique_buyers_5m\":{},\"unique_sellers_5m\":{},\"candles_1m_count\":{},\"market_data_age_ms\":{},\"candidate_readiness\":{},\"strategy_input_adapter\":{},\"collector_envelope\":{},\"latency_trace\":{},\"missing_evidence\":{},\"pumpfun_curve_quote\":{},\"pumpfun_pumpswap_quote\":{},\"jupiter_round_trip_quote_assessment\":{},\"pumpswap_round_trip_quote_assessment\":{},\"quant_pipeline\":{},\"curve_mirror_observation\":{},\"curve_mirror_round_trip\":{},\"decision_funnel\":{},\"sizing_policy\":{},\"entry_gate_supported\":false,\"paper_entry_submitted_by_preselection\":{}}}",
            state, score, flow, buyers, sellers, candles,
            age.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            readiness_evidence, adapter_status, audit_source_envelope, latency_trace_json, missing_evidence, pumpfun_curve_quote,
            pumpfun_pumpswap_quote, quote_assessment_json, pumpswap_assessment_json, quant_pipeline_json,
            curve_mirror_observation_json, curve_mirror_round_trip_json, decision_funnel_json, sizing_policy_json, paper_entry_submitted
        );
        // Evidence cap is 48 KiB at the API; a full collector envelope
        // (census/holders/quotes) can exceed it and decision persistence
        // fails exactly when evidence is richest. Slim to a digest of
        // the envelope instead of losing the observation.
        evidence_json = slim_evidence_json(evidence_json, &[
            &audit_source_envelope,
            &latency_trace_json,
            &readiness_evidence,
            &adapter_status,
            &curve_mirror_observation_json,
            &curve_mirror_round_trip_json,
            &quote_assessment_json,
            &pumpswap_assessment_json,
        ]);
        // The strategy observation is durable before the independent localnet
        // intent is created. Neither row is a fill or a PAPER position.
        let intent_creation_enabled = std::env::var("PAPER_LOCALNET_INTENT_CREATION_ENABLED").map(|v| v=="true"||v=="1").unwrap_or(false);
        let entry_candidate = intent_creation_enabled && paper_risk_budget_allowed && sizing_policy_allowed && pumpswap_localnet_intent_eligible(
            &decision_json, &pumpswap_assessment_json,
        );
        // Strategy observations are not fills. Persist the final decision first,
        // then enqueue a separate localnet intent after exact PumpSwap economics
        // and route identity have passed. No prior paper_decisions row is needed.
        if strategy_entry_candidate && !paper_risk_budget_allowed {
            eprintln!("paper_runtime_localnet_intent_deferred mint={} reason=paper_balance_risk_budget_blocked evidence={}",
                &mint[..mint.len().min(10)], paper_risk_budget_json);
        }
        if !candidate_is_hot && !strategy_entry_candidate {
            // Non-hot decision rows flush in parallel after the loop.
            deferred_decision_persists.borrow_mut().push((
                mint.to_owned(), observation_id.clone(),
                decision_json.clone(), evidence_json.clone(), now_ms(), trace_id.clone()));
        } else {
            let job = HotPersistIntentJob {
                account_id: account_id.to_owned(),
                mint: mint.to_owned(),
                observation_id: observation_id.clone(),
                decision_json: decision_json.clone(),
                evidence_json: evidence_json.clone(),
                source_envelope: source_envelope.clone(),
                pumpswap_assessment_json: pumpswap_assessment_json.clone(),
                pumpfun_pumpswap_quote: pumpfun_pumpswap_quote.to_owned(),
                pumpfun_curve_quote: pumpfun_curve_quote.to_owned(),
                trace_id: trace_id.clone(),
                decision_ready_at,
                entry_candidate,
                pump_fallback_eligible: intent_creation_enabled
                    && paper_risk_budget_allowed && sizing_policy_allowed,
                quote_size_lamports,
                bootstrap_shadow: bootstrap_shadow_job,
                bootstrap_cohort,
            };
            if candidate_is_hot {
                // Off the evaluation path: the next hot mint is
                // evaluated while this persist/intent is in flight.
                // Joined after the loop; outcomes merge into the
                // funnel there (join_hot_persist_intent_jobs).
                let job_client = client.clone();
                hot_persist_intent_jobs.borrow_mut().push(thread::spawn(move || {
                    execute_hot_persist_intent_job(&job_client, job)
                }));
            } else {
                // Non-hot entry candidate: hot set already done, run
                // inline so its intent is queued before cycle end.
                let outcome = execute_hot_persist_intent_job(client, job)?;
                if outcome.intent_queued {
                    decision_funnel.record_stage(FunnelStage::LocalnetIntentQueued);
                }
                if let Some(duration_us) = outcome.decision_to_intent_us {
                    decision_to_intent_samples_us.push(duration_us);
                }
            }
        }
        Ok(decision_funnel)
        })();
        match candidate_result {
            Ok(funnel) => {
                if candidate_is_hot { hot_funnel.merge(&funnel); }
                cycle_funnel.merge(&funnel);
            },
            Err(error) => {
                // A persist failure must not erase the candidate from
                // the funnel: hot_funnel.received=0 hid exactly the
                // hot mints failing decision persistence.
                let mut failed = DecisionFunnel::default();
                failed.record_stage(FunnelStage::Received);
                failed.record_blocker("candidate_persist_failed");
                if candidate_is_hot { hot_funnel.merge(&failed); }
                cycle_funnel.merge(&failed);
                eprintln!(
                    "paper_runtime_candidate_persist_failed mint={} error={}",
                    &mint_hint[..mint_hint.len().min(10)], safe_heartbeat_error(&error),
                );
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    // Join hot persist/intent jobs spawned during evaluation: every
    // hot decision is durable and every queued intent recorded
    // before the cycle reports, exactly as with the inline path.
    let hot_jobs = hot_persist_intent_jobs.into_inner();
    let hot_persist_intent_job_count = hot_jobs.len();
    join_hot_persist_intent_jobs(
        hot_jobs, &mut hot_funnel, &mut cycle_funnel,
        &mut first_error, &mut decision_to_intent_samples_us,
    );
    // Flush deferred non-hot decision persists in parallel;
    // failures surface exactly like inline persist failures.
    let deferred_started = Instant::now();
    let deferred = deferred_decision_persists.into_inner();
    for batch in deferred.chunks(strategy_input_concurrency.clamp(1, 8)) {
        let results = thread::scope(|scope| {
            let handles = batch.iter().map(|job| {
                scope.spawn(move || {
                    let persist_started = Instant::now();
                    let result = client.record_candidate_strategy_decision(
                        account_id, &job.0, &job.1, &job.2, &job.3, job.4)
                        .map_err(|error| format!(
                            "candidate_decision_persist:{error}"));
                    (job.5.clone(), persist_started.elapsed().as_micros(), result)
                })
            }).collect::<Vec<_>>();
            handles.into_iter().map(|h| h.join()).collect::<Vec<_>>()
        });
        for result in results {
            match result {
                Ok((trace_id, duration_us, Ok(()))) => {
                    eprintln!(
                        "paper_runtime_trace_stage trace_id={} stage=observation_persist duration_us={}",
                        trace_id, duration_us);
                }
                Ok((trace_id, duration_us, Err(error))) => {
                    eprintln!(
                        "paper_runtime_trace_stage trace_id={} stage=observation_persist_failed duration_us={}",
                        trace_id, duration_us);
                    eprintln!(
                        "paper_runtime_candidate_persist_failed error={}",
                        safe_heartbeat_error(&error));
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
                Err(_) => {
                    if first_error.is_none() {
                        first_error = Some(
                            "candidate_decision_persist_worker_panicked"
                                .into());
                    }
                }
            }
        }
    }
    let deferred_persist_ms = deferred_started.elapsed().as_millis();
    if hot_processing_ms == 0 {
        hot_processing_ms =
            candidate_processing_started.elapsed().as_millis();
    }
    eprintln!(
        "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"candidate_funnel\",\"funnel\":{},\"hot_funnel\":{}}}",
        cycle_funnel.snapshot_json(), hot_funnel.snapshot_json(),
    );
    eprintln!(
        "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"candidate_intake_timing\",\"candidate_count\":{},\"watch_persisted\":{},\"queue_fetch_ms\":{},\"strategy_input_prefetch_ms\":{},\"hot_prefetch_ms\":{},\"nonhot_prefetch_ms\":{},\"watch_prepersist_ms\":{},\"hot_processing_ms\":{},\"deferred_persist_ms\":{},\"candidate_processing_and_persist_ms\":{},\"total_ms\":{},\"strategy_input_concurrency\":{},\"localnet_intents_queued\":{},\"account_snapshot_fetches\":{},\"account_snapshot_fetch_ms\":{},\"hot_persist_intent_jobs\":{},\"decision_to_intent_count\":{},\"decision_to_intent_max_us\":{},\"live_execution_authorized\":false}}",
        candidate_mints.len(), persisted, queue_fetch_ms,
        hot_prefetch_ms + nonhot_prefetch_ms,
        hot_prefetch_ms, nonhot_prefetch_ms, watch_prepersist_ms,
        hot_processing_ms, deferred_persist_ms,
        candidate_processing_started.elapsed().as_millis(), intake_started.elapsed().as_millis(),
        strategy_input_concurrency,
        cycle_funnel.stage_count(FunnelStage::LocalnetIntentQueued),
        cycle_account_snapshot.borrow().fetch_count,
        cycle_account_snapshot.borrow().fetch_ms,
        hot_persist_intent_job_count,
        decision_to_intent_samples_us.len(),
        decision_to_intent_samples_us.iter().max().copied().unwrap_or(0),
    );
    Ok((persisted, first_error))
}

fn unhealthy_context() -> MarketContextSnapshot {
    MarketContextSnapshot {
        feed_healthy: false, market_data_fresh: false, price_change_pct: None, liquidity_drop_pct: None,
        onchain_evidence_fresh: false, onchain_event_count_5m: 0,
        onchain_unique_buyers_30s: 0, onchain_unique_sellers_30s: 0,
        onchain_buyer_change_pct: None, onchain_creator_sold_60s: None, onchain_provider_agreement_coverage_pct: None,
        onchain_net_flow_ratio_pct: None, onchain_top_wallet_share_pct: None,
        graph_edge_count: 0, graph_connected_wallets: 0, graph_event_count: 0,
        graph_evidence_count: 0, graph_provider_confirmed_evidence_count: 0,
        graph_provider_agreement_coverage_pct: None,
        graph_relation_types: 0, graph_latest_event_age_ms: None,
    }
}

fn load_market_contexts<F>(mints: &[String], concurrency: usize, fetch: F) -> HashMap<String, MarketContextSnapshot>
where F: Fn(&str) -> MarketContextSnapshot + Sync {
    let concurrency = concurrency.clamp(1, 32);
    let mut seen = HashSet::new();
    let unique = mints.iter().filter(|mint| seen.insert((*mint).clone())).cloned().collect::<Vec<_>>();
    let mut contexts = HashMap::with_capacity(unique.len());
    for batch in unique.chunks(concurrency) {
        let results = thread::scope(|scope| {
            let handles = batch.iter().map(|mint| {
                let mint = mint.clone();
                let fetch = &fetch;
                scope.spawn(move || (mint.clone(), fetch(&mint)))
            }).collect::<Vec<_>>();
            handles.into_iter().map(|handle| handle.join()).collect::<Vec<_>>()
        });
        for (index, result) in results.into_iter().enumerate() {
            match result {
                Ok((mint, context)) => { contexts.insert(mint, context); }
                Err(_) => { contexts.insert(batch[index].clone(), unhealthy_context()); }
            }
        }
    }
    contexts
}

fn unavailable_ohlcv() -> OhlcvHistory {
    OhlcvHistory {
        pair_address: None, fresh: false, reason: Some("ohlcv_fetch_failed".into()),
        latest_age_seconds: None, candles: Vec::new(),
    }
}

fn load_ohlcv_histories<F>(
    mints: &[String], concurrency: usize, fetch: F,
) -> HashMap<String, OhlcvHistory>
where F: Fn(&str) -> OhlcvHistory + Sync {
    let concurrency = concurrency.clamp(1, 32);
    let mut seen = HashSet::new();
    let unique = mints.iter().filter(|mint| seen.insert((*mint).clone())).cloned().collect::<Vec<_>>();
    let mut histories = HashMap::with_capacity(unique.len());
    for batch in unique.chunks(concurrency) {
        let results = thread::scope(|scope| {
            let handles = batch.iter().map(|mint| {
                let mint = mint.clone();
                let fetch = &fetch;
                scope.spawn(move || (mint.clone(), fetch(&mint)))
            }).collect::<Vec<_>>();
            handles.into_iter().map(|handle| handle.join()).collect::<Vec<_>>()
        });
        for (index, result) in results.into_iter().enumerate() {
            match result {
                Ok((mint, history)) => { histories.insert(mint, history); }
                Err(_) => { histories.insert(batch[index].clone(), unavailable_ohlcv()); }
            }
        }
    }
    histories
}

#[derive(Clone)]
struct FreshPositionExitQuote {
    quote: pumppilot_engine::paper_snapshot::JupiterPositionExitQuote,
    received_at: Instant,
    token_amount_raw: u128,
    token_decimals: u8,
}

impl FreshPositionExitQuote {
    fn is_fresh_for(&self, position: &pumppilot_engine::paper_execution::PaperPosition) -> bool {
        let age_ms = quote_age_with_elapsed_ms(self.quote.age_ms, self.received_at);
        self.quote.mint == position.mint
            && self.quote.token_amount_raw == self.token_amount_raw
            && self.quote.token_decimals == self.token_decimals
            && age_ms <= 3_000
            && paper_exit_quote_model_eligible(&self.quote, &position.mint, self.token_amount_raw)
    }

    fn into_fresh_quote(
        mut self,
        position: &pumppilot_engine::paper_execution::PaperPosition,
    ) -> Option<pumppilot_engine::paper_snapshot::JupiterPositionExitQuote> {
        let age_ms = quote_age_with_elapsed_ms(self.quote.age_ms, self.received_at);
        if self.quote.mint != position.mint
            || self.quote.token_amount_raw != self.token_amount_raw
            || self.quote.token_decimals != self.token_decimals
            || age_ms > 3_000
            || !paper_exit_quote_model_eligible(
                &self.quote,
                &position.mint,
                self.token_amount_raw,
            ) {
            return None;
        }
        self.quote.age_ms = age_ms;
        Some(self.quote)
    }
}

/// Obtain one exact-quantity, quote-only sell observation. The same quote is
/// used by the adaptive controller and, if requested, the PAPER close below.
/// Metadata and sell quote ages both include local request/processing latency.
fn fetch_fresh_position_exit_quote(
    client: &PaperLedgerClient,
    position: &pumppilot_engine::paper_execution::PaperPosition,
) -> Result<Option<FreshPositionExitQuote>, String> {
    let decimals_quote = client.paper_round_trip_quote(&position.mint, 100_000_000, 3)
        .map_err(|error| format!("position_exit_metadata_quote:{error}"))?;
    let metadata_received_at = Instant::now();
    if !decimals_quote.token_decimals_verified || !decimals_quote.transfer_fee_complete
        || !decimals_quote.network_fees_complete
        || quote_age_with_elapsed_ms(decimals_quote.age_ms, metadata_received_at) > 3_000 {
        return Ok(None);
    }
    let decimals = match decimals_quote.token_decimals {
        Some(value) if value <= 18 => value,
        _ => return Ok(None),
    };
    let token_amount_raw = exact_token_amount_raw(position.remaining_token_quantity, decimals)?;
    let quote = client.paper_position_exit_quote(&position.mint, token_amount_raw)
        .map_err(|error| format!("position_exit_sell_quote:{error}"))?;
    let fresh = FreshPositionExitQuote {
        quote,
        received_at: Instant::now(),
        token_amount_raw,
        token_decimals: decimals,
    };
    if !fresh.is_fresh_for(position) {
        return Ok(None);
    }
    Ok(Some(fresh))
}

fn compare_exit_quote_priority(
    left: &pumppilot_engine::paper_execution::PaperPosition,
    right: &pumppilot_engine::paper_execution::PaperPosition,
) -> std::cmp::Ordering {
    right.exit_review_required.cmp(&left.exit_review_required)
        .then_with(|| right.requested_reduction_bps.cmp(&left.requested_reduction_bps))
}

fn load_position_exit_quotes(
    client: &PaperLedgerClient,
    positions: &[pumppilot_engine::paper_execution::PaperPosition],
    concurrency: usize,
) -> HashMap<String, Result<Option<FreshPositionExitQuote>, String>> {
    let concurrency = concurrency.clamp(1, 32);
    let mut quotes = HashMap::with_capacity(positions.len());
    for batch in positions.chunks(concurrency) {
        let results = thread::scope(|scope| {
            let handles = batch.iter().map(|position| {
                let client = client.clone();
                let position = position.clone();
                scope.spawn(move || {
                    let position_id = position.position_id.clone();
                    (position_id, fetch_fresh_position_exit_quote(&client, &position))
                })
            }).collect::<Vec<_>>();
            handles.into_iter().map(|handle| handle.join()).collect::<Vec<_>>()
        });
        for (index, result) in results.into_iter().enumerate() {
            match result {
                Ok((position_id, quote)) => { quotes.insert(position_id, quote); }
                Err(_) => {
                    quotes.insert(
                        batch[index].position_id.clone(),
                        Err("position_exit_quote_worker_panicked".to_string()),
                    );
                }
            }
        }
    }
    quotes
}

/// Deterministic idempotency key for one exit intent. A timestamped key
/// made every retry a brand-new ledger operation: if the first close
/// committed but its response was lost, the next cycle would close again.
/// The key now identifies the intent itself -- position (readable prefix
/// plus a hash of the full id, so truncated prefixes cannot collide),
/// reason and close fraction -- so TP1 (take_profit, 5000 bps) and the
/// later full close (10000 bps) are distinct operations, while a retry of
/// the same intent reuses the key and replays/conflicts in the ledger
/// instead of double-closing. State version is deliberately excluded: it
/// advances on peak/TP-flag persists, so a retry after those writes would
/// mint a new key for the same intent.
fn exit_idempotency_key(
    kind: &str, position_id: &str, reason: &str, close_fraction: f64,
) -> String {
    let close_bps = (close_fraction * 10_000.0).round() as u64;
    let hash = position_id.bytes().fold(0xcbf29ce484222325u64, |hash, byte| {
        (hash ^ byte as u64).wrapping_mul(0x100000001b3)
    });
    let prefix = position_id.chars().take(48).collect::<String>();
    format!("{kind}-{prefix}-{hash:016x}-{reason}-{close_bps}")
}

/// Persist a close, treating an idempotency conflict on the deterministic
/// key as a replay of an already-committed close (commit succeeded, the
/// response was lost, and the retry carries a fresher quote, so the
/// ledger fingerprint differs and it answers conflict instead of replay).
/// The local book is then restored from the ledger -- the authoritative
/// state -- and the replay is accepted only if the restored position
/// actually reflects this close (closed for a full exit, reduced for a
/// partial). Anything else keeps the original error and fails closed.
fn close_persisted_replay_aware(
    client: &PaperLedgerClient,
    account_id: &str,
    book: &mut PaperBook,
    request: PaperCloseRequest,
) -> Result<(), String> {
    let position_id = request.position_id.clone();
    let close_fraction = request.close_fraction;
    let quantity_before = book.position(&position_id)
        .map(|position| position.remaining_token_quantity);
    match book.close_persisted(client, account_id, request) {
        Ok(_) => Ok(()),
        Err(error) if error.contains("paper_idempotency_conflict")
            || error.contains("idempotency_key_conflict")
            || error.contains("recovered_idempotency_key_requires_ledger_replay") =>
        {
            let restored = PaperBook::restore_persisted(client, account_id)
                .map_err(|restore_error| format!("{error}:exit_replay_restore:{restore_error}"))?;
            let reflected = match (restored.position(&position_id), quantity_before) {
                (Some(position), Some(before)) => {
                    if close_fraction >= 1.0 {
                        position.closed || position.remaining_token_quantity <= 1e-12
                    } else {
                        position.closed
                            || position.remaining_token_quantity < before - 1e-12
                    }
                }
                _ => false,
            };
            if !reflected {
                return Err(error);
            }
            eprintln!(
                "paper_runtime_exit_replay_reconciled position_id={} close_fraction={:.4}",
                position_id, close_fraction
            );
            *book = restored;
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn execute_review_exit_if_ready(
    client: &PaperLedgerClient,
    account_id: &str,
    book: &mut PaperBook,
    position: &pumppilot_engine::paper_execution::PaperPosition,
    fresh_quote: Option<FreshPositionExitQuote>,
    reasons: &[&str],
    // When the adaptive decision that demanded this review exit was
    // made, for decision->intent latency (batch 5). None when the
    // exit_review flag predates this cycle: the original decision
    // moment is unknown, so latency stays missing instead of being
    // understated with a fresh stamp. Never blocks the exit.
    decision_observed_at_ms: Option<u64>,
) -> Result<bool, String> {
    let quote = match fresh_quote.and_then(|fresh| fresh.into_fresh_quote(position)) {
        Some(value) => value,
        None => return Ok(false),
    };
    let quantity = position.remaining_token_quantity;
    if !quantity.is_finite() || quantity <= 0.0 { return Ok(false); }
    let proceeds_sol = quote.out_amount_lamports as f64 / 1_000_000_000.0;
    let exit_price = proceeds_sol / quantity;
    // Transient quote incompleteness waits; it never freezes the account.
    let Some(fee_fraction) = paper_exit_quote_fee_fraction(&quote) else {
        return Ok(false);
    };
    // The quoted proceeds already include route impact. Keep a separate 50 bps
    // execution-variance reserve without charging route impact a second time.
    let slippage_fraction = 0.005;
    let exit_reason = if reasons.iter().any(|reason| reason.contains("liquidity") || reason.contains("creator")) {
        PaperExitReason::LiquidityRisk
    } else {
        PaperExitReason::SignalReversal
    };
    // Review exit is always a full close of this position; the key does
    // not carry the (possibly changing) review reason, so a retry after a
    // lost response replays the same intent.
    let intent_key = exit_idempotency_key(
        "review-exit", &position.position_id, "full", 1.0,
    );
    client.create_exit_intent(
        account_id, &position.position_id, &position.mint,
        "exit_review", 1.0, &intent_key, decision_observed_at_ms,
    ).map_err(|error| format!("review_exit_intent_create:{error}"))?;
    let request = PaperCloseRequest {
        idempotency_key: intent_key,
        position_id: position.position_id.clone(),
        exit_reason: Some(exit_reason),
        exit_quote_price: exit_price,
        quote_age_ms: quote.age_ms,
        quote_fresh: quote.age_ms <= 3_000,
        close_fraction: 1.0,
        fee_fraction,
        slippage_fraction,
    };
    close_persisted_replay_aware(client, account_id, book, request)
        .map_err(|error| format!("review_exit_ledger_persist:{error}"))?;
    Ok(true)
}

fn execute_exit_engine_if_ready(
    client: &PaperLedgerClient,
    account_id: &str,
    book: &mut PaperBook,
    position: &pumppilot_engine::paper_execution::PaperPosition,
    fresh_quote: Option<&FreshPositionExitQuote>,
    creator_sold: bool,
) -> Result<bool, String> {
    let quantity = position.remaining_token_quantity;
    if !quantity.is_finite() || quantity <= 0.0 { return Ok(false); }
    let state = client.exit_engine_state(account_id, &position.position_id)
        .map_err(|error| format!("exit_engine_state_restore:{error}"))?;
    let Some(fresh_quote) = fresh_quote else {
        // Initialize entry-derived durable state even while the exact sell
        // quote is unavailable. Peak starts at entry; no market high is
        // fabricated, and no exit fill can occur without a complete quote.
        if !state.restored {
            let observed = now_ms().max(state.observed_at_ms.saturating_add(1)).max(1);
            client.record_exit_engine_state(
                account_id, &position.position_id, state.entry_price, state.entry_price,
                state.first_take_profit_taken, observed, state.version,
            ).map_err(|error| format!("exit_engine_initial_state_persist:{error}"))?;
        }
        return Ok(false);
    };
    if !fresh_quote.is_fresh_for(position) {
        if !state.restored {
            let observed = now_ms().max(state.observed_at_ms.saturating_add(1)).max(1);
            client.record_exit_engine_state(
                account_id, &position.position_id, state.entry_price, state.entry_price,
                state.first_take_profit_taken, observed, state.version,
            ).map_err(|error| format!("exit_engine_initial_state_persist:{error}"))?;
        }
        return Ok(false);
    }
    // Transient quote incompleteness (unknown Jito tip, fees above
    // proceeds) waits for the next quote; it never freezes the account.
    let Some(jito_tip) = fresh_quote.quote.jito_tip_lamports else {
        return Ok(false);
    };
    let quote_fees_lamports = fresh_quote.quote.signature_fee_lamports as u128
        + fresh_quote.quote.priority_fee_lamports as u128
        + fresh_quote.quote.rent_fee_lamports as u128
        + jito_tip as u128;
    let Some(net_out_lamports) = (fresh_quote.quote.out_amount_lamports as u128)
        .checked_sub(quote_fees_lamports) else {
        return Ok(false);
    };
    if net_out_lamports == 0 { return Ok(false); }
    // Align the decision mark with the same conservative 50 bps execution
    // reserve applied by PaperBook::close; quote impact itself is already
    // reflected in out_amount_lamports and is not subtracted a second time.
    let current_price = (net_out_lamports as f64 * (1.0 - 0.005)
        / 1_000_000_000.0) / quantity;
    if !current_price.is_finite() || current_price <= 0.0 { return Ok(false); }

    let peak_price = state.peak_price.max(current_price);
    let mut version = state.version;
    let mut persisted_observed_at_ms = state.observed_at_ms;
    // The durable state is updated only when it changes (or on first
    // initialization). Avoid turning every monitoring cycle into a database
    // write while preserving the high-water mark before any close attempt.
    if !state.restored || peak_price > state.peak_price {
        let observed_at_ms = now_ms().max(state.observed_at_ms.saturating_add(1)).max(1);
        version = client.record_exit_engine_state(
            account_id, &position.position_id, state.entry_price, peak_price,
            state.first_take_profit_taken, observed_at_ms, state.version,
        ).map_err(|error| format!("exit_engine_state_persist:{error}"))?;
        persisted_observed_at_ms = observed_at_ms;
    }

    let config = pumppilot_engine::exit_engine::ExitConfig {
        hard_stop_fraction: 0.20,
        first_take_profit_fraction: 0.35,
        first_take_profit_close_fraction: 0.50,
        final_take_profit_fraction: 1.00,
        trailing_activation_fraction: 0.20,
        trailing_drawdown_fraction: 0.15,
        max_hold_seconds: 600,
        minimum_liquidity_ratio: 0.70,
        max_quote_age_ms: 3_000,
    };
    let observation = pumppilot_engine::exit_engine::ExitObservation {
        entry_price: state.entry_price,
        current_price,
        peak_price,
        // No absolute entry/current liquidity source is available in this adapter.
        // None disables only the liquidity-floor rule; other exit rules remain active.
        entry_liquidity: None,
        current_liquidity: None,
        held_seconds: now_ms().saturating_sub(state.opened_at_ms) / 1_000,
        quote_age_ms: quote_age_with_elapsed_ms(fresh_quote.quote.age_ms, fresh_quote.received_at),
        creator_sold,
        first_take_profit_already_taken: state.first_take_profit_taken,
    };
    let recommendation = pumppilot_engine::exit_engine::recommend(config, observation)
        .map_err(|error| format!("exit_engine_recommendation:{error:?}"))?;
    let Some(reason) = recommendation.reason else { return Ok(false); };
    // Exit decision is final here: stamp it so the intent below
    // carries decision->intent latency (batch 5). Captured after the
    // recommendation, before any intent/quote/close work.
    let decision_observed_at_ms = now_ms();

    let paper_reason = match reason {
        pumppilot_engine::exit_engine::ExitReason::HardStop => PaperExitReason::StopLoss,
        pumppilot_engine::exit_engine::ExitReason::FirstTakeProfit
        | pumppilot_engine::exit_engine::ExitReason::FinalTakeProfit => PaperExitReason::TakeProfit,
        pumppilot_engine::exit_engine::ExitReason::TrailingStop => PaperExitReason::TrailingStop,
        pumppilot_engine::exit_engine::ExitReason::TimeStop => PaperExitReason::TimeStop,
        pumppilot_engine::exit_engine::ExitReason::CreatorSell
        | pumppilot_engine::exit_engine::ExitReason::LiquidityFloor => PaperExitReason::LiquidityRisk,
    };
    let close_fraction = recommendation.close_fraction;
    if !close_fraction.is_finite() || close_fraction <= 0.0 || close_fraction > 1.0 {
        return Err("exit_engine_invalid_close_fraction".into());
    }

    // Durable intent first (audit 2.2): created right after the
    // ExitEngine recommendation, before any quote/close attempt, so a
    // crash or transient quote failure resumes this exact exit instead
    // of re-deciding. record_exit advances it in its transaction.
    let intent_key = exit_idempotency_key(
        "exit-engine", &position.position_id, paper_reason.as_str(), close_fraction,
    );
    client.create_exit_intent(
        account_id, &position.position_id, &position.mint,
        paper_reason.as_str(), close_fraction, &intent_key,
        Some(decision_observed_at_ms),
    ).map_err(|error| format!("exit_engine_intent_create:{error}"))?;

    // A partial take-profit must have its own exact-quantity sell quote. Never
    // reuse the full-position quote to price half of the position.
    let mut quoted_position = position.clone();
    quoted_position.remaining_token_quantity = quantity * close_fraction;
    let quote = if close_fraction >= 1.0 {
        fresh_quote.clone()
    } else {
        match fetch_fresh_position_exit_quote(client, &quoted_position) {
            Ok(Some(value)) => value,
            Ok(None) => return Ok(false),
            Err(error) => {
                eprintln!("paper_runtime_exit_engine_partial_quote_waiting position_id={} reason={}",
                    position.position_id, safe_heartbeat_error(&error));
                return Ok(false);
            }
        }
    };
    let quote = match quote.into_fresh_quote(&quoted_position) {
        Some(value) => value,
        None => return Ok(false),
    };
    let out_sol = quote.out_amount_lamports as f64 / 1_000_000_000.0;
    // Includes the declared Jito tip; for a partial close the quote (and
    // its per-transaction tip) is for the partial quantity only.
    let Some(fee_fraction) = paper_exit_quote_fee_fraction(&quote) else {
        return Ok(false);
    };
    if !fee_fraction.is_finite() || fee_fraction < 0.0 || fee_fraction > 1.0 {
        return Ok(false);
    }
    let close_price = out_sol / quoted_position.remaining_token_quantity;
    let request = PaperCloseRequest {
        idempotency_key: intent_key,
        position_id: position.position_id.clone(),
        exit_reason: Some(paper_reason),
        exit_quote_price: close_price,
        quote_age_ms: quote.age_ms,
        quote_fresh: quote.age_ms <= 3_000,
        close_fraction,
        fee_fraction,
        slippage_fraction: 0.005,
    };
    close_persisted_replay_aware(client, account_id, book, request)
        .map_err(|error| format!("exit_engine_close_persist:{error}"))?;
    if reason == pumppilot_engine::exit_engine::ExitReason::FirstTakeProfit {
        // Commit the fill first. GET also derives this flag from persisted TP fills,
        // so a crash between the fill and this state update cannot repeat the partial TP.
        let next_observed = now_ms().max(persisted_observed_at_ms.saturating_add(1)).max(1);
        version = client.record_exit_engine_state(
            account_id, &position.position_id, state.entry_price, peak_price,
            true, next_observed, version,
        ).map_err(|error| format!("exit_engine_first_take_profit_persist_after_fill:{error}"))?;
    }
    eprintln!(
        "paper_runtime_exit_engine_executed position_id={} reason={:?} close_fraction={:.4} state_version={}",
        position.position_id, reason, close_fraction, version
    );
    Ok(true)
}

fn persist_and_apply_market_directives(
    client: &PaperLedgerClient, account_id: &str, book: &mut PaperBook,
    runtime: &mut AdaptiveNetEdgeRuntime, market_concurrency: usize,
) -> Result<(usize, u128, u128, u128), String> {
    // Restart recovery (audit 2.2): reconcile filled intents, resume
    // pending ones through their persisted exit paths (ExitEngine
    // recommendation, exit_review flag, requested reduction). Errors
    // here never freeze the account; the next cycle retries.
    match client.open_exit_intents(account_id) {
        Ok(intents) => {
            for (intent_id, state, intent_position) in &intents {
                match state.as_str() {
                    "filled" => {
                        if let Err(error) = client.advance_exit_intent(intent_id, "reconciled") {
                            eprintln!("paper_exit_intent_reconcile_failed intent={} error={}", intent_id, error);
                        }
                    }
                    "observed" | "exit_pending" | "submitted" | "filled_partial" => {
                        eprintln!("paper_exit_intent_resume intent={} position_id={} state={}",
                            intent_id, intent_position, state);
                    }
                    _ => {}
                }
            }
        }
        Err(error) => eprintln!("paper_exit_intents_open_failed error={}", error),
    }
    let positions = book.positions().into_iter().filter(|position| !position.closed)
        .map(|position| (position.position_id.clone(), position.mint.clone(), position.entry_bucket)).collect::<Vec<_>>();
    let mints = positions.iter().map(|(_, mint, _)| mint.clone()).collect::<Vec<_>>();
    let market_fetch_started = Instant::now();
    let contexts = load_market_contexts(&mints, market_concurrency, |mint| {
        let client = client.clone();
        client.market_context(mint).unwrap_or_else(|_| unhealthy_context())
    });
    let ohlcv_histories = load_ohlcv_histories(&mints, market_concurrency, |mint| {
        let client = client.clone();
        client.ohlcv_history(mint, 120).unwrap_or_else(|_| unavailable_ohlcv())
    });
    let market_fetch_ms = market_fetch_started.elapsed().as_millis();
    // Fetch exact-quantity sell quotes concurrently with a bounded worker
    // count. Quotes are obtained immediately before position evaluation so
    // sequential per-position RPC latency cannot stale the first positions.
    let mut position_snapshots = positions.iter()
        .filter_map(|(position_id, _, _)| book.position(position_id).cloned())
        .collect::<Vec<_>>();
    // Quote positions with already-persisted exit intent first. Bounded batches
    // ensure urgent positions do not wait behind the entire open-position book.
    position_snapshots.sort_by(compare_exit_quote_priority);
    let exit_quote_fetch_started = Instant::now();
    let mut fresh_sell_quotes = load_position_exit_quotes(
        client, &position_snapshots, market_concurrency,
    );
    let exit_quote_fetch_ms = exit_quote_fetch_started.elapsed().as_millis();
    let position_processing_started = Instant::now();
    let mut directives_written = 0usize;
    let cause_before = book.risk_state().entry_freeze_cause.clone();
    let paused_before = book.risk_state().strategy_paused;
    let mut cycle_freeze: Option<&str> = None;

    for (position_id, mint, entry_bucket) in positions {
        let context = contexts.get(&mint).cloned().unwrap_or_else(unhealthy_context);
        let history = ohlcv_histories.get(&mint).cloned().unwrap_or_else(unavailable_ohlcv);
        let candles = history.candles.iter().map(|(_, candle)| *candle).collect::<Vec<_>>();
        let indicator_analysis = if history.fresh { analyze_indicators(&candles) } else { None };
        let indicator_data_fresh = indicator_analysis.is_some();
        let indicator_alignment = indicator_analysis.as_ref().map(|analysis| match analysis.alignment {
            IndicatorAlignment::Bullish => 0,
            IndicatorAlignment::Mixed => 1,
            IndicatorAlignment::Bearish => 2,
        });
        let indicator_conflict_ratio = indicator_analysis.as_ref().map(|analysis| analysis.conflict_ratio);
        let indicator_trend_strength = indicator_analysis.as_ref().map(|analysis| analysis.trend_strength);
        let volatility_ratio = indicator_analysis.as_ref().map(|analysis| analysis.volatility_ratio);
        // Fetch a real sell quote for this position's exact remaining token
        // quantity. Failures stay fail-closed and are reflected in the
        // adaptive observation; never substitute a fixed-size quote.
        let (fresh_sell_quote, sell_quote_error) = match fresh_sell_quotes.remove(&position_id) {
            Some(Ok(quote)) => (quote, None),
            Some(Err(error)) => (None, Some(error)),
            None => (None, Some("position_exit_quote_result_missing".to_string())),
        };
        let sell_quote_fresh = book.position(&position_id)
            .zip(fresh_sell_quote.as_ref())
            .map(|(position, quote)| quote.is_fresh_for(position))
            .unwrap_or(false);
        if let Some(position) = book.position(&position_id).cloned().filter(|position| !position.closed) {
            match execute_exit_engine_if_ready(
                client, account_id, book, &position, fresh_sell_quote.as_ref(),
                context.onchain_evidence_fresh && context.onchain_creator_sold_60s == Some(true),
            ) {
                Ok(true) => {
                    directives_written += 1;
                    continue;
                }
                Ok(false) => {}
                Err(error) => {
                    if let Err(freeze_error) = freeze_account_checked(client, account_id, "paper_runtime_exit_engine_state_or_close_failed") {
                        return Err(format!("exit_engine_failure:{error}:{freeze_error}"));
                    }
                    return Err(format!("exit_engine_failure:{error}"));
                }
            }
        }
        if let Some(error) = sell_quote_error.as_deref() {
            eprintln!("paper_runtime_sell_quote_unavailable position_id={} reason={}", position_id, error);
        } else if fresh_sell_quote.is_none() {
            eprintln!("paper_runtime_sell_quote_unavailable position_id={} reason=quote_or_metadata_stale_incomplete_or_invalid", position_id);
        }
        let observation = RegimeObservation {
            feed_healthy: context.feed_healthy && context.market_data_fresh,
            sell_quote_fresh, liquidity_drop_pct: context.liquidity_drop_pct,
            drawdown_from_peak_pct: None, price_change_pct: context.price_change_pct,
            organic_buyers_change_pct: context.onchain_buyer_change_pct, volatility_ratio,
            indicator_data_fresh, indicator_alignment, indicator_conflict_ratio,
            indicator_trend_strength,
            strategy_expectancy_bps: None, strategy_closed_trade_count: 0,
            onchain_evidence_fresh: context.onchain_evidence_fresh,
            onchain_event_count_5m: context.onchain_event_count_5m,
            unique_buyers_30s: context.onchain_unique_buyers_30s,
            unique_sellers_30s: context.onchain_unique_sellers_30s,
            creator_sold_60s: context.onchain_creator_sold_60s,
            provider_agreement_coverage_pct: context.onchain_provider_agreement_coverage_pct,
            net_quote_flow_ratio_pct: context.onchain_net_flow_ratio_pct,
            top_wallet_flow_share_pct: context.onchain_top_wallet_share_pct,
        };
        // Supervise the exact entry bucket when the position persisted one.
        // A legacy position without a bucket uses the explicit pooled setup
        // bucket 0 in the current indicator regime rather than guessing its
        // entry pattern.
        let setup_key = entry_bucket.unwrap_or(SetupKey {
            regime: indicator_analysis.as_ref().map(|value| value.regime as u8).unwrap_or(0),
            setup: 0,
        });
        let decision = if indicator_analysis.is_some() {
            runtime.evaluate_position_indicators(&position_id, &observation, &candles, setup_key)
        } else {
            runtime.evaluate_position_market_with_edge(&position_id, &observation, setup_key)
        };
        // Adaptive exit decision stamp for decision->intent latency
        // (batch 5): only actions decided in this cycle carry it. A
        // pre-existing exit_review/reduction flag resuming from an
        // earlier cycle has no known decision moment here, so its
        // latency stays missing rather than understated.
        let decision_observed_at_ms = now_ms();
        let review_decision_observed_at_ms = decision.actions.iter()
            .any(|action| matches!(action, PositionAction::ExitReview))
            .then_some(decision_observed_at_ms);
        let reduce_decision_observed_at_ms = decision.actions.iter()
            .any(|action| matches!(action, PositionAction::ReduceExposure { .. }))
            .then_some(decision_observed_at_ms);
        // Persist the updated hysteresis counter before persisting/applying any resulting directive.
        runtime.persist_position_controller_state(client, account_id, &position_id, now_ms())
            .map_err(|error| format!("persist_adaptive_controller_state:{error}"))?;
        let reason = if decision.reasons.is_empty() { "market_observation".to_string() } else { decision.reasons.join("|") };
        for action in &decision.actions {
            let already_applied = match action {
                PositionAction::FreezeNewEntries => book.risk_state().new_entries_frozen,
                PositionAction::PauseStrategy => book.risk_state().strategy_paused,
                PositionAction::TightenRisk => true,
                PositionAction::ReduceExposure { basis_points } => book.position(&position_id).map(|p| p.requested_reduction_bps >= *basis_points).unwrap_or(false),
                PositionAction::ExitReview => book.position(&position_id).map(|p| p.exit_review_required).unwrap_or(false),
                PositionAction::Hold => true,
            };
            if already_applied { continue; }
            let (name, basis_points) = match action {
                PositionAction::FreezeNewEntries => ("freeze_new_entries", None),
                PositionAction::PauseStrategy => ("pause_strategy", None),
                PositionAction::TightenRisk => ("tighten_risk", None),
                PositionAction::ReduceExposure { basis_points } => ("reduce_exposure", Some(*basis_points)),
                PositionAction::ExitReview => ("exit_review", None),
                PositionAction::Hold => continue,
            };
            client.record_position_directive(account_id, &position_id, name, basis_points, &reason, now_ms())
                .map_err(|error| format!("persist_market_directive:{error}"))?;
            directives_written += 1;
        }
        book.apply_adaptive_decision_for_position(&position_id, &decision).map_err(str::to_string)?;
        if let Some(command) = adaptive_entry_freeze_command(&decision) {
            cycle_freeze = Some(stronger_entry_freeze(cycle_freeze, command));
        }

        // ExitReview is an explicit full-close intent. Persist a model-only PAPER close
        // only when an exact-quantity, fresh, fee-complete conservative sell quote exists.
        // This is not a transaction simulation or an on-chain fill.
        let review_position = book.position(&position_id).cloned();
        if let Some(position) = review_position.filter(|position| position.exit_review_required && !position.closed) {
            match execute_review_exit_if_ready(client, account_id, book, &position, fresh_sell_quote, &decision.reasons, review_decision_observed_at_ms) {
                Ok(true) => {
                    directives_written += 1;
                    eprintln!("paper_runtime_review_exit_reconciled position_id={}", position_id);
                }
                Ok(false) => {
                    eprintln!("paper_runtime_review_exit_waiting_for_fresh_exact_quantity_sell_quote position_id={}", position_id);
                }
                Err(error) => {
                    if let Err(freeze_error) = freeze_account_checked(client, account_id, "paper_runtime_review_exit_persistence_failed") {
                        return Err(format!("paper_runtime_review_exit:{error}:{freeze_error}"));
                    }
                    return Err(format!("paper_runtime_review_exit:{error}"));
                }
            }
        }

        // An adaptive ReduceExposure directive is an explicit partial-exit intent.
        // Execute it only after a fresh round-trip quote confirms decimals and a new
        // Jupiter sell quote matches the exact remaining token quantity.
        let reduction = book.position(&position_id).cloned()
            .map(|position| (position, book.position(&position_id).map(|p| p.requested_reduction_bps).unwrap_or(0)));
        if let Some((position, basis_points)) = reduction {
            if basis_points > 0 && !position.closed {
                let quote_size_lamports: u64 = match env::var("PAPER_QUOTE_SIZE_LAMPORTS")
                    .unwrap_or_else(|_| "30000000".into()).parse() {
                    Ok(value) if value > 0 => value,
                    _ => {
                        eprintln!("paper_partial_exit_blocked=invalid_paper_quote_size_lamports position_id={}", position_id);
                        continue;
                    }
                };
                let decimals_quote = match client.paper_round_trip_quote(&mint, quote_size_lamports, 20) {
                    Ok(quote) => quote,
                    Err(error) => {
                        eprintln!("paper_partial_exit_waiting_for_verified_mint_metadata position_id={} error={}", position_id, error);
                        continue;
                    }
                };
                if !decimals_quote.token_decimals_verified || !decimals_quote.transfer_fee_complete
                    || decimals_quote.age_ms > 20_000 {
                    eprintln!("paper_partial_exit_blocked=unverified_mint_metadata position_id={}", position_id);
                    continue;
                }
                let decimals = match decimals_quote.token_decimals {
                    Some(value) => value,
                    None => {
                        eprintln!("paper_partial_exit_blocked=missing_mint_decimals position_id={}", position_id);
                        continue;
                    }
                };
                if !(1..=10_000).contains(&basis_points) {
                    eprintln!("paper_partial_exit_blocked=invalid_reduction_basis_points position_id={}", position_id);
                    continue;
                }
                // Quote the exact fraction that PaperBook::close will record, not the
                // entire remaining position. This keeps route impact and proceeds aligned.
                let requested_token_quantity = position.remaining_token_quantity
                    * basis_points as f64 / 10_000.0;
                let token_amount_raw = match exact_token_amount_raw(requested_token_quantity, decimals) {
                    Ok(value) => value,
                    Err(error) => {
                        eprintln!("paper_partial_exit_blocked={} position_id={}", error, position_id);
                        continue;
                    }
                };
                let mut exit_quote = match client.paper_position_exit_quote(&mint, token_amount_raw) {
                    Ok(quote) => quote,
                    Err(error) => {
                        eprintln!("paper_partial_exit_waiting_for_exact_sell_quote position_id={} error={}", position_id, error);
                        continue;
                    }
                };
                let exit_quote_received_at = Instant::now();
                if exit_quote.mint != mint || exit_quote.token_amount_raw != token_amount_raw
                    || exit_quote.token_decimals != decimals || exit_quote.age_ms > 3_000
                    || !exit_quote.transfer_fee_complete {
                    eprintln!("paper_partial_exit_blocked=exit_quote_contract_mismatch position_id={}", position_id);
                    continue;
                }
                // Persist only a modelled PAPER exit: exact quantity, fresh quote,
                // complete fees/transfer-fee metadata and the separate 50 bps haircut.
                if !paper_exit_quote_model_eligible(&exit_quote, &mint, token_amount_raw) {
                    eprintln!("paper_partial_exit_blocked=conservative_paper_exit_quote_model_gate_closed position_id={}", position_id);
                    continue;
                }
                let gross_proceeds_sol = exit_quote.out_amount_lamports as f64 / 1_000_000_000.0;
                // The quote covers only the requested reduction, so derive unit price
                // from that same partial quantity (not the whole remaining position).
                let exit_price = gross_proceeds_sol / requested_token_quantity;
                // Includes the declared Jito tip of the partial-quantity
                // quote; paper_exit_quote_model_eligible above already
                // required the tip to be declared.
                let fee_fraction = match paper_exit_quote_fee_fraction(&exit_quote) {
                    Some(value) => value,
                    None => {
                        eprintln!("paper_partial_exit_blocked=jito_tip_unknown position_id={}", position_id);
                        continue;
                    }
                };
                // The route output already embeds price impact; apply only the independent 50 bps reserve.
                let slippage_fraction = 0.005;
                exit_quote.age_ms = quote_age_with_elapsed_ms(
                    exit_quote.age_ms, exit_quote_received_at,
                );
                if exit_quote.age_ms > 3_000 {
                    eprintln!("paper_partial_exit_quote_stale position_id={}", position_id);
                    continue;
                }
                // Normalized reduce key with replay-aware generation:
                // remaining quantity distinguishes a second reduce at
                // the same bps after the first filled, while a retry
                // of the same intent (same remaining) replays.
                let generation = format!(
                    "reduce-{}-{:.12}", basis_points, position.remaining_token_quantity);
                let idempotency_key = exit_idempotency_key(
                    "reduce", &position_id, &generation,
                    basis_points as f64 / 10_000.0);
                if let Err(error) = client.create_exit_intent(
                    account_id, &position_id, &mint, "reduce_exposure",
                    basis_points as f64 / 10_000.0, &idempotency_key,
                    reduce_decision_observed_at_ms) {
                    eprintln!("paper_partial_exit_intent_create_failed position_id={} error={}", position_id, error);
                    continue;
                }
                let fill = match book.execute_requested_reduction_persisted(
                    client, account_id, idempotency_key, &position_id, exit_price,
                    exit_quote.age_ms, fee_fraction, slippage_fraction,
                ) {
                    Ok(fill) => fill,
                    Err(error) => {
                        if let Err(freeze_error) = freeze_account_checked(client, account_id, "paper_partial_exit_persistence_failed") {
                            return Err(format!("paper_partial_exit_persistence_failed:{error}:{freeze_error}"));
                        }
                        eprintln!("paper_partial_exit_persistence_failed position_id={} error={}", position_id, error);
                        continue;
                    }
                };
                println!(
                    "{{\\\"service\\\":\\\"pumppilot-paper-runtime\\\",\\\"event\\\":\\\"paper_partial_exit_reconciled\\\",\\\"position_id\\\":\\\"{}\\\",\\\"token_quantity\\\":{},\\\"realized_net_pnl_sol\\\":{},\\\"remaining_token_quantity\\\":{},\\\"quote_age_ms\\\":{},\\\"mode\\\":\\\"paper_simulated_quote_only\\\"}}",
                    position_id, fill.token_quantity, fill.realized_net_pnl_sol,
                    fill.remaining_token_quantity, exit_quote.age_ms
                );
            }
        }
        println!(
            "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"market_position_observed\",\"position_id\":\"{}\",\"mint\":\"{}\",\"regime\":\"{:?}\",\"actions\":\"{:?}\",\"market_data_fresh\":{},\"feed_healthy\":{},\"onchain_evidence_fresh\":{},\"onchain_events_5m\":{},\"unique_buyers_30s\":{},\"unique_sellers_30s\":{},\"creator_sold_60s\":{:?},\"provider_agreement_pct\":{:?},\"net_quote_flow_ratio_pct\":{:?},\"top_wallet_flow_share_pct\":{:?},\"sell_quote_fresh\":{}}}",
            position_id, mint, decision.regime, decision.actions, context.market_data_fresh,
            context.feed_healthy, context.onchain_evidence_fresh, context.onchain_event_count_5m,
            context.onchain_unique_buyers_30s, context.onchain_unique_sellers_30s,
            context.onchain_creator_sold_60s, context.onchain_provider_agreement_coverage_pct,
            context.onchain_net_flow_ratio_pct, context.onchain_top_wallet_share_pct,
            sell_quote_fresh
        );
        println!(
            "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"indicator_analysis\",\"position_id\":\"{}\",\"ohlcv_fresh\":{},\"candle_count\":{},\"ohlcv_reason\":\"{}\",\"alignment\":{:?},\"conflict_ratio\":{:?},\"trend_strength\":{:?},\"volatility_ratio\":{:?}}}",
            position_id, indicator_data_fresh, candles.len(),
            history.reason.as_deref().unwrap_or("none"),
            indicator_alignment, indicator_conflict_ratio, indicator_trend_strength, volatility_ratio
        );
    }
    let position_processing_ms = position_processing_started.elapsed().as_millis();
    persist_cycle_entry_freeze(client, account_id, book, &cause_before, paused_before, cycle_freeze)?;
    Ok((directives_written, market_fetch_ms, exit_quote_fetch_ms, position_processing_ms))
}

fn stronger_entry_freeze<'a>(current: Option<&'a str>, next: &'a str) -> &'a str {
    match (current, next) {
        (_, "latch_pause") | (Some("latch_pause"), _) => "latch_pause",
        (_, "latch_risk") | (Some("latch_risk"), _) => "latch_risk",
        _ => next,
    }
}

fn persist_cycle_entry_freeze(
    client: &PaperLedgerClient, account_id: &str, book: &mut PaperBook,
    cause_before: &str, paused_before: bool, cycle_freeze: Option<&str>,
) -> Result<(), String> {
    let command = if let Some(command) = cycle_freeze {
        command
    } else if cause_before == ENTRY_FREEZE_STALE && !paused_before {
        "release_stale"
    } else {
        ""
    };
    let persist = match command {
        "release_stale" => true,
        "latch_stale" => cause_before.is_empty(),
        "latch_risk" => cause_before.is_empty() || cause_before == ENTRY_FREEZE_STALE,
        "latch_pause" => !paused_before,
        _ => false,
    };
    if !persist { return Ok(()); }
    client.sync_entry_freeze(account_id, command)
        .map_err(|error| format!("entry_freeze_persist:{error}"))?;
    if command == "release_stale" {
        book.apply_recorded_entry_freeze(command).map_err(str::to_string)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn allocator_test_account() -> pumppilot_engine::strategy::AccountRisk {
        pumppilot_engine::strategy::AccountRisk {
            equity_sol: 10.0,
            risk_fraction: 0.005,
            stop_distance_fraction: 0.05,
            max_position_sol: 1.0,
            current_exposure_sol: 0.0,
            max_exposure_sol: 6.0,
            daily_loss_fraction: 0.0,
        }
    }

    fn calibrated_exit_reliability_rows() -> Vec<pumppilot_engine::paper_snapshot::ExitReliabilityEvidence> {
        (1..=2).map(|regime| pumppilot_engine::paper_snapshot::ExitReliabilityEvidence {
            regime,
            setup: 7,
            successful_positions: 150,
            failed_positions: 0,
            censored_positions: 0,
            exit_intent_count: 150,
            latest_observed_at: Some("2026-12-26T12:00:00+00:00".into()),
        }).collect()
    }

    fn graduated_oos_evidence() -> QuantResearchEvidence {
        let selected_oos_series = (0..300usize).map(|index| {
            let regime = (index % 2 + 1) as u8;
            let net_return = 0.04 + (index % 10) as f64 * 0.002;
            pumppilot_engine::paper_snapshot::OosTradeEvidence {
                position_id: format!("oos-{index}"),
                regime,
                setup: 7,
                bucket: format!("regime={regime}/setup=7"),
                closed_at: format!(
                    "2026-01-01T00:{:02}:{:02}+00:00",
                    index / 60, index % 60
                ),
                closed_at_ms: 1_767_225_600_000 + (index as u64) * 1_000,
                net_return_fraction: net_return,
                gross_return_fraction: Some(net_return + 0.01),
                all_in_cost_fraction: Some(0.01),
            }
        }).collect();
        QuantResearchEvidence {
            status: "reported".into(),
            eligible_closed_trades: Some(600),
            oos_selected_closed_trades: Some(300),
            oos_start_at_ms: Some(1_767_225_600_000),
            graduation_passed: true,
            graduation_failures: Vec::new(),
            selected_oos_series,
        }
    }

    #[test]
    fn graduated_walk_forward_oos_drives_allocator_cap_in_paper_only() {
        let evidence = graduated_oos_evidence();
        let (json, cap, blocked) = evaluate_quant_oos_allocator(
            &evidence, &calibrated_exit_reliability_rows(), "healthy", MarketRegime::Expansion,
            &allocator_test_account(), Some(100.0), Some(100),
            Some(1.0), Some(0.10),
        );
        assert!(!blocked, "{json}");
        let cap = cap.expect("graduated allocator must produce a positive cap");
        assert!(cap > 0.0 && cap <= 1.2);
        assert!(json.contains("validated_cap_applied"));
        assert!(json.contains(r#""live_execution_authorized":false"#));
        assert!(json.contains(r#""profit_factor_infinite":true"#));
        assert!(json.contains(r#""profit_factor":null"#));
    }

    #[test]
    fn graduated_oos_allocator_blocks_unsafe_regime_and_unhealthy_account() {
        let evidence = graduated_oos_evidence();
        let (_, cap, blocked) = evaluate_quant_oos_allocator(
            &evidence, &calibrated_exit_reliability_rows(), "healthy", MarketRegime::HighVolatility,
            &allocator_test_account(), Some(100.0), Some(100),
            Some(3.0), Some(0.10),
        );
        assert!(blocked);
        assert!(cap.is_none());

        let (_, cap, blocked) = evaluate_quant_oos_allocator(
            &evidence, &calibrated_exit_reliability_rows(), "degraded", MarketRegime::Expansion,
            &allocator_test_account(), Some(100.0), Some(100),
            Some(1.0), Some(0.10),
        );
        assert!(blocked);
        assert!(cap.is_none());
    }

    #[test]
    fn graduated_allocator_blocks_when_pre_oos_exit_calibration_bucket_is_missing() {
        let evidence = graduated_oos_evidence();
        let (json, cap, blocked) = evaluate_quant_oos_allocator(
            &evidence, &[], "healthy", MarketRegime::Expansion,
            &allocator_test_account(), Some(100.0), Some(100),
            Some(1.0), Some(0.10),
        );
        assert!(blocked);
        assert!(cap.is_none());
        assert!(json.contains("graduated_oos_exit_reliability_bucket_missing"));
    }

    #[test]
    fn ungraduated_oos_remains_shadow_only_to_avoid_circular_sample_freeze() {
        let mut evidence = graduated_oos_evidence();
        evidence.status = "insufficient_data".into();
        evidence.graduation_passed = false;
        evidence.oos_selected_closed_trades = Some(120);
        let (json, cap, blocked) = evaluate_quant_oos_allocator(
            &evidence, &[], "healthy", MarketRegime::Expansion,
            &allocator_test_account(), Some(100.0), Some(100),
            Some(1.0), Some(0.10),
        );
        assert!(!blocked);
        assert!(cap.is_none());
        assert!(json.contains("shadow_only_not_graduated"));
    }

    #[test]
    fn curve_mirror_page_latency_log_is_observability_only_and_reports_outcomes() {
        let committed = curve_mirror_page_latency_log_line(
            50, 1_000, 123, 11, 22, 33, 44, 110, false,
            "committed", "committed", "none", false,
        );
        assert!(committed.contains(r#""event":"curve_mirror_page_latency""#));
        assert!(committed.contains(r#""observability_only":true"#));
        assert!(committed.contains(r#""execution_ready":false"#));
        assert!(committed.contains(r#""journal_persist_request_us":44"#));
        assert!(committed.contains(r#""page_outcome":"committed""#));
        assert!(committed.contains(r#""failure_stage":"none""#));
        assert!(committed.contains(r#""rollback":false"#));

        let failed = curve_mirror_page_latency_log_line(
            50, 1_000, 123, 11, 22, 33, 44, 110, false,
            "failed", "failed", "journal_persist", true,
        );
        assert!(failed.contains(r#""persist_status":"failed""#));
        assert!(failed.contains(r#""page_outcome":"failed""#));
        assert!(failed.contains(r#""failure_stage":"journal_persist""#));
        assert!(failed.contains(r#""rollback":true"#));

        let empty = curve_mirror_page_latency_log_line(
            0, 1_000, 123, 11, 2, 0, 0, 15, false,
            "not_attempted", "empty", "none", false,
        );
        assert!(empty.contains(r#""events":0"#));
        assert!(empty.contains(r#""page_outcome":"empty""#));
        assert!(empty.contains(r#""persist_status":"not_attempted""#));

        let fetch_failed = curve_mirror_page_latency_log_line(
            0, 1_000, 123, 900, 0, 0, 0, 905, false,
            "not_attempted", "failed", "feed_fetch", false,
        );
        assert!(fetch_failed.contains(r#""failure_stage":"feed_fetch""#));
        assert!(fetch_failed.contains(r#""page_outcome":"failed""#));
    }

    #[test]
    fn mirror_feed_stage_histograms_record_microsecond_durations() {
        let latency = PipelineLatency::new();
        record_latency_us(&latency, LatencyStage::MirrorFeedFetch, 11);
        record_latency_us(&latency, LatencyStage::MirrorEventDecode, 22);
        record_latency_us(&latency, LatencyStage::MirrorUpdate, 33);
        record_latency_us(&latency, LatencyStage::MirrorJournalPersist, 44);
        record_latency_us(&latency, LatencyStage::MirrorFeedPage, 110);
        for (stage, expected_ns) in [
            (LatencyStage::MirrorFeedFetch, 11_000),
            (LatencyStage::MirrorEventDecode, 22_000),
            (LatencyStage::MirrorUpdate, 33_000),
            (LatencyStage::MirrorJournalPersist, 44_000),
            (LatencyStage::MirrorFeedPage, 110_000),
        ] {
            assert_eq!(latency.histogram(stage).count(), 1);
            assert_eq!(latency.histogram(stage).max_ns(), expected_ns);
        }
        // These measurements do not populate decision/quote stages.
        assert_eq!(latency.histogram(LatencyStage::Decision).count(), 0);
        assert_eq!(latency.histogram(LatencyStage::Quote).count(), 0);
    }

    #[test]
    fn cycle_latency_recording_is_observability_only_and_cumulative() {
        let latency = PipelineLatency::new();
        record_cycle_latency(&latency, 3, 40, 25, 12, 90);
        record_cycle_latency(&latency, 5, 60, 35, 18, 130);
        for stage in [
            LatencyStage::Reconcile,
            LatencyStage::MarketContextFetch,
            LatencyStage::ExitQuoteFetch,
            LatencyStage::PositionProcessing,
            LatencyStage::Cycle,
        ] {
            assert_eq!(latency.histogram(stage).count(), 2, "stage {}", stage.name());
        }
        assert_eq!(latency.histogram(LatencyStage::Cycle).max_ns(), 130_000_000);
        // Daemon cycle timings must not pollute the hot-path stages.
        assert_eq!(latency.histogram(LatencyStage::Decode).count(), 0);
        assert_eq!(latency.histogram(LatencyStage::EndToEnd).count(), 0);
        let line = cycle_latency_log_line(2, &latency);
        assert!(line.contains("\"event\":\"cycle_latency_histograms\""));
        assert!(line.contains("\"observability_only\":true"));
        assert!(line.contains("\"reconcile\""));
        assert!(line.contains("\"cycle\""));
    }

    #[test]
    fn decision_quote_only_spent_when_bundle_ready() {
        let fresh = "fresh_size_specific_exit_quote_depth_and_all_in_costs";
        let token = "complete_token_control_ownership_and_exit_risk";
        let cohort = "closed_trade_strategy_cohort";
        let launch = "complete_launch_behaviour_evidence";
        // Real RPC only hot + could_unblock (2026-12-19): cycles
        // that cannot pass rugpull must not burn the shared window.
        assert!(!decision_quote_worth_spending(&[fresh], false, false, true));
        assert!(decision_quote_worth_spending(&[cohort, token], true, true, true));
        assert!(!decision_quote_worth_spending(&[token, fresh], false, true, true));
        assert!(!decision_quote_worth_spending(&[token, cohort], false, true, true));
        assert!(!decision_quote_worth_spending(&[token, cohort], true, false, true));
        // Outside the subset, only hot + could_unblock spends.
        assert!(decision_quote_worth_spending(&[launch, fresh], true, true, true));
        assert!(!decision_quote_worth_spending(&[launch, fresh], true, false, true));
        assert!(!decision_quote_worth_spending(&[launch, fresh], false, true, true));
        // Demand unconfirmed (organic 3-7 / unique <20 / unknown):
        // never spend, however ready the rest of the bundle is.
        assert!(!decision_quote_worth_spending(
            &[cohort, token], true, true, false));
        assert!(!decision_quote_worth_spending(
            &[launch, fresh], true, true, false));
        // No relevant gap: never spend.
        assert!(!decision_quote_worth_spending(&[], false, true, true));
        assert!(!decision_quote_worth_spending(&[cohort], false, true, true));
        assert!(!decision_quote_worth_spending(&[launch, cohort], true, true, true));
    }

    #[test]
    fn decision_quote_demand_matrix_matches_entry_bars() {
        // Entry bars unchanged: organic >= 8 and unique >= 20.
        assert!(decision_quote_demand_confirmed(Some(8), Some(20)));
        assert!(decision_quote_demand_confirmed(Some(30), Some(80)));
        // Organic 3-7 passes weak-demand rugpull but cannot enter.
        for organic in [0, 2, 3, 7] {
            assert!(!decision_quote_demand_confirmed(
                Some(organic), Some(50)), "organic={organic}");
        }
        assert!(!decision_quote_demand_confirmed(Some(12), Some(19)));
        assert!(!decision_quote_demand_confirmed(Some(12), Some(0)));
        // Unknown demand never confirms (fail-closed).
        assert!(!decision_quote_demand_confirmed(None, Some(50)));
        assert!(!decision_quote_demand_confirmed(Some(12), None));
        assert!(!decision_quote_demand_confirmed(None, None));
    }

    #[test]
    fn decision_quote_poller_substitution_batch19() {
        let fresh = "fresh_size_specific_exit_quote_depth_and_all_in_costs";
        // Unique>=20 + poller-due stored quote: substitution spends
        // even though organic<8 keeps entry closed.
        assert!(decision_quote_poller_substitution_eligible(
            &[fresh], true, true, true, Some(4), Some(20), Some(45_000), false));
        assert!(decision_quote_poller_substitution_eligible(
            &[fresh], true, true, true, Some(4), Some(64), None, false));
        // Organic unknown: fail-closed, no substitution.
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh], true, true, true, None, Some(64), Some(90_000), false));
        // Not poller-due yet: no addition on top of the poller.
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh], true, true, true, Some(4), Some(64), Some(44_999), false));
        // Unique below bar / unknown: never substitute.
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh], true, true, true, Some(4), Some(19), Some(90_000), false));
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh], true, true, true, Some(4), None, Some(90_000), false));
        // Non-hot, non-spender, no relevant gap.
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh], true, false, true, Some(4), Some(64), Some(90_000), false));
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh], true, true, false, Some(4), Some(64), Some(90_000), false));
        // Batch 20: cannot-unblock (token-control fields no quote
        // supplies) no longer blocks the zero-quota substitution.
        // Batch 21: preparation starts at organic >= 2 (entry
        // still >= 8); organic 0-1 still does not prepare.
        assert!(decision_quote_poller_substitution_eligible(
            &[fresh], false, true, true, Some(4), Some(64), Some(90_000), false));
        assert!(decision_quote_poller_substitution_eligible(
            &[fresh], false, true, true, Some(2), Some(64), Some(90_000), false));
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh], false, true, true, Some(1), Some(64), Some(90_000), false));
        assert!(!decision_quote_poller_substitution_eligible(
            &["closed_trade_strategy_cohort"], true, true, true,
            Some(4), Some(64), Some(90_000), false));
        // Adapt-Err execution gap is a relevant substitution gap.
        assert!(decision_quote_poller_substitution_eligible(
            &["execution_readiness"], true, true, true,
            Some(4), Some(20), Some(60_000), false));
        // Batch 28: incomplete launch/token-control fields from
        // slot coverage + cannot-unblock: no preparation spend.
        assert!(!decision_quote_poller_substitution_eligible(
            &[fresh, "incomplete_launch_behaviour_fields"],
            false, true, true, Some(9), Some(64), Some(90_000), true));
        // Batch 32: same incomplete_* label but every critical
        // field present (gate values block, not coverage): the
        // preparation substitution fires again.
        assert!(decision_quote_poller_substitution_eligible(
            &[fresh, "incomplete_launch_behaviour_fields",
              "incomplete_token_control_ownership_or_exit_risk_fields"],
            false, true, true, Some(4), Some(64), Some(90_000), false));
        assert!(decision_quote_poller_substitution_eligible(
            &[fresh, "incomplete_launch_behaviour_fields"],
            true, true, true, Some(9), Some(64), Some(90_000), false));
    }

    #[test]
    fn decision_quote_no_spend_reason_batch19() {
        assert_eq!(decision_quote_no_spend_reason(
            false, true, true, Some(9), Some(30), &[], false),
            Some("decision_quote_no_spend_not_spender"));
        assert_eq!(decision_quote_no_spend_reason(
            true, false, true, Some(9), Some(30), &[], false),
            Some("decision_quote_no_spend_not_hot"));
        // Batch 21: cannot-unblock no longer labels the cycle;
        // demand-confirmed is spendable, preparation-eligible
        // names due/relevance, organic < 2 names preparation.
        assert_eq!(decision_quote_no_spend_reason(
            true, true, false, Some(9), Some(30), &[], false), None);
        assert_eq!(decision_quote_no_spend_reason(
            true, true, true, Some(4), Some(64), &[], false),
            Some("decision_quote_no_spend_not_due_or_no_relevant_gap"));
        assert_eq!(decision_quote_no_spend_reason(
            true, true, true, Some(1), Some(64), &[], false),
            Some("decision_quote_no_spend_organic_below_2_preparation"));
        assert_eq!(decision_quote_no_spend_reason(
            true, true, true, Some(9), Some(19), &[], false),
            Some("decision_quote_no_spend_unique_below_20"));
        assert_eq!(decision_quote_no_spend_reason(
            true, true, true, None, Some(64), &[], false),
            Some("decision_quote_no_spend_demand_unknown"));
        assert_eq!(decision_quote_no_spend_reason(
            true, true, true, Some(8), Some(20), &[], false), None);
        // Batch 28 coverage label.
        assert_eq!(decision_quote_no_spend_reason(
            true, true, false, Some(9), Some(64),
            &["incomplete_launch_behaviour_fields"], true),
            Some("decision_quote_no_spend_coverage_cannot_unblock"));
        // Batch 32: incomplete_* label with all critical fields
        // present names the preparation gate, not coverage.
        assert_eq!(decision_quote_no_spend_reason(
            true, true, false, Some(4), Some(64),
            &["incomplete_launch_behaviour_fields"], false),
            Some("decision_quote_no_spend_not_due_or_no_relevant_gap"));
    }

    #[test]
    fn quote_preparation_coverage_fields_missing_batch32() {
        use pumppilot_engine::behavior::LaunchBehaviour;
        use pumppilot_engine::rugpull::{
            MarketExitRisk, OwnershipRisk, RugpullSnapshot,
            TokenControlRisk,
        };
        let behaviour = LaunchBehaviour {
            age_seconds: 600, feed_gap_detected: false,
            creator_prior_launches_60m: Some(0),
            creator_sold_within_60s: Some(false),
            creator_bundle_supply_pct: Some(0.0),
            first_block_external_buyers: Some(3),
            sniper_wallets_first_3_blocks: Some(1),
            organic_buyers_30s: Some(4), unique_buyers_5m: Some(64),
            top10_holder_pct: Some(10.0),
            // Sell depth/quote trio missing is suppliable by the
            // spend itself, never coverage-blocked.
            sell_depth_to_position_ratio: None,
            wash_trade_suspected: Some(false), metadata_host: None,
        };
        let rugpull = RugpullSnapshot {
            observed_at_ms: 1,
            controls: TokenControlRisk {
                mint_authority_active: Some(false),
                freeze_authority_active: Some(false),
                permanent_delegate: Some(false),
                transfer_hook_present: Some(false),
                default_frozen: Some(false),
                non_transferable: Some(false),
                transfer_fee_pct: Some(0.0),
                metadata_mutable: Some(false),
            },
            ownership: OwnershipRisk {
                creator_sold_supply_pct_60s: Some(0.0),
                creator_sold_supply_pct_5m: Some(0.0),
                related_wallet_supply_pct: Some(0.0),
                related_wallet_sold_supply_pct_5m: Some(0.0),
                top1_holder_pct: Some(2.0), top5_holder_pct: Some(5.0),
                top10_holder_pct: Some(10.0),
                creator_funding_cluster_detected: Some(false),
            },
            market: MarketExitRisk {
                liquidity_now_quote: Some(100.0),
                liquidity_60s_ago_quote: Some(100.0),
                price_drawdown_60s_pct: Some(0.0),
                organic_buyers_30s: Some(4),
                wash_trading_suspected: Some(false),
                sell_quote_available: None, sell_quote_age_ms: None,
                sell_price_impact_pct: None,
                sell_depth_to_position_ratio: None,
                feed_gap_detected: false,
            },
        };
        assert!(!quote_preparation_coverage_fields_missing(
            Some(&behaviour), Some(&rugpull)));
        // One None launch field (slot-coverage gap) re-arms the
        // batch-28 waste guard; absent components fail closed.
        let mut gapped = behaviour.clone();
        gapped.first_block_external_buyers = None;
        assert!(quote_preparation_coverage_fields_missing(
            Some(&gapped), Some(&rugpull)));
        assert!(quote_preparation_coverage_fields_missing(
            None, Some(&rugpull)));
        assert!(quote_preparation_coverage_fields_missing(
            Some(&behaviour), None));
    }

    #[test]
    fn slim_evidence_two_stage_batch28() {
        let big = "x".repeat(30_000);
        let other = "y".repeat(30_000);
        let evidence = format!(
            "{{\"a\":\"{}\",\"b\":\"{}\"}}", big, other);
        let slimmed = slim_evidence_json(evidence, &[&big, &other]);
        assert!(slimmed.len() <= 44 * 1024);
        assert!(slimmed.contains("digest_only"));
        let small = "{\"a\":1}".to_string();
        assert_eq!(slim_evidence_json(small.clone(), &[&big]), small);
    }

    #[test]
    fn decision_quote_spender_parse_fail_closed() {
        assert!(decision_quote_spender_enabled(Some("true")));
        assert!(decision_quote_spender_enabled(Some("1")));
        assert!(!decision_quote_spender_enabled(None));
        assert!(!decision_quote_spender_enabled(Some("false")));
        assert!(!decision_quote_spender_enabled(Some("yes")));
        assert!(!decision_quote_spender_enabled(Some("")));
    }

    #[test]
    fn decision_quote_adapt_retry_only_execution_gap_hot() {
        let eligible = ["execution_readiness",
            "incomplete_token_control_ownership_or_exit_risk_fields"];
        assert!(decision_quote_adapt_retry_eligible(
            &eligible, true, true, true, true));
        assert!(decision_quote_adapt_retry_eligible(
            &["incomplete_execution_exit_depth_and_all_in_costs"],
            true, true, true, true));
        // Other hard component, non-hot, cannot unblock, or not
        // the spender runtime: no spend.
        assert!(!decision_quote_adapt_retry_eligible(
            &["execution_readiness", "launch_behaviour"],
            true, true, true, true));
        assert!(!decision_quote_adapt_retry_eligible(
            &eligible, false, true, true, true));
        assert!(!decision_quote_adapt_retry_eligible(
            &eligible, true, false, true, true));
        assert!(!decision_quote_adapt_retry_eligible(
            &eligible, true, true, false, true));
        // Demand unconfirmed: no spend either.
        assert!(!decision_quote_adapt_retry_eligible(
            &eligible, true, true, true, false));
        assert!(!decision_quote_adapt_retry_eligible(
            &["incomplete_launch_behaviour_fields"], true, true, true, true));
    }

    fn fresh_quote(sell: u64, age: u64, impact: f64) -> FreshDecisionQuote {
        FreshDecisionQuote {
            sell_output_lamports: sell, age_ms: age,
            sell_price_impact_pct: impact, buy_price_impact_pct: None,
            round_trip_cost_fraction: None,
            sell_depth_to_position_ratio: None,
        }
    }

    #[test]
    fn fresh_quote_fallback_when_first_venue_stale_or_invalid() {
        // Tuple-complete first quote wins without asking the second.
        let mut complete = fresh_quote(100, 900, 0.1);
        complete.buy_price_impact_pct = Some(0.2);
        complete.round_trip_cost_fraction = Some(0.05);
        complete.sell_depth_to_position_ratio = Some(3.0);
        assert_eq!(
            pick_fresh_quote(Some(complete), || panic!("must not ask")),
            Some(complete));
        // Usable but tuple-incomplete first (Jupiter, no depth) must
        // not mask a tuple-complete second venue.
        assert_eq!(
            pick_fresh_quote(Some(fresh_quote(100, 900, 0.1)),
                || Some(complete)),
            Some(complete));
        // Neither tuple validates: keep the first usable quote.
        assert_eq!(
            pick_fresh_quote(Some(fresh_quote(100, 900, 0.1)),
                || Some(fresh_quote(90, 300, 0.2))),
            Some(fresh_quote(100, 900, 0.1)));
        assert_eq!(
            pick_fresh_quote(Some(fresh_quote(100, 2_000, 0.1)),
                || Some(fresh_quote(90, 300, 0.2))),
            Some(fresh_quote(90, 300, 0.2)));
        assert_eq!(
            pick_fresh_quote(Some(fresh_quote(0, 100, 0.1)),
                || Some(fresh_quote(90, 300, 0.2))),
            Some(fresh_quote(90, 300, 0.2)));
        assert_eq!(
            pick_fresh_quote(None, || Some(fresh_quote(90, 300, f64::NAN))),
            None);
        assert_eq!(
            pick_fresh_quote(Some(fresh_quote(100, 2_000, 0.1)), || None),
            Some(fresh_quote(100, 2_000, 0.1)));
        // Tuple validation is decoupled from Enter but keeps bars.
        let mut quote = fresh_quote(100, 900, 0.1);
        assert!(!quote.tuple_validates());
        quote.buy_price_impact_pct = Some(0.2);
        quote.round_trip_cost_fraction = Some(0.05);
        quote.sell_depth_to_position_ratio = Some(3.0);
        assert!(quote.tuple_validates());
        quote.sell_depth_to_position_ratio = Some(1.5);
        assert!(!quote.tuple_validates());
    }

    #[test]
    fn runtime_wakeup_classifies_only_exact_known_messages() {
        assert_eq!(classify_runtime_wakeup(b"candidate_queue_committed"), (true, false));
        assert_eq!(classify_runtime_wakeup(b"confirmed_trade_events_committed"), (false, true));
        assert_eq!(classify_runtime_wakeup(b"candidate_queue_committed\0"), (false, false));
        assert_eq!(classify_runtime_wakeup(b"unknown"), (false, false));
    }

    #[test]
    fn wakeup_pending_coalesces_burst_without_losing_last_event() {
        let mut pending = super::WakeupPending::default();
        pending.record(true, false);
        pending.record(false, true);
        pending.record(true, false);
        assert!(pending.any());
        assert_eq!(
            pending.take(),
            super::WakeupPending { candidate: true, trade_event: true },
        );
        assert!(!pending.any());
    }

    #[test]
    fn position_token_amount_conversion_requires_exact_representable_raw_quantity() {
        assert_eq!(exact_token_amount_raw(1.25, 6).unwrap(), 1_250_000);
        // A 25% adaptive reduction quotes the same 25% quantity that close() records.
        assert_eq!(exact_token_amount_raw(1.25 * 2_500.0 / 10_000.0, 6).unwrap(), 312_500);
        assert!(exact_token_amount_raw(0.0, 6).is_err());
        assert!(exact_token_amount_raw(1.0, 19).is_err());
        assert!(exact_token_amount_raw(1.0000004, 6).is_err());
        assert!(exact_token_amount_raw(10_000_000_000.0, 9).is_err());
    }

    #[test]
    fn incomplete_strategy_decision_preserves_every_component_blocker() {
        let json = incomplete_strategy_decision_json(&[
            "account_risk_snapshot",
            "incomplete_launch_behaviour_fields",
            "incomplete_token_control_ownership_or_exit_risk_fields",
        ]);
        assert!(json.contains("\"account_risk_snapshot\""));
        assert!(json.contains("\"incomplete_launch_behaviour_fields\""));
        assert!(json.contains("\"incomplete_token_control_ownership_or_exit_risk_fields\""));
        assert!(json.contains("\"action\":\"Watch\""));
        assert!(json.contains("\"score\":0"));
    }

    #[test]
    fn candidate_queue_parser_extracts_objects_with_nested_evidence() {
        let body = r#"{"entry_gate_supported":false,"candidates":[{"mint":"11111111111111111111111111111111","state":"awaiting_engine_input","preselection_score":80,"readiness_evidence":{"nested":{"x":1}},"strategy_input_ready":false,"entry_authorized":false,"last_seen_at_ms":123},{"mint":"So11111111111111111111111111111111111111112","state":"blocked","preselection_score":10,"strategy_input_ready":false,"entry_authorized":false,"last_seen_at_ms":456}]}"#;
        let objects = candidate_objects(body).unwrap();
        assert_eq!(objects.len(), 2);
        assert_eq!(json_field(objects[0], "mint"), Some("11111111111111111111111111111111"));
        assert_eq!(json_field(objects[1], "state"), Some("blocked"));
    }

    #[test]
    fn candidate_queue_parser_rejects_malformed_array() {
        assert!(candidate_objects(r#"{"candidates":[{"mint":"x"}"#).is_err());
    }

    #[test]
    fn candidate_evidence_parser_preserves_nested_json_values() {
        let object = r#"{"readiness_evidence":{"price_usd":"1.25","nested":{"safe":true}},"missing_evidence":["token_controls","sell_quote"]}"#;
        assert_eq!(
            json_raw_value(object, "readiness_evidence"),
            Some(r#"{"price_usd":"1.25","nested":{"safe":true}}"#)
        );
        assert_eq!(
            json_raw_value(object, "missing_evidence"),
            Some(r#"["token_controls","sell_quote"]"#)
        );
    }

    #[test]
    fn candidate_evidence_parser_rejects_unterminated_json() {
        let object = r#"{"readiness_evidence":{"nested":[1,2}"#;
        assert_eq!(json_raw_value(object, "readiness_evidence"), None);
    }

    #[test]
    fn json_reader_reads_top_level_readiness_not_the_nested_copy() {
        // Audit 2026-12-09 P2-2: the API emits readiness_evidence (which
        // itself carries strategy_input_ready / entry_authorized) before
        // the candidate's own top-level fields. A naive first-occurrence
        // reader returns the nested copy; the gate must read the column.
        let object = r#"{"mint":"11111111111111111111111111111111","state":"awaiting_engine_input","readiness_evidence":{"strategy_input_ready":true,"entry_authorized":true},"strategy_input_ready":false,"entry_authorized":false,"last_seen_at_ms":123}"#;
        assert_eq!(json_field(object, "strategy_input_ready"), Some("false"));
        assert_eq!(json_field(object, "entry_authorized"), Some("false"));
        assert_eq!(json_field(object, "mint"), Some("11111111111111111111111111111111"));
        assert_eq!(
            json_raw_value(object, "readiness_evidence"),
            Some(r#"{"strategy_input_ready":true,"entry_authorized":true}"#)
        );
        // A key that exists only nested is not a top-level member.
        assert_eq!(json_field(r#"{"readiness_evidence":{"only_nested":true}}"#, "only_nested"), None);
        // Nested string values never match, even when they contain the key.
        assert_eq!(
            json_field(r#"{"note":"strategy_input_ready\":true","strategy_input_ready":false}"#, "strategy_input_ready"),
            Some("false")
        );
    }

    #[test]
    fn market_context_fetch_is_deduplicated_and_bounded_parallel() {
        let mints = (0..12).map(|i| format!("mint-{i}")).chain(["mint-1".to_string(), "mint-4".to_string()]).collect::<Vec<_>>();
        let active = AtomicUsize::new(0);
        let maximum = AtomicUsize::new(0);
        let contexts = load_market_contexts(&mints, 3, |mint| {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            maximum.fetch_max(current, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(10));
            active.fetch_sub(1, Ordering::SeqCst);
            MarketContextSnapshot {
                feed_healthy: true, market_data_fresh: true,
                price_change_pct: Some(if mint == "mint-1" { 1.0 } else { 0.0 }),
                liquidity_drop_pct: None, onchain_evidence_fresh: true,
                onchain_event_count_5m: 4, onchain_unique_buyers_30s: 3,
                onchain_unique_sellers_30s: 1, onchain_buyer_change_pct: Some(0.0),
                onchain_creator_sold_60s: Some(false),
                onchain_provider_agreement_coverage_pct: Some(100.0),
                onchain_net_flow_ratio_pct: Some(15.0), onchain_top_wallet_share_pct: Some(20.0),
                graph_edge_count: 2, graph_connected_wallets: 2, graph_event_count: 4,
                graph_evidence_count: 4, graph_provider_confirmed_evidence_count: 4,
                graph_provider_agreement_coverage_pct: Some(100.0), graph_relation_types: 2,
                graph_latest_event_age_ms: Some(100),
            }
        });
        assert_eq!(contexts.len(), 12);
        assert!(maximum.load(Ordering::SeqCst) > 1);
        assert!(maximum.load(Ordering::SeqCst) <= 3);
        assert_eq!(contexts["mint-1"].price_change_pct, Some(1.0));
    }

    #[test]
    fn candidate_strategy_input_prefetch_is_bounded_and_deduplicated() {
        let mints = (0..7).map(|i| format!("mint-{i}"))
            .chain(["mint-1".to_string(), "mint-4".to_string()])
            .collect::<Vec<_>>();
        let active = AtomicUsize::new(0);
        let maximum = AtomicUsize::new(0);
        let results = super::load_candidate_strategy_inputs(&mints, 3, |mint| {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            maximum.fetch_max(current, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(10));
            active.fetch_sub(1, Ordering::SeqCst);
            Ok(format!("{mint}-evidence"))
        });
        assert_eq!(results.len(), 7);
        assert!(maximum.load(Ordering::SeqCst) > 1);
        assert!(maximum.load(Ordering::SeqCst) <= 3);
        assert_eq!(results["mint-1"].result.as_deref(), Ok("mint-1-evidence"));
        assert!(results["mint-1"].elapsed_us.unwrap_or(0) > 0);
    }

    #[test]
    fn empty_market_mint_list_is_safe() {
        let contexts = load_market_contexts(&[], 0, |_| unreachable!());
        assert!(contexts.is_empty());
    }

    fn pumpswap_quote_payload() -> &'static str {
        // Same round-trip numbers as the `PumpswapRoundTripQuote` model
        // fixture in `paper_snapshot`: 0.1 SOL in, 99,470,150 lamports back.
        r#"{"quote_input_raw":100000000,"buy_base_gross_raw":1000000000,"buy_transfer_fee_raw":0,"base_received_raw":1000000000,"sell_transfer_fee_raw":0,"base_delivered_to_pool_raw":1000000000,"sell_quote_gross_raw":99500000,"buy_protocol_fee_raw":20000,"buy_lp_fee_raw":5000,"buy_creator_fee_raw":5000,"sell_protocol_fee_raw":19900,"sell_lp_fee_raw":4975,"sell_creator_fee_raw":4975,"sell_quote_net_raw":99470150,"trading_net_pnl_raw":-529850,"trading_net_return_bps":-53,"buy_network_fee_raw":5000,"sell_network_fee_raw":5000,"costs_complete":false,"execution_ready":false}"#
    }

    fn pumpswap_quote_fixture(observed_at_ms: u64) -> String {
        format!(
            r#"{{"source":"pumpfun_pumpswap_dual_rpc","pool_address":"11111111111111111111111111111111","slot":479194120,"quote_input_raw":100000000,"quote":{},"fee_provenance":{{"pool_digest":"abc"}},"observed_at_ms":{}}}"#,
            pumpswap_quote_payload(),
            observed_at_ms
        )
    }

    #[test]
    fn pump_curve_candidate_survives_independent_pumpswap_rejection() {
        let strategy_decision = r#"{"action":"EnterPaperResearch","score":82,"research_mode":true}"#;
        let pumpswap_rejected = r#"{"status":"round_trip_quote_model_gate_closed","venue":"pumpswap","quote_model_eligible":false}"#;

        // A missing/uneconomic PumpSwap route blocks only PumpSwap. It must
        // not turn the already-approved strategy decision into WATCH or
        // prevent the independently validated Pump curve assessment.
        assert!(!pumpswap_localnet_intent_eligible(strategy_decision, pumpswap_rejected));
        assert!(pump_curve_localnet_intent_eligible(strategy_decision));
    }

    #[test]
    fn pumpswap_candidate_is_preferred_but_pump_fallback_remains_available() {
        let strategy_decision = r#"{"action":"EnterPaper","score":91}"#;
        let pumpswap_approved = r#"{"status":"assessed","venue":"pumpswap","quote_model_eligible":true}"#;
        let pumpswap_rejected = r#"{"status":"route_identity_unverified","venue":"pumpswap","quote_model_eligible":false}"#;

        assert!(pumpswap_localnet_intent_eligible(strategy_decision, pumpswap_approved));
        assert!(!pumpswap_localnet_intent_eligible(strategy_decision, pumpswap_rejected));
        assert!(pump_curve_localnet_intent_eligible(strategy_decision));
    }

    #[test]
    fn pumpswap_quote_must_match_the_entry_quote_size() {
        // Audit 2026-12-09 P2-6: PAPER_QUOTE_SIZE_LAMPORTS sizes the entry
        // while PUMPSWAP_QUOTE_SIZE_SOL sizes the PumpSwap quote. The
        // fixture quote is for 0.1 SOL (100_000_000 lamports).
        let now = 1_766_000_000_000u64;
        let quote = parse_pumpswap_round_trip_quote(
            &pumpswap_quote_fixture(now - 60_000), now,
        ).expect("fixture parses");
        assert_eq!(quote.quote_input_raw, 100_000_000);
        assert!(pumpswap_quote_matches_entry_size(&quote, 100_000_000));
        assert!(!pumpswap_quote_matches_entry_size(&quote, 50_000_000));
        assert!(!pumpswap_quote_matches_entry_size(&quote, 200_000_000));
    }

    #[test]
    fn pumpswap_route_binding_stays_unverified_without_pumpswap_economics_assessment() {
        let now = 1_766_000_000_000u64;
        let binding =
            verify_pumpswap_route_binding(&pumpswap_quote_fixture(now - 60_000), now, false);
        assert!(binding.route_identity_verified);
        // Route identity alone never verifies the binding: the entry path
        // must have assessed the economics on this PumpSwap quote.
        assert!(!binding.verified);
        assert_eq!(binding.reason, "entry_economics_not_verified_on_pumpswap_quote");
        assert_eq!(binding.pool, "11111111111111111111111111111111");
        assert_eq!(binding.slot, 479_194_120);
        assert_eq!(binding.observed_at_ms, now - 60_000);
        assert_eq!(binding.quote_input_raw, 100_000_000);
    }

    #[test]
    fn pumpswap_economics_gate_does_not_authorize_jupiter_fill_as_pumpswap() {
        let now = 1_766_000_000_000u64;
        let binding =
            verify_pumpswap_route_binding(&pumpswap_quote_fixture(now - 60_000), now, true);
        assert!(binding.route_identity_verified);
        assert!(!binding.verified);
        assert_eq!(binding.reason, "pumpswap_quote_is_gate_only_not_fill_source");
    }

    #[test]
    fn pumpswap_route_binding_rejects_missing_stale_and_wrong_source_quotes() {
        let now = 1_766_000_000_000u64;
        assert_eq!(
            verify_pumpswap_route_binding("null", now, true).reason,
            "pumpswap_quote_missing"
        );
        let wrong_source = pumpswap_quote_fixture(now - 60_000)
            .replace("pumpfun_pumpswap_dual_rpc", "single_rpc");
        assert_eq!(
            verify_pumpswap_route_binding(&wrong_source, now, true).reason,
            "pumpswap_quote_source_unverified"
        );
        assert_eq!(
            verify_pumpswap_route_binding(&pumpswap_quote_fixture(now - 120_001), now, true).reason,
            "pumpswap_quote_stale"
        );
        assert_eq!(
            verify_pumpswap_route_binding(&pumpswap_quote_fixture(now + 1_000), now, true).reason,
            "pumpswap_quote_observed_at_future"
        );
        // Exactly one refresh cycle old is still fresh route identity.
        assert!(verify_pumpswap_route_binding(&pumpswap_quote_fixture(now - 120_000), now, true)
            .route_identity_verified);
    }

    #[test]
    fn pumpswap_route_binding_rejects_bad_pool_and_missing_payload() {
        let now = 1_766_000_000_000u64;
        let bad_pool = pumpswap_quote_fixture(now - 60_000)
            .replace("11111111111111111111111111111111", "not-a-pool!");
        assert_eq!(
            verify_pumpswap_route_binding(&bad_pool, now, true).reason,
            "pumpswap_pool_address_invalid"
        );
        let no_payload = pumpswap_quote_fixture(now - 60_000)
            .replace(&format!(",\"quote\":{}", pumpswap_quote_payload()), "");
        assert_eq!(
            verify_pumpswap_route_binding(&no_payload, now, true).reason,
            "pumpswap_quote_payload_missing"
        );
        let no_provenance = pumpswap_quote_fixture(now - 60_000)
            .replace(r#","fee_provenance":{"pool_digest":"abc"}"#, "");
        assert_eq!(
            verify_pumpswap_route_binding(&no_provenance, now, true).reason,
            "pumpswap_fee_provenance_missing"
        );
    }

    #[test]
    fn pumpswap_route_binding_json_never_authorizes_jupiter_fill_as_pumpswap() {
        let now = 1_766_000_000_000u64;
        let binding =
            verify_pumpswap_route_binding(&pumpswap_quote_fixture(now - 60_000), now, true);
        let json = pumpswap_route_binding_json(&binding);
        assert!(json.contains("\"venue\":\"pumpswap\""));
        assert!(json.contains("\"verified\":false"));
        assert!(!json.contains("\"verified\":true"));
        assert!(json.contains("pumpswap_quote_is_gate_only_not_fill_source"));
        let entry_evidence = format!(
            "{{\"execution_route\":{},\"strategy_route\":{}}}",
            &json, &json
        );
        assert!(entry_evidence.contains("\"execution_route\":{\"venue\":\"pumpswap\""));
        assert!(entry_evidence.contains("\"strategy_route\":{\"venue\":\"pumpswap\""));
    }

    #[test]
    fn batch27_intent_assessment_helper_gate_closed_on_null_quote() {
        // Same helper judges queue-captured and re-fetched quotes;
        // a missing quote can never become intent-eligible.
        let (json, cost, components, validated) =
            assess_pumpswap_intent_quote(
                "null", 30_000_000, 0.03, None, None, true);
        assert!(json.contains("\"quote_model_eligible\":false"));
        assert!(cost.is_none() && components.is_none() && !validated);
        assert!(!pumpswap_localnet_intent_eligible(
            "{\"action\":\"EnterPaperResearch\"}", &json));
    }

    fn batch50_complete_pumpswap_payload() -> &'static str {
        // Fully costed variant of pumpswap_quote_payload: every fee
        // family present and costs_complete, at the production quote
        // size (0.03 SOL). Route arithmetic is consistent: gross
        // 29,850,000 - sell fees 8,955 = net 29,841,045; net return
        // -158,955 lamports = -53 bps on 30,000,000 in.
        r#"{"quote_input_raw":30000000,"buy_base_gross_raw":300000000,"buy_transfer_fee_raw":0,"base_received_raw":300000000,"sell_transfer_fee_raw":0,"base_delivered_to_pool_raw":300000000,"sell_quote_gross_raw":29850000,"buy_protocol_fee_raw":6000,"buy_lp_fee_raw":1500,"buy_creator_fee_raw":1500,"sell_protocol_fee_raw":5970,"sell_lp_fee_raw":1493,"sell_creator_fee_raw":1492,"sell_quote_net_raw":29841045,"trading_net_pnl_raw":-158955,"trading_net_return_bps":-53,"buy_network_fee_raw":5000,"sell_network_fee_raw":5000,"buy_priority_fee_raw":1000,"sell_priority_fee_raw":1000,"buy_jito_tip_raw":0,"sell_jito_tip_raw":0,"buy_rent_deposit_raw":0,"sell_rent_deposit_raw":0,"cash_requirements_complete":true,"costs_complete":true,"execution_ready":false}"#
    }

    fn batch50_complete_pumpswap_quote(observed_at_ms: u64) -> String {
        format!(
            r#"{{"source":"pumpfun_pumpswap_dual_rpc","pool_address":"11111111111111111111111111111111","slot":479194120,"quote_input_raw":30000000,"quote":{},"fee_provenance":{{"pool_digest":"abc"}},"observed_at_ms":{}}}"#,
            batch50_complete_pumpswap_payload(),
            observed_at_ms
        )
    }

    fn batch50_complete_research_input(
    ) -> pumppilot_engine::strategy::StrategyInput {
        use pumppilot_engine::behavior::{LaunchBehaviour, TraderCohort};
        use pumppilot_engine::market::Candle;
        use pumppilot_engine::rugpull::{
            MarketExitRisk, OwnershipRisk, RugpullSnapshot, TokenControlRisk,
        };
        use pumppilot_engine::strategy::{
            AccountRisk, ExecutionAssessmentState, ExecutionReadiness,
            OnchainGraphEvidence, StrategyInput,
        };
        StrategyInput {
            onchain_graph: OnchainGraphEvidence {
                edge_count: 4, connected_wallets: 3, event_count: 12,
                evidence_count: 12, provider_confirmed_evidence_count: 12,
                provider_agreement_coverage_pct: Some(100.0),
                relation_types: 3, latest_event_age_ms: Some(250),
            },
            snapshot: pumppilot_engine::TokenSnapshot {
                age_seconds: 90, liquidity_sol: Some(50.0),
                market_cap_sol: Some(500.0),
                mint_authority_active: Some(false),
                freeze_authority_active: Some(false),
                top10_holder_pct: Some(20.0), creator_rug_rate: Some(0.0),
                buy_sell_ratio: Some(1.5), volume_5m_sol: Some(20.0),
                volume_1h_sol: Some(100.0), source_lag_ms: 100,
            },
            behaviour: LaunchBehaviour {
                age_seconds: 90, feed_gap_detected: false,
                creator_prior_launches_60m: Some(0),
                creator_sold_within_60s: Some(false),
                creator_bundle_supply_pct: Some(2.0),
                first_block_external_buyers: Some(3),
                sniper_wallets_first_3_blocks: Some(1),
                organic_buyers_30s: Some(15), unique_buyers_5m: Some(40),
                top10_holder_pct: Some(20.0),
                sell_depth_to_position_ratio: Some(3.0),
                wash_trade_suspected: Some(false), metadata_host: None,
            },
            rugpull: RugpullSnapshot {
                observed_at_ms: 10_000,
                controls: TokenControlRisk {
                    mint_authority_active: Some(false),
                    freeze_authority_active: Some(false),
                    permanent_delegate: Some(false),
                    transfer_hook_present: Some(false),
                    default_frozen: Some(false),
                    non_transferable: Some(false),
                    transfer_fee_pct: Some(0.0),
                    metadata_mutable: Some(false),
                },
                ownership: OwnershipRisk {
                    creator_sold_supply_pct_60s: Some(0.0),
                    creator_sold_supply_pct_5m: Some(0.0),
                    related_wallet_supply_pct: Some(5.0),
                    related_wallet_sold_supply_pct_5m: Some(0.0),
                    top1_holder_pct: Some(5.0), top5_holder_pct: Some(20.0),
                    top10_holder_pct: Some(35.0),
                    creator_funding_cluster_detected: Some(false),
                },
                market: MarketExitRisk {
                    liquidity_now_quote: Some(100.0),
                    liquidity_60s_ago_quote: Some(100.0),
                    price_drawdown_60s_pct: Some(2.0),
                    organic_buyers_30s: Some(20),
                    wash_trading_suspected: Some(false),
                    sell_quote_available: Some(true),
                    sell_quote_age_ms: Some(200),
                    sell_price_impact_pct: Some(2.0),
                    sell_depth_to_position_ratio: Some(5.0),
                    feed_gap_detected: false,
                },
            },
            candles: vec![
                Candle { open: 10.0, high: 10.2, low: 9.9, close: 10.1, volume: 10.0 },
                Candle { open: 10.1, high: 10.3, low: 10.0, close: 10.2, volume: 10.0 },
                Candle { open: 10.2, high: 10.4, low: 10.1, close: 10.3, volume: 10.0 },
                Candle { open: 10.3, high: 10.5, low: 10.2, close: 10.4, volume: 10.0 },
                Candle { open: 10.4, high: 10.6, low: 10.3, close: 10.5, volume: 10.0 },
                Candle { open: 10.5, high: 11.2, low: 10.4, close: 11.0, volume: 20.0 },
            ],
            execution: ExecutionReadiness {
                provider_count: 2, matching_provider_count: 2,
                mismatched_provider_count: 0,
                provider_agreement_coverage_pct: Some(100.0),
                slot_gap_detected: false, sell_quote_fresh: true,
                sell_quote_age_ms: Some(500),
                sell_depth_to_position_ratio: Some(3.0),
                round_trip_cost_fraction: Some(0.02),
                expected_gross_edge_fraction: None,
                minimum_net_edge_fraction: Some(0.005),
                estimated_entry_impact_pct: Some(1.0),
                estimated_exit_impact_pct: Some(2.0),
                assessment_state: ExecutionAssessmentState::Executable,
                assessment_unknown_components: Vec::new(),
            },
            account: AccountRisk {
                equity_sol: 10_000.0, risk_fraction: 0.005,
                stop_distance_fraction: 0.15, max_position_sol: 0.25,
                current_exposure_sol: 0.0, max_exposure_sol: 1.0,
                daily_loss_fraction: 0.0,
            },
            strategy_cohort: Some(TraderCohort::Unproven),
            curve_mirror_observation: None,
            calibration_mode_allowed: true,
        }
    }

    #[test]
    fn batch50_final_leg_candidate_passing_every_gate_reaches_intent_eligibility() {
        use pumppilot_engine::sizing_policy::{
            confidence_scaled_risk_fraction, confidence_sizing,
            size_research_only, ConfidenceInputs, ResearchSizingInput,
        };
        use pumppilot_engine::strategy_runtime::{
            apply_onchain_flow_gate, apply_strategy_health_gate,
        };

        // Spender + demand bars: the research runtime is the spender
        // and the spend demand bars are the entry demand bars.
        assert!(decision_quote_spender_enabled(Some("true")));
        assert!(!decision_quote_spender_enabled(Some("false")));
        assert!(decision_quote_demand_confirmed(Some(8), Some(20)));
        assert!(!decision_quote_demand_confirmed(Some(7), Some(20)));

        // Strategy: a calibration-research candidate with complete
        // evidence is authorized as EnterPaperResearch.
        let input = batch50_complete_research_input();
        let decision = pumppilot_engine::strategy::evaluate_entry(&input);
        assert_eq!(decision.action, EntryAction::EnterPaperResearch,
            "complete calibration candidate must enter research: {:?}", decision.reasons);
        assert!(decision.research_mode && decision.calibration_mode);
        assert!(decision.estimated_position_sol > 0.0);

        // The second, flow-based evaluation the daemon applies to
        // entry candidates must not contradict the first on fresh,
        // fully agreed flow evidence.
        let flow = OnchainFlowEvidence {
            age_ms: 0, provider_coverage_pct: Some(100.0),
            event_count_5m: 10, unique_buyers_30s: 15,
            unique_sellers_30s: 5, net_flow_ratio_pct: Some(10.0),
            top_wallet_share_pct: Some(20.0),
            buyer_change_pct: Some(5.0), creator_sold_60s: Some(false),
            price_change_pct: Some(2.0),
        };
        let decision = apply_onchain_flow_gate(decision, &flow);
        assert_eq!(decision.action, EntryAction::EnterPaperResearch);
        let decision = apply_strategy_health_gate(decision, "insufficient_data")
            .expect("production account health state");
        assert_eq!(decision.action, EntryAction::EnterPaperResearch);

        // Venue economics: a fully costed PumpSwap quote at the exact
        // quote size validates in calibration mode (edge uncalibrated).
        let now = now_ms();
        let (assessment_json, cost, components, validated) =
            assess_pumpswap_intent_quote(
                &batch50_complete_pumpswap_quote(now - 1_000),
                30_000_000, decision.estimated_position_sol,
                None, Some(0.005), true);
        assert!(validated, "complete quote must validate: {assessment_json}");
        let cost = cost.expect("measured round-trip cost");
        let components = components.expect("cost components");

        // Research sizing with production-shaped values, including a
        // calibrated exit-reliability multiplier < 1: the floored
        // research max still funds the exact quote lot, while the
        // allocator cap and a genuinely underfunded max still veto.
        let quote_capacity_sol = 0.03;
        let pre_multiplier_max = 0.25f64.min(1.0).min(quote_capacity_sol);
        assert_eq!(research_max_position_sol(
            pre_multiplier_max, 0.6, None, quote_capacity_sol),
            quote_capacity_sol);
        assert_eq!(research_max_position_sol(
            pre_multiplier_max, 0.6, Some(0.02), quote_capacity_sol), 0.02);
        assert!(research_max_position_sol(
            0.02, 0.6, None, quote_capacity_sol) < quote_capacity_sol);
        let confidence = confidence_sizing(ConfidenceInputs {
            organic_buyers_30s: input.behaviour.organic_buyers_30s,
            unique_buyers_5m: input.behaviour.unique_buyers_5m,
            sell_depth_to_position_ratio:
                input.execution.sell_depth_to_position_ratio,
            sell_quote_age_ms: input.execution.sell_quote_age_ms,
            round_trip_cost_fraction: Some(cost),
        });
        let sized = size_research_only(ResearchSizingInput {
            equity_sol: input.account.equity_sol,
            risk_fraction: confidence_scaled_risk_fraction(
                input.account.risk_fraction.min(0.001),
                confidence.capital_multiplier,
                input.account.equity_sol,
                input.account.stop_distance_fraction,
                components.variable_cost_fraction, components.fixed_cost_sol,
                quote_capacity_sol),
            stop_loss_fraction: input.account.stop_distance_fraction,
            variable_round_trip_cost_fraction:
                components.variable_cost_fraction,
            fixed_round_trip_cost_sol: components.fixed_cost_sol,
            max_position_sol: research_max_position_sol(
                pre_multiplier_max, 0.6, None, quote_capacity_sol),
            minimum_notional_sol: quote_capacity_sol,
        });
        assert!(sized.allowed, "research sizing must fund the quote lot: {:?}", sized.reject);
        assert!((sized.notional_sol - quote_capacity_sol).abs() < 1e-12);

        // Intent eligibility: the exact conjunction the daemon
        // requires before it queues a localnet intent.
        let decision_json =
            "{\"action\":\"EnterPaperResearch\",\"research_mode\":true}";
        assert!(pumpswap_localnet_intent_eligible(
            decision_json, &assessment_json));

        // Paper book leg (library): a candidate that evaluates to an
        // entry opens, closes and reaches a reconciled outcome the
        // learner records. Already wired into the virtual lab; pinned
        // here so the final leg is exercised end to end in one place.
        assert!(pumppilot_engine::paper_execution::
            run_realistic_quote_paper_outcome_smoke());
        assert!(pumppilot_engine::paper_execution::run_lab_smoke());
    }

    #[test]
    fn batch50_pumpswap_localnet_api_preconditions_mirror_the_ledger_api() {
        // Classic SPL mint + zero transfer fees: the API accepts.
        let ok = format!(
            r#"{{"source":"pumpfun_pumpswap_dual_rpc","quote":{},"fee_provenance":{{"base_mint_owner":"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA","provider_a_slot":10,"provider_b_slot":11}}}}"#,
            batch50_complete_pumpswap_payload());
        assert!(pumpswap_localnet_api_preconditions_met(&ok));
        // Batch 51: Token-2022 mint owner with consistent (zero-fee)
        // arithmetic: the API accepts now; Rust must not defer.
        let token2022 = ok.replace(
            "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
            "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb");
        assert!(pumpswap_localnet_api_preconditions_met(&token2022));
        // Batch 51: nonzero transfer fees whose arithmetic is
        // consistent (gross 300000000 - 7 = received 299999993;
        // received - 3 = delivered 299999990): accepted.
        let fee_ok = token2022
            .replace("\"buy_transfer_fee_raw\":0", "\"buy_transfer_fee_raw\":7")
            .replace("\"base_received_raw\":300000000", "\"base_received_raw\":299999993")
            .replace("\"sell_transfer_fee_raw\":0", "\"sell_transfer_fee_raw\":3")
            .replace("\"base_delivered_to_pool_raw\":300000000",
                     "\"base_delivered_to_pool_raw\":299999990");
        assert!(pumpswap_localnet_api_preconditions_met(&fee_ok));
        // A fee that breaks the arithmetic identity: the API 409s.
        let fee = ok.replace(
            "\"buy_transfer_fee_raw\":0", "\"buy_transfer_fee_raw\":7");
        assert!(!pumpswap_localnet_api_preconditions_met(&fee));
        let fee = ok.replace(
            "\"sell_transfer_fee_raw\":0", "\"sell_transfer_fee_raw\":3");
        assert!(!pumpswap_localnet_api_preconditions_met(&fee));
        // Unknown token program owner: fail closed.
        let unknown = ok.replace(
            "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
            "UnknownProgram11111111111111111111111111111");
        assert!(!pumpswap_localnet_api_preconditions_met(&unknown));
        // Missing provenance: fail closed.
        assert!(!pumpswap_localnet_api_preconditions_met("null"));
        assert!(!pumpswap_localnet_api_preconditions_met("{}"));
    }

    #[test]
    fn pumpswap_quote_parser_reads_full_round_trip_payload() {
        let now = 1_766_000_000_000u64;
        let quote =
            parse_pumpswap_round_trip_quote(&pumpswap_quote_fixture(now - 60_000), now).unwrap();
        assert_eq!(quote.quote_input_raw, 100_000_000);
        assert_eq!(quote.buy_base_gross_raw, 1_000_000_000);
        assert_eq!(quote.base_received_raw, 1_000_000_000);
        assert_eq!(quote.sell_quote_gross_raw, 99_500_000);
        assert_eq!(quote.sell_quote_net_raw, 99_470_150);
        assert_eq!(quote.trading_net_pnl_raw, -529_850);
        assert_eq!(quote.trading_net_return_bps, -53);
        assert_eq!(quote.buy_network_fee_raw, Some(5_000));
        assert_eq!(quote.sell_network_fee_raw, Some(5_000));
        // Legacy fixture without cash/rent fields parses as undeclared.
        assert_eq!(quote.cash_requirements_complete, None);
        assert_eq!(quote.buy_rent_deposit_raw, None);
        assert!(!quote.costs_complete);
        assert!(!quote.execution_ready);
        assert_eq!(quote.quote_age_ms, 60_000);
        // A quote without priority/tip evidence must not pass economics,
        // even when its base network fee fields are present.
        let assessment = assess_pumpswap_round_trip_quote_model(
            &quote,
            100_000_000.0,
            Some(0.08),
            Some(0.01),
            false,
        )
        .unwrap();
        assert!(!assessment.paper_model_eligible);
        assert!(assessment.reasons.contains(&"priority_fees_incomplete"));
        assert!(assessment.reasons.contains(&"jito_tips_incomplete"));
        assert!(assessment.reasons.contains(&"execution_costs_incomplete"));
        assert!(assessment.reasons.contains(&"round_trip_cost_unmeasured"));
    }

    #[test]
    fn pumpswap_quote_parser_rejects_incomplete_payloads_and_accepts_quoted_numbers() {
        let now = 1_766_000_000_000u64;
        let missing_field = pumpswap_quote_fixture(now - 60_000)
            .replace(",\"sell_quote_net_raw\":99470150", "");
        assert!(parse_pumpswap_round_trip_quote(&missing_field, now).is_none());
        let missing_costs_flag = pumpswap_quote_fixture(now - 60_000)
            .replace(",\"costs_complete\":false", "");
        assert!(parse_pumpswap_round_trip_quote(&missing_costs_flag, now).is_none());
        // Declared cash/rent fields are parsed through.
        let with_cash = pumpswap_quote_fixture(now - 60_000).replace(
            r#""costs_complete":false"#,
            r#""costs_complete":false,"cash_requirements_complete":false,"buy_rent_deposit_raw":2039280,"sell_rent_deposit_raw":null"#,
        );
        let with_cash = parse_pumpswap_round_trip_quote(&with_cash, now).unwrap();
        assert_eq!(with_cash.cash_requirements_complete, Some(false));
        assert_eq!(with_cash.buy_rent_deposit_raw, Some(2_039_280));
        assert_eq!(with_cash.sell_rent_deposit_raw, None);
        let quoted = pumpswap_quote_fixture(now - 60_000)
            .replace("\"sell_quote_net_raw\":99470150", "\"sell_quote_net_raw\":\"99470150\"")
            .replace("\"trading_net_pnl_raw\":-529850", "\"trading_net_pnl_raw\":\"-529850\"");
        let quote = parse_pumpswap_round_trip_quote(&quoted, now).unwrap();
        assert_eq!(quote.sell_quote_net_raw, 99_470_150);
        assert_eq!(quote.trading_net_pnl_raw, -529_850);
    }
}

fn observation_cycle_limit(minutes: u64, interval_seconds: u64) -> Result<u64, String> {
    if minutes > 4 { return Err("observation_minutes_must_be_0_to_4".into()); }
    if !(5..=300).contains(&interval_seconds) {
        return Err("reconcile_interval_must_be_5_to_300_seconds".into());
    }
    if minutes == 0 { return Ok(0); }
    Ok((minutes * 60 / interval_seconds).max(1))
}

#[cfg(test)]
mod bounded_shutdown_tests {
    use super::observation_cycle_limit;

    #[test]
    fn zero_minutes_preserves_unbounded_local_mode() {
        assert_eq!(observation_cycle_limit(0, 30).unwrap(), 0);
    }

    #[test]
    fn bounded_windows_map_to_expected_cycle_counts() {
        assert_eq!(observation_cycle_limit(1, 30).unwrap(), 2);
        assert_eq!(observation_cycle_limit(2, 30).unwrap(), 4);
        assert_eq!(observation_cycle_limit(4, 30).unwrap(), 8);
    }

    #[test]
    fn invalid_duration_and_interval_fail_closed() {
        assert!(observation_cycle_limit(5, 30).is_err());
        assert!(observation_cycle_limit(2, 4).is_err());
        assert!(observation_cycle_limit(2, 301).is_err());
    }
}


/// Optional env var: absent is `None`; present but non-UTF-8 fails closed
/// instead of silently falling back to a default.
fn optional_env(name: &str) -> Result<Option<String>, String> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(format!("invalid_{}", name.to_ascii_lowercase())),
    }
}


/// Minimum spacing between wakeup-driven sync passes in the daemon.
///
/// The collector emits an advisory UDP wakeup after each committed candidate
/// batch (discovery loop) and after committed confirmed TradeEvents (per
/// decoded transaction), so emission can burst far above the rate at which a
/// sync pass (candidate preselection plus, when enabled, the TradeEvent
/// keyset sync over the internal API/Postgres) should run. This throttle is
/// the anti-storm bound on that work: at the 1000 ms default the daemon runs
/// at most one wakeup-driven pass per second, exactly as before this knob
/// existed. Lowering it (e.g. 100-250 ms) shortens collector->daemon sync
/// latency when wakeups are enabled, at the cost of proportionally more
/// daemon cycles and internal API/Postgres load; it does not add RPC calls
/// by itself, but each extra pass can fetch candidate/strategy-input
/// evidence. The 100 ms floor caps wakeup-driven passes at 10/s so a
/// misconfiguration cannot turn the wakeup socket into a busy loop.
/// Invalid values fail closed at startup.
fn parse_wakeup_throttle_ms(raw: Option<&str>) -> Result<Duration, String> {
    let millis: u64 = match raw {
        None => 1_000,
        Some(value) => value.trim().parse()
            .map_err(|_| "invalid_paper_runtime_wakeup_throttle_ms".to_string())?,
    };
    if !(100..=60_000).contains(&millis) {
        return Err("paper_runtime_wakeup_throttle_ms_must_be_100_to_60000".into());
    }
    Ok(Duration::from_millis(millis))
}

/// Calibration status refresh cadence. The refresh is one internal API call
/// (GET /internal/v1/runtime/calibration) checked only inside the
/// maintenance cycle, so the effective granularity is the maintenance
/// interval; lowering this below that interval has no effect. The 60 s
/// default is unchanged. The 15 s floor bounds API/Postgres load from this
/// endpoint even if the maintenance interval is also lowered.
fn parse_calibration_refresh_seconds(raw: Option<&str>) -> Result<Duration, String> {
    let seconds: u64 = match raw {
        None => 60,
        Some(value) => value.trim().parse()
            .map_err(|_| "invalid_paper_calibration_refresh_seconds".to_string())?,
    };
    if !(15..=3_600).contains(&seconds) {
        return Err("paper_calibration_refresh_seconds_must_be_15_to_3600".into());
    }
    Ok(Duration::from_secs(seconds))
}

#[cfg(test)]
mod collector_daemon_latency_tests {
    use super::{parse_calibration_refresh_seconds, parse_wakeup_throttle_ms};
    use std::time::Duration;

    #[test]
    fn wakeup_throttle_defaults_to_previous_hardcoded_one_second() {
        assert_eq!(parse_wakeup_throttle_ms(None).unwrap(), Duration::from_secs(1));
        assert_eq!(parse_wakeup_throttle_ms(Some("1000")).unwrap(), Duration::from_millis(1_000));
        assert_eq!(parse_wakeup_throttle_ms(Some(" 250 ")).unwrap(), Duration::from_millis(250));
        assert_eq!(parse_wakeup_throttle_ms(Some("100")).unwrap(), Duration::from_millis(100));
        assert_eq!(parse_wakeup_throttle_ms(Some("60000")).unwrap(), Duration::from_secs(60));
    }

    #[test]
    fn wakeup_throttle_invalid_values_fail_closed() {
        for raw in ["0", "99", "60001", "-250", "1.5", "fast", ""] {
            assert!(parse_wakeup_throttle_ms(Some(raw)).is_err(), "raw={raw}");
        }
    }

    #[test]
    fn calibration_refresh_defaults_to_previous_hardcoded_sixty_seconds() {
        assert_eq!(parse_calibration_refresh_seconds(None).unwrap(), Duration::from_secs(60));
        assert_eq!(parse_calibration_refresh_seconds(Some("15")).unwrap(), Duration::from_secs(15));
        assert_eq!(parse_calibration_refresh_seconds(Some("3600")).unwrap(), Duration::from_secs(3_600));
    }

    #[test]
    fn calibration_refresh_invalid_values_fail_closed() {
        for raw in ["0", "14", "3601", "-60", "1.5", "often", ""] {
            assert!(parse_calibration_refresh_seconds(Some(raw)).is_err(), "raw={raw}");
        }
    }
}


fn classify_runtime_wakeup(payload: &[u8]) -> (bool, bool) {
    (
        payload == b"candidate_queue_committed",
        payload == b"confirmed_trade_events_committed",
    )
}

/// Coalesced wakeup state. Datagrams arriving inside the throttle window
/// used to be consumed and discarded, so the last event of a burst could
/// wait for the 15 s maintenance cycle. Pending flags retain that work
/// until the next permitted wakeup pass; durable Postgres/API remains
/// authoritative and the throttle bound is unchanged.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WakeupPending {
    candidate: bool,
    trade_event: bool,
}

impl WakeupPending {
    fn record(&mut self, candidate: bool, trade_event: bool) {
        self.candidate |= candidate;
        self.trade_event |= trade_event;
    }

    fn any(&self) -> bool {
        self.candidate || self.trade_event
    }

    fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}


fn load_candidate_wakeup_socket() -> Result<Option<UdpSocket>, String> {
    let raw = env::var("PAPER_RUNTIME_WAKEUP_ENABLED")
        .unwrap_or_else(|_| "false".into()).trim().to_ascii_lowercase();
    if !matches!(raw.as_str(), "true" | "false" | "1" | "0") {
        return Err("paper_runtime_wakeup_enabled_invalid".into());
    }
    if !matches!(raw.as_str(), "true" | "1") { return Ok(None); }
    let bind = env::var("PAPER_RUNTIME_WAKEUP_BIND").unwrap_or_else(|_| "0.0.0.0:8091".into());
    let socket = UdpSocket::bind(&bind)
        .map_err(|error| format!("paper_runtime_wakeup_bind_failed:{error}"))?;
    Ok(Some(socket))
}


fn trade_event_array_objects(array: &str) -> Result<Vec<&str>, String> {
    let trimmed = array.trim();
    let inner = trimmed.strip_prefix('[').and_then(|v| v.strip_suffix(']'))
        .ok_or("trade_event_array_invalid")?;
    let bytes = inner.as_bytes();
    let mut index = 0usize;
    let mut objects = Vec::new();
    while index < bytes.len() {
        match bytes[index] {
            b' ' | b'\n' | b'\r' | b'\t' | b',' => index += 1,
            b'{' => {
                let start = index;
                let mut depth = 0usize;
                let mut in_string = false;
                let mut escaped = false;
                while index < bytes.len() {
                    let byte = bytes[index];
                    if in_string {
                        if escaped { escaped = false; }
                        else if byte == b'\\' { escaped = true; }
                        else if byte == b'"' { in_string = false; }
                    } else {
                        match byte {
                            b'"' => in_string = true,
                            b'{' => depth += 1,
                            b'}' => {
                                depth -= 1;
                                if depth == 0 {
                                    index += 1;
                                    objects.push(&inner[start..index]);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    index += 1;
                }
                if depth != 0 || in_string { return Err("trade_event_object_malformed".into()); }
            }
            _ => return Err("trade_event_array_item_invalid".into()),
        }
    }
    Ok(objects)
}

fn trade_event_field<'a>(object: &'a str, key: &str) -> Result<&'a str, String> {
    json_field(object, key).ok_or_else(|| format!("trade_event_missing_{key}"))
}

fn trade_event_u64(object: &str, key: &str) -> Result<u64, String> {
    trade_event_field(object, key)?.parse::<u64>()
        .map_err(|_| format!("trade_event_invalid_{key}"))
}

fn decode_base58_fixed<const N: usize>(value: &str) -> Result<[u8; N], String> {
    const ALPHABET: &[u8] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    if value.is_empty() || value.len() > N.saturating_mul(2) {
        return Err("trade_event_base58_length_invalid".into());
    }
    let leading_zeroes = value.bytes().take_while(|byte| *byte == b'1').count();
    if leading_zeroes > N { return Err("trade_event_base58_overflow".into()); }
    let mut little = [0u8; N];
    for byte in value.bytes().skip(leading_zeroes) {
        let digit = ALPHABET.iter().position(|candidate| *candidate == byte)
            .ok_or("trade_event_invalid_base58")? as u32;
        let mut carry = digit;
        for out in little.iter_mut() {
            carry += (*out as u32) * 58;
            *out = (carry & 0xff) as u8;
            carry >>= 8;
        }
        if carry != 0 { return Err("trade_event_base58_overflow".into()); }
    }
    let significant = little.iter().rposition(|byte| *byte != 0)
        .map(|index| index + 1).unwrap_or(0);
    if leading_zeroes + significant != N {
        return Err("trade_event_base58_decoded_length_invalid".into());
    }
    let mut out = [0u8; N];
    for (index, byte) in little.iter().take(significant).enumerate() {
        out[N - 1 - index] = *byte;
    }
    Ok(out)
}

fn decode_base58_pubkey(value: &str) -> Result<[u8; 32], String> {
    decode_base58_fixed::<32>(value)
}

fn decode_confirmed_trade_event(object: &str) -> Result<CurveEvent, String> {
    // When the collector has an authoritative coverage row for this slot,
    // incomplete/disagreeing block evidence blocks ingestion and leaves the
    // source cursor unchanged so the slot-coverage worker can retry/resync.
    if json_field(object, "slot_coverage_complete") == Some("false") {
        return Err("trade_event_slot_coverage_incomplete".into());
    }
    if trade_event_u64(object, "provider_count")? != 2 {
        return Err("trade_event_provider_quorum_missing".into());
    }
    let mint = decode_base58_pubkey(trade_event_field(object, "mint")?)?;
    let user = decode_base58_pubkey(trade_event_field(object, "user_wallet")?)?;
    let fee_recipient = decode_base58_pubkey(trade_event_field(object, "fee_recipient")?)?;
    let creator = decode_base58_pubkey(trade_event_field(object, "creator")?)?;
    let is_buy = match trade_event_field(object, "is_buy")? {
        "true" => true, "false" => false, _ => return Err("trade_event_invalid_is_buy".into()),
    };
    let timestamp = trade_event_field(object, "event_timestamp")?.parse::<i64>()
        .map_err(|_| "trade_event_invalid_timestamp")?;
    let quote_mint = match trade_event_field(object, "quote_mint")? {
        "null" => None,
        value if !value.is_empty() => Some(value.to_string()),
        _ => return Err("trade_event_invalid_quote_mint".into()),
    };
    let event = PumpTradeEvent {
        mint,
        sol_amount: trade_event_u64(object, "sol_amount")?,
        token_amount: trade_event_u64(object, "token_amount")?,
        is_buy,
        user,
        timestamp,
        virtual_sol_reserves: trade_event_u64(object, "virtual_sol_reserves")?,
        virtual_token_reserves: trade_event_u64(object, "virtual_token_reserves")?,
        real_sol_reserves: trade_event_u64(object, "real_sol_reserves")?,
        real_token_reserves: trade_event_u64(object, "real_token_reserves")?,
        fee_recipient,
        fee_basis_points: trade_event_u64(object, "fee_basis_points")?,
        fee: trade_event_u64(object, "fee")?,
        creator,
        creator_fee_basis_points: trade_event_u64(object, "creator_fee_basis_points")?,
        creator_fee: trade_event_u64(object, "creator_fee")?,
        opaque_tail: Vec::new(),
    };
    let signature = trade_event_field(object, "signature")?;
    let _signature_bytes = decode_base58_fixed::<64>(signature)?;
    Ok(CurveEvent {
        signature: signature.to_string(),
        slot: trade_event_u64(object, "slot")?,
        transaction_index: Some(trade_event_u64(object, "transaction_index")?),
        event_index: u32::try_from(trade_event_u64(object, "event_index")?)
            .map_err(|_| "trade_event_index_overflow")?,
        provider_agreement_count: 2,
        confirmed: true,
        quote_mint,
        event,
    })
}

fn trade_event_cursor(event: &CurveEvent) -> (u64, u64, u32) {
    (event.slot, event.transaction_index.unwrap_or(0), event.event_index)
}

fn restore_trade_event_mirror_state(
    client: &PaperLedgerClient, runtime_id: &str, mirror: &mut CurveMirror,
) -> Result<Option<(u64, u64, u32)>, String> {
    let mut after_mint: Option<String> = None;
    let mut snapshot_meta: Option<(Option<(u64, u64, u32)>, usize, u64, u64, (u64, u64, u32))> = None;
    let mut restored = 0usize;
    loop {
        let body = client.trade_event_mirror_state_page(
            runtime_id, after_mint.as_deref(), 500,
        ).map_err(|error| format!("trade_event_mirror_snapshot_read_failed:{error}"))?;
        if json_field(&body, "status") != Some("ok") {
            return Err("trade_event_mirror_snapshot_degraded".into());
        }
        let raw_cursor = json_raw_value(&body, "ingest_cursor")
            .ok_or("trade_event_mirror_snapshot_missing_ingest_cursor")?;
        let cursor = if raw_cursor.trim() == "null" {
            None
        } else {
            Some((
                trade_event_u64(raw_cursor, "slot")?,
                trade_event_u64(raw_cursor, "transaction_index")?,
                u32::try_from(trade_event_u64(raw_cursor, "event_index")?)
                    .map_err(|_| "trade_event_mirror_snapshot_cursor_overflow")?,
            ))
        };
        let checkpoint = json_raw_value(&body, "checkpoint")
            .ok_or("trade_event_mirror_snapshot_missing_checkpoint")?;
        let checkpoint_version = trade_event_u64(checkpoint, "version")?;
        let snapshot_generation = trade_event_u64(checkpoint, "snapshot_generation")?;
        let invalidated = json_raw_value(checkpoint, "invalidated")
            .map(|value| value.trim() == "true").unwrap_or(true);
        let safe_prefix_valid = json_raw_value(checkpoint, "safe_prefix_valid")
            .map(|value| value.trim() == "true").unwrap_or(false);
        let consumer_authorized = json_raw_value(checkpoint, "consumer_authorized")
            .map(|value| value.trim() == "true").unwrap_or(false);
        if checkpoint_version != 1 || invalidated || !safe_prefix_valid {
            return Err("trade_event_mirror_checkpoint_not_verified".into());
        }
        if !consumer_authorized {
            return Err("trade_event_mirror_epoch_research_only".into());
        }
        let safe_prefix_raw = json_raw_value(checkpoint, "safe_prefix")
            .ok_or("trade_event_mirror_checkpoint_missing_safe_prefix")?;
        let safe_prefix = (
            trade_event_u64(safe_prefix_raw, "slot")?,
            trade_event_u64(safe_prefix_raw, "transaction_index")?,
            u32::try_from(trade_event_u64(safe_prefix_raw, "event_index")?)
                .map_err(|_| "trade_event_mirror_checkpoint_safe_prefix_overflow")?,
        );
        if cursor.map(|value| safe_prefix < value).unwrap_or(false) {
            return Err("trade_event_mirror_checkpoint_cursor_beyond_safe_prefix".into());
        }
        let state_count = usize::try_from(trade_event_u64(&body, "state_count")?)
            .map_err(|_| "trade_event_mirror_snapshot_count_overflow")?;
        if state_count > pumppilot_engine::curve_mirror::MAX_CURVES {
            return Err("trade_event_mirror_snapshot_exceeds_capacity".into());
        }
        match snapshot_meta {
            Some((expected_cursor, expected_count, expected_version, expected_generation, expected_safe_prefix))
                if expected_cursor != cursor || expected_count != state_count
                    || expected_version != checkpoint_version
                    || expected_generation != snapshot_generation
                    || expected_safe_prefix != safe_prefix =>
            {
                return Err("trade_event_mirror_snapshot_changed_during_restore".into());
            }
            None => snapshot_meta = Some((
                cursor, state_count, checkpoint_version, snapshot_generation, safe_prefix,
            )),
            _ => {}
        }
        let array = json_raw_value(&body, "events")
            .ok_or("trade_event_mirror_snapshot_missing_events")?;
        let objects = trade_event_array_objects(array)?;
        if objects.is_empty() { break; }
        for object in &objects {
            let mint = trade_event_field(object, "mint")?.to_string();
            if after_mint.as_ref().map(|previous| mint.as_str() <= previous.as_str()).unwrap_or(false) {
                return Err("trade_event_mirror_snapshot_mint_order_regression".into());
            }
            let event = decode_confirmed_trade_event(object)?;
            mirror.apply(event).map_err(|error| format!(
                "curve_mirror_snapshot_apply_failed:{error:?}"
            ))?;
            after_mint = Some(mint);
            restored += 1;
        }
        if objects.len() < 500 { break; }
    }
    let (cursor, expected_count, expected_version, expected_generation, expected_safe_prefix) = snapshot_meta
        .ok_or("trade_event_mirror_snapshot_missing_metadata")?;
    // Fence the final page boundary: a writer may append/update/prune after a
    // short final page, so every page agreeing is not sufficient by itself.
    let final_body = client.trade_event_mirror_state_page(
        runtime_id, after_mint.as_deref(), 1,
    ).map_err(|error| format!("trade_event_mirror_snapshot_final_fence_failed:{error}"))?;
    if json_field(&final_body, "status") != Some("ok") {
        return Err("trade_event_mirror_snapshot_final_fence_degraded".into());
    }
    let final_rows = json_raw_value(&final_body, "events")
        .ok_or("trade_event_mirror_snapshot_final_fence_missing_events")?;
    if !trade_event_array_objects(final_rows)?.is_empty() {
        return Err("trade_event_mirror_snapshot_changed_during_restore".into());
    }
    let final_cursor_raw = json_raw_value(&final_body, "ingest_cursor")
        .ok_or("trade_event_mirror_snapshot_final_fence_missing_cursor")?;
    let final_cursor = if final_cursor_raw.trim() == "null" {
        None
    } else {
        Some((
            trade_event_u64(final_cursor_raw, "slot")?,
            trade_event_u64(final_cursor_raw, "transaction_index")?,
            u32::try_from(trade_event_u64(final_cursor_raw, "event_index")?)
                .map_err(|_| "trade_event_mirror_snapshot_final_cursor_overflow")?,
        ))
    };
    let final_checkpoint = json_raw_value(&final_body, "checkpoint")
        .ok_or("trade_event_mirror_snapshot_final_fence_missing_checkpoint")?;
    let final_version = trade_event_u64(final_checkpoint, "version")?;
    let final_generation = trade_event_u64(final_checkpoint, "snapshot_generation")?;
    let final_safe_raw = json_raw_value(final_checkpoint, "safe_prefix")
        .ok_or("trade_event_mirror_snapshot_final_fence_missing_safe_prefix")?;
    let final_safe_prefix = (
        trade_event_u64(final_safe_raw, "slot")?,
        trade_event_u64(final_safe_raw, "transaction_index")?,
        u32::try_from(trade_event_u64(final_safe_raw, "event_index")?)
            .map_err(|_| "trade_event_mirror_snapshot_final_safe_prefix_overflow")?,
    );
    let final_count = usize::try_from(trade_event_u64(&final_body, "state_count")?)
        .map_err(|_| "trade_event_mirror_snapshot_final_count_overflow")?;
    if final_cursor != cursor || final_count != expected_count
        || final_version != expected_version || final_generation != expected_generation
        || final_safe_prefix != expected_safe_prefix
        || json_raw_value(final_checkpoint, "invalidated")
            .map(|value| value.trim() == "true").unwrap_or(true)
        || !json_raw_value(final_checkpoint, "safe_prefix_valid")
            .map(|value| value.trim() == "true").unwrap_or(false) {
        return Err("trade_event_mirror_snapshot_changed_during_restore".into());
    }
    if restored != expected_count || mirror.len() != expected_count {
        return Err("trade_event_mirror_snapshot_count_mismatch".into());
    }
    if (expected_count == 0) != cursor.is_none() {
        return Err("trade_event_mirror_snapshot_cursor_state_mismatch".into());
    }
    Ok(cursor)
}

fn build_curve_mirror_observation_if_valid(
    valid: bool, mint: &str, mirror: &CurveMirror,
    cursor: Option<(u64, u64, u32)>, recorded_at_ms: u64,
) -> Option<CurveMirrorObservation> {
    if !valid { return None; }
    build_curve_mirror_observation(mint, mirror, cursor, recorded_at_ms)
}

fn build_curve_mirror_observation(
    mint: &str, mirror: &CurveMirror, cursor: Option<(u64, u64, u32)>, recorded_at_ms: u64,
) -> Option<CurveMirrorObservation> {
    let mint_bytes = decode_base58_pubkey(mint).ok()?;
    let state = mirror.get(&mint_bytes)?;
    let current_feed_slot = cursor.map(|value| value.0);
    let age_slots = current_feed_slot.and_then(|slot| slot.checked_sub(state.slot));
    Some(CurveMirrorObservation {
        source: "confirmed_dual_provider_trade_event_journal".into(),
        mint: mint.to_string(),
        signature: state.signature.clone(),
        slot: state.slot,
        transaction_index: state.transaction_index,
        event_index: state.event_index,
        current_feed_slot,
        age_slots,
        provider_agreement_count: 2,
        confirmed: true,
        virtual_sol_reserves: state.virtual_sol_reserves,
        virtual_token_reserves: state.virtual_token_reserves,
        real_sol_reserves: state.real_sol_reserves,
        real_token_reserves: state.real_token_reserves,
        fee_basis_points: state.fee_basis_points,
        creator_fee_basis_points: state.creator_fee_basis_points,
        observed_events: state.observed_events,
        recorded_at_ms,
        execution_ready: false,
        indicative_only: true,
    })
}

fn curve_mirror_round_trip_json(
    valid: bool, mint: &str, mirror: &CurveMirror,
    cursor: Option<(u64, u64, u32)>, input_lamports: u64,
) -> String {
    if !valid { return "null".into(); }
    let Ok(mint_bytes) = decode_base58_pubkey(mint) else { return "null".into(); };
    let Some(state) = mirror.get(&mint_bytes) else { return "null".into(); };
    let Some(current_feed_slot) = cursor.map(|value| value.0) else { return "null".into(); };
    let age_slots = match current_feed_slot.checked_sub(state.slot) {
        Some(age) => age,
        None => return r#"{"status":"slot_order_invalid","execution_ready":false,"indicative_only":true}"#.into(),
    };
    let quote = match mirror.indicative_round_trip_at_slot(
        &mint_bytes, input_lamports, current_feed_slot, 32,
    ) {
        Ok(quote) => quote,
        Err(pumppilot_engine::curve_mirror::MirrorError::StaleState) => {
            return format!(
                r#"{{"status":"stale","slot":{},"current_feed_slot":{},"age_slots":{},"execution_ready":false,"indicative_only":true}}"#,
                state.slot, current_feed_slot, age_slots
            );
        }
        Err(pumppilot_engine::curve_mirror::MirrorError::StateFromFuture) => {
            return r#"{"status":"slot_order_invalid","execution_ready":false,"indicative_only":true}"#.into();
        }
        Err(_) => {
            return r#"{"status":"unavailable","execution_ready":false,"indicative_only":true}"#.into();
        }
    };
    format!(
        "{{\"status\":\"indicative\",\"source\":\"confirmed_dual_provider_curve_mirror\",\"mint\":\"{}\",\"signature\":\"{}\",\"slot\":{},\"current_feed_slot\":{},\"age_slots\":{},\"input_lamports\":{},\"tokens_out_raw\":{},\"gross_sell_lamports\":{},\"net_sell_lamports\":{},\"buy_fee_lamports\":{},\"sell_fee_lamports\":{},\"observed_fee_cost_bps\":{},\"fee_basis_points\":{},\"creator_fee_basis_points\":{},\"block0_fee_complete\":false,\"token_transfer_fee_complete\":false,\"network_costs_complete\":false,\"cash_requirements_complete\":false,\"simulation_complete\":false,\"execution_ready\":false,\"indicative_only\":true}}",
        mint, state.signature, state.slot, current_feed_slot, age_slots, quote.input_lamports,
        quote.tokens_out_raw, quote.gross_sell_lamports, quote.net_sell_lamports,
        quote.buy_fee_lamports, quote.sell_fee_lamports, quote.round_trip_cost_bps,
        state.fee_basis_points, state.creator_fee_basis_points
    )
}

fn curve_mirror_observation_json(observation: Option<&CurveMirrorObservation>) -> String {
    let Some(value) = observation else { return "null".into(); };
    format!(
        "{{\"source\":\"{}\",\"mint\":\"{}\",\"signature\":\"{}\",\"slot\":{},\"transaction_index\":{},\"event_index\":{},\"current_feed_slot\":{},\"age_slots\":{},\"provider_agreement_count\":{},\"confirmed\":{},\"virtual_sol_reserves\":{},\"virtual_token_reserves\":{},\"real_sol_reserves\":{},\"real_token_reserves\":{},\"fee_basis_points\":{},\"creator_fee_basis_points\":{},\"observed_events\":{},\"recorded_at_ms\":{},\"execution_ready\":false,\"indicative_only\":true}}",
        value.source, value.mint, value.signature, value.slot, value.transaction_index,
        value.event_index,
        value.current_feed_slot.map(|slot| slot.to_string()).unwrap_or_else(|| "null".into()),
        value.age_slots.map(|age| age.to_string()).unwrap_or_else(|| "null".into()),
        value.provider_agreement_count, value.confirmed,
        value.virtual_sol_reserves, value.virtual_token_reserves,
        value.real_sol_reserves, value.real_token_reserves,
        value.fee_basis_points, value.creator_fee_basis_points,
        value.observed_events, value.recorded_at_ms,
    )
}

fn elapsed_us(started: Instant) -> u64 {
    started.elapsed().as_micros().min(u64::MAX as u128) as u64
}

fn record_latency_us(latency: &PipelineLatency, stage: LatencyStage, elapsed_us: u64) {
    latency.record(stage, elapsed_us.saturating_mul(1_000));
}

fn curve_mirror_page_latency_log_line(
    events: usize,
    curves: usize,
    cursor_slot: u64,
    feed_fetch_us: u64,
    event_decode_us: u64,
    mirror_apply_us: u64,
    journal_persist_us: u64,
    page_total_us: u64,
    blocking_gap: bool,
    persist_status: &str,
    page_outcome: &str,
    failure_stage: &str,
    rollback: bool,
) -> String {
    // Fixed-schema JSON, assembled without a format string.
    let mut line = String::from("{\"service\":\"pumppilot-paper-runtime\",\"event\":\"curve_mirror_page_latency\",\"observability_only\":true,\"execution_ready\":false");
    line.push_str(",\"events\":");
    line.push_str(&events.to_string());
    line.push_str(",\"curves\":");
    line.push_str(&curves.to_string());
    line.push_str(",\"cursor_slot\":");
    line.push_str(&cursor_slot.to_string());
    line.push_str(",\"feed_fetch_us\":");
    line.push_str(&feed_fetch_us.to_string());
    line.push_str(",\"event_decode_us\":");
    line.push_str(&event_decode_us.to_string());
    line.push_str(",\"mirror_apply_us\":");
    line.push_str(&mirror_apply_us.to_string());
    line.push_str(",\"journal_persist_request_us\":");
    line.push_str(&journal_persist_us.to_string());
    line.push_str(",\"page_total_us\":");
    line.push_str(&page_total_us.to_string());
    line.push_str(",\"blocking_gap\":");
    line.push_str(if blocking_gap { "true" } else { "false" });
    line.push_str(",\"persist_status\":\"");
    line.push_str(persist_status);
    line.push_str("\",\"page_outcome\":\"");
    line.push_str(page_outcome);
    line.push_str("\",\"failure_stage\":\"");
    line.push_str(failure_stage);
    line.push_str("\",\"rollback\":");
    line.push_str(if rollback { "true" } else { "false" });
    line.push('}');
    line
}

fn emit_curve_mirror_page_latency(
    latency: &PipelineLatency,
    page_started: Instant,
    events: usize,
    mirror: &CurveMirror,
    cursor_slot: u64,
    feed_fetch_us: u64,
    event_decode_us: u64,
    mirror_apply_us: u64,
    journal_persist_us: u64,
    blocking_gap: bool,
    persist_status: &str,
    page_outcome: &str,
    failure_stage: &str,
    rollback: bool,
) {
    let page_total_us = elapsed_us(page_started);
    record_latency_us(latency, LatencyStage::MirrorFeedPage, page_total_us);
    println!("{}", curve_mirror_page_latency_log_line(
        events, mirror.len(), cursor_slot, feed_fetch_us, event_decode_us,
        mirror_apply_us, journal_persist_us, page_total_us, blocking_gap,
        persist_status, page_outcome, failure_stage, rollback,
    ));
}

fn sync_confirmed_trade_events(
    client: &PaperLedgerClient, runtime_id: &str, mirror: &mut CurveMirror,
    mut cursor: Option<(u64, u64, u32)>, latency: &PipelineLatency,
) -> Result<(Option<(u64, u64, u32)>, usize, bool), String> {
    let mut total = 0usize;
    let mut pages = 0usize;
    const MAX_PAGES_PER_CYCLE: usize = 4;
    loop {
        let page_started = Instant::now();
        let cursor_slot = cursor.map(|key| key.0).unwrap_or(0);
        let fetch_started = Instant::now();
        let body_result = client.confirmed_trade_events(cursor, 50);
        let feed_fetch_us = elapsed_us(fetch_started);
        record_latency_us(latency, LatencyStage::MirrorFeedFetch, feed_fetch_us);
        let body = match body_result {
            Ok(body) => body,
            Err(error) => {
                emit_curve_mirror_page_latency(
                    latency, page_started, 0, mirror, cursor_slot, feed_fetch_us,
                    0, 0, 0, false, "not_attempted", "failed", "feed_fetch", false,
                );
                return Err(format!("confirmed_trade_event_fetch_failed:{error}"));
            }
        };
        if json_field(&body, "status") != Some("ok")
            || json_field(&body, "execution_authorized") != Some("false") {
            emit_curve_mirror_page_latency(
                latency, page_started, 0, mirror, cursor_slot, feed_fetch_us,
                0, 0, 0, false, "not_attempted", "failed", "feed_validation", false,
            );
            return Err("confirmed_trade_event_feed_degraded_or_authorized".into());
        }
        let decode_started = Instant::now();
        let array = match json_raw_value(&body, "events") {
            Some(array) => array,
            None => {
                let event_decode_us = elapsed_us(decode_started);
                record_latency_us(latency, LatencyStage::MirrorEventDecode, event_decode_us);
                emit_curve_mirror_page_latency(
                    latency, page_started, 0, mirror, cursor_slot, feed_fetch_us,
                    event_decode_us, 0, 0, false, "not_attempted", "failed",
                    "feed_envelope", false,
                );
                return Err("trade_event_feed_missing_events".into());
            }
        };
        let objects = match trade_event_array_objects(array) {
            Ok(objects) => objects,
            Err(error) => {
                let event_decode_us = elapsed_us(decode_started);
                record_latency_us(latency, LatencyStage::MirrorEventDecode, event_decode_us);
                emit_curve_mirror_page_latency(
                    latency, page_started, 0, mirror, cursor_slot, feed_fetch_us,
                    event_decode_us, 0, 0, false, "not_attempted", "failed",
                    "event_decode", false,
                );
                return Err(error);
            }
        };
        let blocking_gap = json_raw_value(&body, "blocking_gap")
            .map(|value| value.trim() != "null").unwrap_or(false);
        if objects.is_empty() {
            let event_decode_us = elapsed_us(decode_started);
            record_latency_us(latency, LatencyStage::MirrorEventDecode, event_decode_us);
            let outcome = if blocking_gap { "blocking_gap" } else { "empty" };
            emit_curve_mirror_page_latency(
                latency, page_started, 0, mirror, cursor_slot, feed_fetch_us,
                event_decode_us, 0, 0, blocking_gap, "not_attempted", outcome,
                "none", false,
            );
            if blocking_gap { return Ok((cursor, total, true)); }
            break;
        }
        let mut decoded = Vec::with_capacity(objects.len());
        let mut last = cursor;
        for object in &objects {
            let event = match decode_confirmed_trade_event(object) {
                Ok(event) => event,
                Err(error) => {
                    let event_decode_us = elapsed_us(decode_started);
                    record_latency_us(latency, LatencyStage::MirrorEventDecode, event_decode_us);
                    emit_curve_mirror_page_latency(
                        latency, page_started, objects.len(), mirror, cursor_slot,
                        feed_fetch_us, event_decode_us, 0, 0, blocking_gap,
                        "not_attempted", "failed", "event_decode", false,
                    );
                    return Err(error);
                }
            };
            let key = trade_event_cursor(&event);
            if last.map(|old| key <= old).unwrap_or(false) {
                let event_decode_us = elapsed_us(decode_started);
                record_latency_us(latency, LatencyStage::MirrorEventDecode, event_decode_us);
                emit_curve_mirror_page_latency(
                    latency, page_started, objects.len(), mirror, cursor_slot,
                    feed_fetch_us, event_decode_us, 0, 0, blocking_gap,
                    "not_attempted", "failed", "cursor_order", false,
                );
                return Err("trade_event_feed_order_regression".into());
            }
            last = Some(key);
            decoded.push(event);
        }
        let event_decode_us = elapsed_us(decode_started);
        record_latency_us(latency, LatencyStage::MirrorEventDecode, event_decode_us);
        let end = match last {
            Some(end) => end,
            None => {
                emit_curve_mirror_page_latency(
                    latency, page_started, objects.len(), mirror, cursor_slot,
                    feed_fetch_us, event_decode_us, 0, 0, blocking_gap,
                    "not_attempted", "failed", "cursor_missing", false,
                );
                return Err("trade_event_feed_cursor_missing".into());
            }
        };
        // Apply with a bounded undo log. Journal failure rolls the mirror back
        // before the failure trace is emitted; the cursor is never advanced.
        let apply_started = Instant::now();
        let apply_result = mirror.apply_batch_transactional(&decoded);
        let mirror_apply_us = elapsed_us(apply_started);
        record_latency_us(latency, LatencyStage::MirrorUpdate, mirror_apply_us);
        let (_applied, undo) = match apply_result {
            Ok(applied) => applied,
            Err(error) => {
                emit_curve_mirror_page_latency(
                    latency, page_started, objects.len(), mirror, cursor_slot,
                    feed_fetch_us, event_decode_us, mirror_apply_us, 0,
                    blocking_gap, "not_attempted", "failed", "mirror_apply", false,
                );
                return Err(format!("curve_mirror_apply_failed:{error:?}"));
            }
        };
        let persist_started = Instant::now();
        let persist_result = client.persist_trade_event_batch(runtime_id, array, end);
        let journal_persist_us = elapsed_us(persist_started);
        record_latency_us(latency, LatencyStage::MirrorJournalPersist, journal_persist_us);
        if let Err(error) = persist_result {
            mirror.rollback_batch(undo);
            emit_curve_mirror_page_latency(
                latency, page_started, objects.len(), mirror, cursor_slot,
                feed_fetch_us, event_decode_us, mirror_apply_us, journal_persist_us,
                blocking_gap, "failed", "failed", "journal_persist", true,
            );
            return Err(format!("trade_event_journal_persist_failed:{error}"));
        }
        drop(undo);
        emit_curve_mirror_page_latency(
            latency, page_started, objects.len(), mirror, end.0,
            feed_fetch_us, event_decode_us, mirror_apply_us, journal_persist_us,
            blocking_gap, "committed", "committed", "none", false,
        );
        cursor = Some(end);
        total += objects.len();
        pages += 1;
        if blocking_gap { return Ok((cursor, total, true)); }
        if objects.len() < 50 || pages >= MAX_PAGES_PER_CYCLE { break; }
    }
    Ok((cursor, total, false))
}

fn run() -> Result<(), String> {
    // Liveness from process start: a long restore ages this file
    // past the healthcheck bound only if it truly hangs.
    touch_runtime_heartbeat_file();
    let base_url = required("PUMPPILOT_INTERNAL_API_URL")?;
    let secret = required("PUMPPILOT_INTERNAL_PAPER_SECRET")?;
    let account_id = required("PAPER_ACCOUNT_ID")?;
    let interval: u64 = env::var("PAPER_RECONCILE_INTERVAL_SECONDS")
        .unwrap_or_else(|_| "15".into()).parse().map_err(|_| "invalid_reconcile_interval")?;
    if !(5..=300).contains(&interval) { return Err("reconcile_interval_must_be_5_to_300_seconds".into()); }
    // Collector->daemon sync latency knobs. Defaults preserve the previous
    // hardcoded behavior (1 s wakeup throttle, 60 s calibration refresh);
    // invalid values fail closed before any socket or cycle starts.
    let wakeup_throttle = parse_wakeup_throttle_ms(
        optional_env("PAPER_RUNTIME_WAKEUP_THROTTLE_MS")?.as_deref(),
    )?;
    let calibration_refresh_interval = parse_calibration_refresh_seconds(
        optional_env("PAPER_CALIBRATION_REFRESH_SECONDS")?.as_deref(),
    )?;
    let observation_minutes: u64 = env::var("PAPER_OBSERVATION_MINUTES")
        .unwrap_or_else(|_| "0".into()).parse().map_err(|_| "invalid_observation_minutes")?;
    let max_cycles = observation_cycle_limit(observation_minutes, interval)?;
    let market_concurrency: usize = env::var("PAPER_MARKET_CONTEXT_CONCURRENCY")
        .unwrap_or_else(|_| "8".into()).parse().map_err(|_| "invalid_market_context_concurrency")?;
    if !(1..=32).contains(&market_concurrency) { return Err("market_context_concurrency_must_be_1_to_32".into()); }
    let client = PaperLedgerClient::new(&base_url, &secret, Duration::from_secs(5))
        .map_err(|e| e.to_string())?;
    let trade_event_feed_enabled = match env::var("PAPER_TRADE_EVENT_FEED_ENABLED")
        .unwrap_or_else(|_| "false".into()).as_str() {
        "true" | "1" => true,
        "false" | "0" => false,
        _ => return Err("invalid_paper_trade_event_feed_enabled".into()),
    };
    let mut curve_mirror = CurveMirror::new();
    // Until the first successful, gap-free feed sync, restored mirror state is
    // provenance only and must not be attached to candidate observations.
    let mut mirror_observations_valid = false;
    let mut trade_event_cursor = if trade_event_feed_enabled {
        let replay_started = Instant::now();
        let cursor = restore_trade_event_mirror_state(&client, &account_id, &mut curve_mirror)?;
        println!(
            "paper_runtime_trade_event_journal_restored curves={} cursor_present={} duration_ms={} restore_source=per_mint_snapshot",
            curve_mirror.len(), cursor.is_some(), replay_started.elapsed().as_millis()
        );
        cursor
    } else {
        None
    };
    let started_at_ms = now_ms();
    let instance_id = format!("paper-runtime-{}", started_at_ms);

    // Both restores must succeed before the daemon announces readiness.
    let mut book_attempt = 0u32;
    let mut book = loop {
        match PaperBook::restore_persisted(&client, &account_id) {
            Ok(book) => break book,
            Err(error) if startup_retry_due(&error.to_string(), book_attempt) => {
                let delay = startup_retry_delay(book_attempt);
                eprintln!(
                    "paper_runtime_startup_restore_retry stage=book attempt={} delay_secs={} error={}",
                    book_attempt + 1, delay.as_secs(),
                    safe_heartbeat_error(&error.to_string())
                );
                thread::sleep(delay);
                book_attempt += 1;
            }
            Err(error) => {
            record_startup_failure_heartbeat(
                &client, &account_id, &instance_id, started_at_ms, &error,
            );
            if let Err(freeze_error) = freeze_account_checked(&client, &account_id, "startup_position_recovery_failed") {
                return Err(format!("startup_position_recovery_failed:{freeze_error}"));
            }
            return Err(format!("startup_position_recovery_failed:{}", safe_heartbeat_error(&error)));
            }
        }
    };
    let mut runtime = AdaptiveNetEdgeRuntime::default();
    for position in book.positions().into_iter().filter(|position| !position.closed) {
        if let Err(error) = runtime.restore_position_controller_state(&client, &account_id, &position.position_id) {
            record_degraded_heartbeat(
                &client, &account_id, &instance_id, started_at_ms, 0, &book,
                &runtime, 0, 0, 0, 0, 0, &error,
            );
            if let Err(freeze_error) = freeze_account_checked(&client, &account_id, "startup_adaptive_controller_state_recovery_failed") {
                return Err(format!("startup_adaptive_controller_state_recovery_failed:{freeze_error}"));
            }
            return Err(format!("startup_adaptive_controller_state_recovery_failed:{}:{}",
                               position.position_id, safe_heartbeat_error(&error)));
        }
    }
    // Startup prefers the durable learner snapshot and falls back to the
    // full keyset replay when no snapshot exists or it fails validation.
    // A snapshot load is followed by a keyset catch-up from its cursor,
    // so closes committed after the snapshot are picked up, never lost.
    let mut learner_attempt = 0u32;
    let restored = loop {
        match runtime.restore_learner_history_with_snapshot(&client, &account_id) {
        Ok(outcome) => {
            println!("{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"learner_history_restored\",\"source\":\"{}\",\"restored\":{},\"refreshed_after_snapshot\":{}}}",
                if outcome.used_snapshot { "snapshot" } else { "replay" },
                outcome.restored_count, outcome.refreshed_after_snapshot);
            // Persist a fresh snapshot when the state came from a replay
            // or new outcomes arrived after the snapshot. Best-effort:
            // a failed save never fails startup, the replay stays available.
            if !outcome.used_snapshot || outcome.refreshed_after_snapshot > 0 {
                if let Err(error) = runtime.persist_learner_snapshot(&client, &account_id) {
                    eprintln!("paper_runtime_learner_snapshot_persist_degraded={}", safe_heartbeat_error(&error));
                }
            }
            break outcome.restored_count;
        }
        Err(error) if startup_retry_due(&error.to_string(), learner_attempt) => {
            let delay = startup_retry_delay(learner_attempt);
            eprintln!(
                "paper_runtime_startup_restore_retry stage=learner attempt={} delay_secs={} error={}",
                learner_attempt + 1, delay.as_secs(),
                safe_heartbeat_error(&error.to_string())
            );
            thread::sleep(delay);
            learner_attempt += 1;
        }
        Err(error) => {
            record_degraded_heartbeat(
                &client, &account_id, &instance_id, started_at_ms, 0, &book,
                &runtime, 0, 0, 0, 0, 0, &error,
            );
            if let Err(freeze_error) = freeze_account_checked(&client, &account_id, "startup_edge_history_recovery_failed") {
                return Err(format!("startup_edge_history_recovery_failed:{freeze_error}"));
            }
            return Err(format!("startup_edge_history_recovery_failed:{}", safe_heartbeat_error(&error)));
        }
        }
    };
    let (ftrl_samples, thompson_samples, drift_buckets) = runtime.auxiliary_learner_counts();
    println!(
        "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"auxiliary_learners_rebuilt\",\"ftrl_samples\":{},\"thompson_samples\":{},\"drift_buckets\":{},\"source\":\"reconciled_closed_ledger_replay\",\"entry_authorization_effect\":false}}",
        ftrl_samples, thompson_samples, drift_buckets
    );
    if let Ok(mint) = env::var("PAPER_RUNTIME_PREFLIGHT_MINT") {
        preflight_strategy_input(&client, &account_id, &book, &mut runtime, &mint)?;
        println!("P0_STRATEGY_PREFLIGHT_APPROVED mint={}", mint);
        return Ok(());
    }
    // Evaluate the calibration gate before announcing readiness: the
    // startup heartbeat must not claim `ready` while calibration is
    // not established.
    let mut calibration = evaluate_learning_calibration(&client);
    let mut last_calibration_refresh = Instant::now();
    let (startup_status, startup_error) = startup_heartbeat_status(
        book.risk_state().new_entries_frozen, book.risk_state().strategy_paused,
        calibration.ready,
    );
    client.record_runtime_heartbeat(
        &account_id, &instance_id, startup_status, started_at_ms, now_ms(), 0,
        book.positions().len().min(u32::MAX as usize) as u32,
        restored as u64, runtime.learner.recorded_count() as u64,
        0, 0, 0, 0, startup_error,
    ).map_err(|error| format!("paper_runtime_startup_heartbeat_failed:{error}"))?;
    touch_runtime_heartbeat_file();
    println!(
        "{{\"service\":\"pumppilot-paper-runtime\",\"status\":\"{}\",\"mode\":\"paper_only\",\"restored_positions\":{},\"restored_closed_outcomes\":{},\"new_entries_frozen\":{},\"strategy_paused\":{},\"market_adapter\":\"dexscreener_context_no_execution_quote\"}}",
        startup_status, book.positions().len(), restored, book.risk_state().new_entries_frozen,
        book.risk_state().strategy_paused
    );

    let mut cycles = 0u64;
    // Cumulative per-stage cycle latency histograms (observability only).
    let cycle_latency = PipelineLatency::new();
    // Consecutive in-cycle learner-refresh failures across both refresh
    // sites. A success at either site resets it; the freeze fires only
    // after sustained failure (see learner_refresh_failure_checked).
    let mut learner_refresh_failures = 0u32;
    // Consecutive transient cycle failures (reconcile transport, market
    // directive persistence). Retry without freeze; only sustained
    // failure latches stale entries (releasable), never integrity.
    let mut transient_cycle_failures = 0u32;
    // Educational-prior shadow state (F2). Measurement only.
    let mut edge_prior_state = EdgePriorShadowState::default();
    let mut recalibration_state = LearningRecalibrationState::default();
    let wakeup_socket = load_candidate_wakeup_socket()?;
    if wakeup_socket.is_some() {
        println!("candidate_wakeup_listener_ready bind=0.0.0.0:8091 throttle_ms={} authority=durable_queue_only", wakeup_throttle.as_millis());
    }
    let maintenance_interval = Duration::from_secs(interval);
    let mut next_maintenance = Instant::now() + maintenance_interval;
    let mut last_candidate_wakeup = Instant::now() - wakeup_throttle;
    // Initial sync: do not wait a full maintenance interval after startup
    // to sync the feed / process already-committed candidates.
    let mut wakeup_pending = WakeupPending {
        candidate: true,
        trade_event: trade_event_feed_enabled,
    };
    loop {
        touch_runtime_heartbeat_file();
        let maintenance_wait = next_maintenance.saturating_duration_since(Instant::now());
        let throttle_wait = if wakeup_pending.any() {
            wakeup_throttle.saturating_sub(last_candidate_wakeup.elapsed())
        } else {
            maintenance_wait
        };
        let wait = maintenance_wait.min(throttle_wait);
        if let Some(socket) = wakeup_socket.as_ref() {
            socket.set_read_timeout(Some(wait.max(Duration::from_millis(1))))
                .map_err(|error| format!("paper_runtime_wakeup_timeout_config_failed:{error}"))?;
            // Drain a bounded burst into pending flags instead of consuming
            // one datagram per loop and discarding throttled events.
            for _ in 0..128 {
                let mut buffer = [0u8; 64];
                match socket.recv_from(&mut buffer) {
                    Ok((length, peer)) => {
                        let private_peer = matches!(peer.ip(), IpAddr::V4(address) if address.is_private());
                        if private_peer {
                            let (candidate, trade_event) =
                                classify_runtime_wakeup(&buffer[..length]);
                            wakeup_pending.record(candidate, trade_event);
                        }
                        socket.set_read_timeout(Some(Duration::from_millis(1)))
                            .map_err(|error| format!("paper_runtime_wakeup_timeout_config_failed:{error}"))?;
                    }
                    Err(error) if matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => break,
                    Err(error) => {
                        eprintln!("paper_runtime_wakeup_receive_degraded={}", error.kind());
                        break;
                    }
                }
            }
        } else if wait > Duration::ZERO { thread::sleep(wait); }
        let maintenance_due = Instant::now() >= next_maintenance;
        if wakeup_pending.any() && !maintenance_due
            && last_candidate_wakeup.elapsed() >= wakeup_throttle
        {
            let pending = wakeup_pending.take();
            let candidate_wakeup = pending.candidate;
            let trade_event_wakeup = pending.trade_event;
            // Durable Postgres/API remains authoritative. A confirmed TradeEvent
            // notification only accelerates the normal keyset sync; gaps still freeze entries.
            if (trade_event_wakeup || candidate_wakeup) && trade_event_feed_enabled {
                match sync_confirmed_trade_events(
                    &client, &account_id, &mut curve_mirror, trade_event_cursor, &cycle_latency,
                ) {
                    Ok((cursor, applied, blocked_gap)) => {
                        trade_event_cursor = cursor;
                        mirror_observations_valid = !blocked_gap;
                        if blocked_gap {
                            client.sync_entry_freeze(&account_id, "latch_stale")
                                .map_err(|error| format!("trade_event_wakeup_gap_freeze_failed:{}",
                                    safe_heartbeat_error(&error.to_string())))?;
                        }
                        if applied > 0 {
                            println!("paper_runtime_trade_event_wakeup_applied events={} cursor_slot={}",
                                applied, trade_event_cursor.map(|value| value.0).unwrap_or(0));
                        }
                    }
                    Err(error) => {
                        mirror_observations_valid = false;
                        client.sync_entry_freeze(&account_id, "latch_stale")
                            .map_err(|freeze_error| format!("trade_event_wakeup_freeze_failed:{}",
                                safe_heartbeat_error(&freeze_error.to_string())))?;
                        eprintln!("paper_runtime_trade_event_wakeup_degraded={} entries_frozen=true",
                            safe_heartbeat_error(&error));
                    }
                }
            }
            let started = Instant::now();
            match process_candidate_preselection(
                &client, &account_id, &mut runtime,
                calibration.ready && calibration.calibration_mode_enabled,
                calibration.ready && calibration.bootstrap_lane_open,
                &curve_mirror, trade_event_cursor, mirror_observations_valid,
            ) {
                Ok((count, error)) => println!("candidate_or_trade_event_wakeup_processed count={} degraded={} entry_authorized=false duration_ms={}", count, error.is_some(), started.elapsed().as_millis()),
                Err(error) => eprintln!("paper_runtime_wakeup_degraded={}", safe_heartbeat_error(&error)),
            }
            last_candidate_wakeup = Instant::now();
            touch_runtime_heartbeat_file();
            continue;
        }
        if !maintenance_due { continue; }
        // Maintenance performs the same feed/candidate sync; events arriving
        // during it remain in the socket for the next loop.
        let _ = wakeup_pending.take();
        next_maintenance = Instant::now() + maintenance_interval;
        cycles += 1;
        if trade_event_feed_enabled {
            match sync_confirmed_trade_events(
                &client, &account_id, &mut curve_mirror, trade_event_cursor, &cycle_latency,
            ) {
                Ok((cursor, applied, blocked_gap)) => {
                    trade_event_cursor = cursor;
                    mirror_observations_valid = !blocked_gap;
                    if blocked_gap {
                        client.sync_entry_freeze(&account_id, "latch_stale")
                            .map_err(|freeze_error| format!(
                                "trade_event_gap_freeze_failed:{}",
                                safe_heartbeat_error(&freeze_error.to_string())
                            ))?;
                        eprintln!("paper_runtime_trade_event_gap_blocked cursor_slot={} entries_frozen=true",
                            trade_event_cursor.map(|value| value.0).unwrap_or(0));
                    }
                    if applied > 0 {
                        println!(
                            "paper_runtime_trade_event_feed_applied events={} curves={} cursor_slot={}",
                            applied, curve_mirror.len(),
                            trade_event_cursor.map(|value| value.0).unwrap_or(0)
                        );
                    }
                }
                Err(error) => {
                    mirror_observations_valid = false;
                    client.sync_entry_freeze(&account_id, "latch_stale")
                        .map_err(|freeze_error| format!(
                            "trade_event_feed_freeze_failed:{}",
                            safe_heartbeat_error(&freeze_error.to_string())
                        ))?;
                    eprintln!(
                        "paper_runtime_trade_event_feed_degraded={} entries_frozen=true",
                        safe_heartbeat_error(&error)
                    );
                }
            }
        }
        if last_calibration_refresh.elapsed() >= calibration_refresh_interval {
            let previous_mode = calibration.calibration_mode_enabled;
            calibration = evaluate_learning_calibration(&client);
            if calibration.calibration_mode_enabled != previous_mode {
                eprintln!(
                    "paper_runtime_calibration_mode_transition enabled={} ready={}",
                    calibration.calibration_mode_enabled, calibration.ready
                );
            }
            last_calibration_refresh = Instant::now();
        }
        let cycle_started = Instant::now();
        let reconcile_started = Instant::now();
        if let Err(error) = book.reconcile_persisted(&client, &account_id) {
            let reconcile_ms = reconcile_started.elapsed().as_millis();
            cycle_latency.record_ms(LatencyStage::Reconcile, reconcile_ms);
            record_degraded_heartbeat(
                &client, &account_id, &instance_id, started_at_ms, cycles, &book,
                &runtime, restored as u64, 0, 0, 0, 0, &error,
            );
            transient_cycle_failures += 1;
            eprintln!("paper_runtime_reconcile_degraded={};reconcile_ms={reconcile_ms};consecutive_failures={transient_cycle_failures}",
                     safe_heartbeat_error(&error));
            if transient_cycle_failures >= 3 {
                let _ = client.sync_entry_freeze(&account_id, "latch_stale");
            }
            if max_cycles > 0 && cycles >= max_cycles { break Err(error); }
            std::thread::sleep(Duration::from_secs(interval));
            continue;
        }
        let reconcile_ms = reconcile_started.elapsed().as_millis();

        // Refresh adaptive learning from newly closed, reconciled ledger outcomes on
        // every healthy cycle. The runtime validates pagination, ordering and duplicates
        // before swapping in the updated learner state. A broken history refresh freezes
        // new entries only after sustained failure (hysteresis) but does not stop
        // management/reconciliation of existing positions.
        let learned_outcomes = match runtime.refresh_learner_history(&client, &account_id) {
            Ok(count) => {
                learner_refresh_failures = 0;
                count
            }
            Err(error) => {
                learner_refresh_failures = learner_refresh_failure_checked(
                    &client, &account_id, learner_refresh_failures, &error,
                )?;
                0
            }
        };
        if learned_outcomes > 0 {
            println!("{}", adaptive_learning_refreshed_log(
                learned_outcomes, runtime.learner.recorded_count(),
            ));
            // Persist the updated state so the next restart loads the
            // snapshot instead of replaying history. Best-effort only.
            if let Err(error) = runtime.persist_learner_snapshot(&client, &account_id) {
                eprintln!("paper_runtime_learner_snapshot_persist_degraded={}", safe_heartbeat_error(&error));
            }
        }
        // Bootstrap lane graduation (P3): the lane exists only because
        // no validated edge exists; the first one closes it. The
        // report only ever latches the lane OFF at the ledger, and the
        // next calibration read then reports it closed. Best-effort:
        // while the report fails, the lane state is re-read every
        // cycle and the check simply runs again.
        if calibration.bootstrap_lane_open && runtime.learner.has_validated_edge() {
            match client.report_bootstrap_lane_event(
                &account_id, "graduated", "edge_available",
            ) {
                Ok(_) => println!(
                    "paper_runtime_bootstrap_lane_graduated edge_available=true"),
                Err(error) => eprintln!(
                    "paper_runtime_bootstrap_lane_graduation_report_failed={}",
                    safe_heartbeat_error(&error.to_string())),
            }
        }
        // Educational-prior shadow (F2): combined estimates computed
        // next to the real-only ones and persisted for the read
        // surface. Best-effort measurement; no decision reads it and
        // it cannot fail the cycle.
        update_edge_prior_shadow(&client, &account_id, &runtime, &mut edge_prior_state);

        // Accelerated learning (2026-12-28): event-driven
        // recalibration of the full learning state, recorded every
        // interval of newly sealed outcomes. Best-effort record
        // only; no decision reads it and it cannot fail the cycle.
        update_learning_recalibration(&client, &account_id, &runtime, &mut recalibration_state);

        let (candidate_observations, candidate_error) =
            match process_candidate_preselection(
                &client, &account_id, &mut runtime,
                calibration.ready && calibration.calibration_mode_enabled,
                calibration.ready && calibration.bootstrap_lane_open,
                &curve_mirror, trade_event_cursor, mirror_observations_valid,
            ) {
                Ok((count, error)) => (count, error),
                Err(error) => {
                    // Candidate ingestion is advisory only. Existing positions continue to be
                    // managed, but an unavailable queue can never be treated as entry evidence.
                    eprintln!("paper_runtime_candidate_observation_degraded={}", safe_heartbeat_error(&error));
                    (0, Some(error))
                }
            };
        if candidate_observations > 0 {
            println!("{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"candidate_preselection_observed\",\"count\":{},\"entry_authorized\":false}}", candidate_observations);
        }
        let (local_roundtrips_imported, local_roundtrip_error) =
            match process_local_validator_roundtrips(
                &client, &account_id, &mut book, &mut runtime,
                calibration.ready && calibration.calibration_mode_enabled,
            ) {
                Ok(count) => {
                    if count > 0 {
                        println!(
                            "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"local_validator_roundtrips_imported\",\"count\":{},\"origin\":\"localnet_finalized_reconciled\"}}",
                            count
                        );
                    }
                    (count, None)
                }
                Err(error) => {
                    eprintln!("paper_runtime_local_roundtrip_import_degraded={error}");
                    (0, Some(error))
                }
            };
        let (directives, market_fetch_ms, exit_quote_fetch_ms, position_processing_ms) =
            match persist_and_apply_market_directives(&client, &account_id, &mut book, &mut runtime, market_concurrency) {
                Ok(result) => result,
                Err(error) => {
                    record_degraded_heartbeat(
                        &client, &account_id, &instance_id, started_at_ms, cycles, &book,
                        &runtime, restored as u64, candidate_observations,
                        local_roundtrips_imported, 0, 0, &error,
                    );
                    transient_cycle_failures += 1;
                    eprintln!("paper_runtime_market_observation_degraded={};consecutive_failures={transient_cycle_failures}",
                             safe_heartbeat_error(&error));
                    if transient_cycle_failures >= 3 {
                        let _ = client.sync_entry_freeze(&account_id, "latch_stale");
                    }
                    if max_cycles > 0 && cycles >= max_cycles { break Err(error); }
                    std::thread::sleep(Duration::from_secs(interval));
                    continue;
                }
            };
        // Reconcile the just-persisted entries/exits before exposing any newly closed
        // outcomes to the learner. The learner refresh below reads only the server's
        // reconciled closed-outcome projection; open positions never become samples.
        if let Err(error) = book.reconcile_persisted(&client, &account_id) {
            record_degraded_heartbeat(
                &client, &account_id, &instance_id, started_at_ms, cycles, &book,
                &runtime, restored as u64, candidate_observations,
                local_roundtrips_imported, 0, directives, &error,
            );
            transient_cycle_failures += 1;
            eprintln!("paper_runtime_post_execution_reconcile_degraded={};consecutive_failures={transient_cycle_failures}",
                     safe_heartbeat_error(&error));
            if transient_cycle_failures >= 3 {
                let _ = client.sync_entry_freeze(&account_id, "latch_stale");
            }
            if max_cycles > 0 && cycles >= max_cycles { break Err(error); }
            std::thread::sleep(Duration::from_secs(interval));
            continue;
        }

        // Append only newly committed outcomes after the full position snapshot reconciles.
        // This mirrors the pre-entry refresh above: a transient failure
        // records a degraded heartbeat and counts toward the freeze
        // hysteresis, but never kills the daemon — the next cycle retries
        // the refresh. Only a refused freeze stops the daemon, as in the
        // pre-entry refresh.
        match runtime.refresh_learner_history(&client, &account_id) {
            Ok(outcomes) => {
                learner_refresh_failures = 0;
                let (mut heartbeat_status, heartbeat_error) = runtime_observation_health(
                    candidate_observations,
                    candidate_error.as_deref(),
                    local_roundtrip_error.as_deref(),
                    book.risk_state().new_entries_frozen,
                    book.risk_state().strategy_paused,
                );
                let mut heartbeat_error = heartbeat_error.map(safe_heartbeat_error);
                // The calibration gate has consequences for the heartbeat
                // too: while the runtime is not calibrated it is degraded,
                // not healthy, even when the cycle itself ran cleanly.
                if !calibration.ready {
                    heartbeat_status = "degraded";
                    heartbeat_error = calibration.error.clone()
                        .or_else(|| Some("learning_calibration_not_ready".to_string()));
                }
                let cycle_ms = cycle_started.elapsed().as_millis();
                record_cycle_latency(
                    &cycle_latency, reconcile_ms, market_fetch_ms, exit_quote_fetch_ms,
                    position_processing_ms, cycle_ms,
                );
                println!(
                    "{{\"service\":\"pumppilot-paper-runtime\",\"status\":\"{}\",\"cycle\":{},\"positions\":{},\"new_closed_outcomes\":{},\"directives_persisted\":{},\"entries_frozen\":{},\"strategy_paused\":{},\"reconcile_ms\":{},\"market_context_fetch_ms\":{},\"exit_quote_fetch_ms\":{},\"position_processing_ms\":{},\"cycle_ms\":{},\"market_context_concurrency\":{},\"market_adapter\":\"dexscreener_context_no_execution_quote\"}}",
                    heartbeat_status, cycles, book.positions().len(), outcomes, directives, book.risk_state().new_entries_frozen,
                    book.risk_state().strategy_paused, reconcile_ms, market_fetch_ms, exit_quote_fetch_ms, position_processing_ms,
                    cycle_ms, market_concurrency
                );
                println!("{}", cycle_latency_log_line(cycles, &cycle_latency));
                if let Err(error) = client.record_runtime_heartbeat(
                    &account_id, &instance_id, heartbeat_status, started_at_ms, now_ms(), cycles,
                    book.positions().len().min(u32::MAX as usize) as u32,
                    restored as u64, runtime.learner.recorded_count() as u64,
                    candidate_observations as u64, local_roundtrips_imported as u64,
                    outcomes as u64, directives as u64, heartbeat_error.as_deref(),
                ) {
                    eprintln!("paper_runtime_cycle_heartbeat_degraded={}", safe_heartbeat_error(&error.to_string()));
                }
            },
            Err(error) => {
                record_degraded_heartbeat(
                    &client, &account_id, &instance_id, started_at_ms, cycles, &book,
                    &runtime, restored as u64, candidate_observations,
                    local_roundtrips_imported, 0, directives, &error,
                );
                eprintln!("paper_runtime_edge_history_failure={}",
                         safe_heartbeat_error(&error));
                learner_refresh_failures = learner_refresh_failure_checked(
                    &client, &account_id, learner_refresh_failures, &error,
                )?;
                // No `return Err`: the cycle ends degraded and the next
                // cycle retries the refresh.
            }
        }
        transient_cycle_failures = 0;
        touch_runtime_heartbeat_file();
        if max_cycles > 0 && cycles >= max_cycles {
            println!("{{\"service\":\"pumppilot-paper-runtime\",\"status\":\"bounded_observation_complete\",\"cycles\":{}}}", cycles);
            break Ok(());
        }
    }
}

/// Batch 27: PumpSwap intent assessment as a reusable unit so the
/// exact same gates judge the queue-captured quote and, when the
/// decision is Enter with sizing allowed but that quote is not
/// intent-eligible, the fresher persisted quote re-fetched from
/// the queue (the decision quote endpoint persisted it; no extra
/// RPC). Returns (assessment_json, cost_fraction, cost_components,
/// quote_validated). Venue rejection is not a strategy rejection.
fn assess_pumpswap_intent_quote(
    pumpfun_pumpswap_quote: &str,
    quote_size_lamports: u64,
    estimated_position_sol: f64,
    expected_gross_edge_fraction: Option<f64>,
    minimum_net_edge_fraction: Option<f64>,
    calibration_mode_allowed: bool,
) -> (String, Option<f64>,
      Option<pumppilot_engine::paper_snapshot::PumpswapRoundTripCostComponents>,
      bool) {
    let gate_closed = "{\"status\":\"round_trip_quote_model_gate_closed\",\"venue\":\"pumpswap\",\"quote_model_eligible\":false}".to_string();
    let result = (|| -> Option<(PumpswapRoundTripQuote, pumppilot_engine::paper_snapshot::PumpswapPaperQuoteModelAssessment, pumppilot_engine::paper_snapshot::PumpswapRoundTripCostComponents)> {
        let quote = parse_pumpswap_round_trip_quote(pumpfun_pumpswap_quote, now_ms())?;
        if !pumpswap_quote_matches_entry_size(&quote, quote_size_lamports)
            || !estimated_position_sol.is_finite()
            || estimated_position_sol <= 0.0 {
            return None;
        }
        let quote_capacity_sol = quote_size_lamports as f64 / 1_000_000_000.0;
        if quote.quote_input_raw != quote_size_lamports
            || !quote_capacity_sol.is_finite() || quote_capacity_sol <= 0.0 {
            return None;
        }
        let modeled_notional_lamports = quote.quote_input_raw as f64;
        let assessment = assess_pumpswap_round_trip_quote_model(
            &quote, modeled_notional_lamports,
            expected_gross_edge_fraction,
            minimum_net_edge_fraction,
            calibration_mode_allowed,
        ).ok()?;
        let cost_components = pumpswap_round_trip_cost_components(
            &quote, modeled_notional_lamports,
        )?;
        Some((quote, assessment, cost_components))
    })();
    match result {
        Some((quote, assessment, cost_components))
            if assessment.paper_model_eligible => {
            let route_binding = verify_pumpswap_route_binding(
                pumpfun_pumpswap_quote, now_ms(), true,
            );
            if !route_binding.route_identity_verified {
                return (format!(
                    "{{\"status\":\"route_identity_unverified\",\"venue\":\"pumpswap\",\"quote_model_eligible\":false,\"reason\":\"{}\"}}",
                    route_binding.reason,
                ), None, Some(cost_components), false);
            }
            let cost = assessment.round_trip_cost_fraction
                .map(|value| value.to_string()).unwrap_or_else(|| "null".into());
            let stressed = assessment.stressed_net_return_pct
                .map(|value| value.to_string()).unwrap_or_else(|| "null".into());
            let reasons = assessment.reasons.iter()
                .map(|reason| format!("\"{}\"", reason)).collect::<Vec<_>>().join(",");
            (format!(
                "{{\"status\":\"assessed\",\"venue\":\"pumpswap\",\"pool_address\":\"{}\",\"slot\":{},\"observed_at_ms\":{},\"quote_input_raw\":{},\"buy_token_amount_raw\":{},\"minimum_buy_token_raw\":{},\"minimum_sell_quote_raw\":{},\"quote_age_ms\":{},\"costs_complete\":{},\"round_trip_cost_fraction\":{},\"model_stressed_net_return_pct\":{},\"quote_model_eligible\":true,\"route_identity_verified\":true,\"reasons\":[{}]}}",
                route_binding.pool, route_binding.slot, route_binding.observed_at_ms,
                route_binding.quote_input_raw, quote.buy_base_gross_raw,
                quote.base_received_raw, quote.sell_quote_net_raw,
                quote.quote_age_ms, quote.costs_complete, cost, stressed, reasons,
            ), assessment.round_trip_cost_fraction, Some(cost_components), true)
        }
        _ => (gate_closed, None, None, false),
    }
}

/// Batch 27: re-read this mint's persisted venue quotes from the
/// candidate queue (collector DB only, no RPC spend). The decision
/// quote endpoint persists its quote before responding, so the
/// queue row can carry a fresher tuple than the one captured when
/// the cycle fetched the queue.
fn refetch_candidate_venue_quotes(
    client: &PaperLedgerClient, mint: &str,
) -> Option<(String, String)> {
    let body = client.candidate_queue(20).ok()?;
    for object in candidate_objects(&body).ok()? {
        if json_field(object, "mint") == Some(mint) {
            let curve = json_raw_value(object, "pumpfun_curve_quote")
                .filter(|v| v.starts_with('{') && v.ends_with('}'))
                .unwrap_or("null").to_owned();
            let pumpswap = json_raw_value(object, "pumpfun_pumpswap_quote")
                .filter(|v| v.starts_with('{') && v.ends_with('}'))
                .unwrap_or("null").to_owned();
            return Some((curve, pumpswap));
        }
    }
    None
}

fn pumpswap_localnet_intent_eligible(
    decision_json: &str,
    pumpswap_assessment_json: &str,
) -> bool {
    pumpswap_assessment_json.contains("\"quote_model_eligible\":true")
        && (decision_json.contains("\"action\":\"EnterPaper\"")
            || decision_json.contains("\"action\":\"EnterPaperResearch\""))
}

/// Convert the collector's persisted Pump bonding-curve quote into the
/// venue-specific API assessment. This is a localnet intent gate only:
/// unknown ATA/rent/network costs remain incomplete and execution_ready stays false.
fn pump_curve_localnet_assessment(
    curve_quote: &str,
    now: u64,
) -> Option<(String, u64, u64, u64, String)> {
    if curve_quote.trim().is_empty() || curve_quote.trim() == "null" {
        return None;
    }
    let curve = json_field(curve_quote, "curve_address")?.to_string();
    let valid_pubkey = |value: &str| {
        (32..=44).contains(&value.len()) && value.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        )
    };
    if !valid_pubkey(&curve)
        || json_field(curve_quote, "source")? != "pumpfun_bonding_curve_onchain_rpc"
        || json_field(curve_quote, "provider_quorum")? != "true"
        || json_field(curve_quote, "fee_schedule_complete")? != "true"
        || json_field(curve_quote, "execution_ready")? != "false" {
        return None;
    }
    let slot = json_field(curve_quote, "slot")?.parse::<u64>().ok()?;
    let observed_at_ms = json_field(curve_quote, "observed_at_ms")?.parse::<u64>().ok()?;
    let quote_input = json_field(curve_quote, "quote_size_lamports")?.parse::<u64>().ok()?;
    if slot == 0 || observed_at_ms == 0 || observed_at_ms > now
        || now.saturating_sub(observed_at_ms) > 120_000
        || quote_input == 0 {
        return None;
    }
    let net_quote = json_raw_value(curve_quote, "net_quote")?;
    if json_field(net_quote, "venue")? != "pump_bonding_curve"
        || json_field(net_quote, "execution_ready")? != "false"
    {
        return None;
    }
    let chain_costs = json_raw_value(net_quote, "chain_costs")?;
    if json_field(chain_costs, "complete")? != "false" {
        return None;
    }
    // Cash/rent gate: the curve producer always emits
    // cash_requirements_complete (currently false, ATA rent unmeasured),
    // so a declared-incomplete cash requirement is eligible only with
    // both ATA rent deposits proven zero. A legacy payload without the
    // field keeps the previous behaviour.
    match json_field(chain_costs, "cash_requirements_complete") {
        Some("true") => {}
        Some("false") => {
            let rent_zero = |key: &str| {
                json_field(chain_costs, key)
                    .and_then(|value| value.parse::<u64>().ok()) == Some(0)
            };
            if !rent_zero("buy_ata_rent_deposit_lamports")
                || !rent_zero("sell_ata_rent_deposit_lamports") {
                return None;
            }
        }
        Some("null") | None => {}
        _ => return None,
    }
    let buy_gross = json_field(net_quote, "buy_tokens_gross_raw")?.parse::<u64>().ok()?;
    let tokens_received = json_field(net_quote, "tokens_received_raw")?.parse::<u64>().ok()?;
    let tokens_delivered = json_field(net_quote, "tokens_delivered_to_curve_raw")?.parse::<u64>().ok()?;
    let sell_net = json_field(net_quote, "sell_quote_net_lamports")?.parse::<u64>().ok()?;
    if buy_gross == 0 || tokens_received == 0 || tokens_delivered == 0
        || sell_net == 0 || tokens_received > buy_gross {
        return None;
    }
    let quote_age_ms = now.saturating_sub(observed_at_ms);
    let assessment = format!(
        "{{\"venue\":\"pump_bonding_curve\",\"curve_address\":\"{}\",\"slot\":{},\"observed_at_ms\":{},\"quote_input_lamports\":{},\"buy_tokens_gross_raw\":{},\"tokens_received_raw\":{},\"tokens_delivered_to_curve_raw\":{},\"sell_quote_net_lamports\":{},\"quote_age_ms\":{},\"fee_schedule_complete\":true,\"provider_quorum\":true,\"execution_ready\":false,\"chain_costs\":{}}}",
        curve, slot, observed_at_ms, quote_input, buy_gross, tokens_received,
        tokens_delivered, sell_net, quote_age_ms, chain_costs,
    );
    Some((curve, slot, observed_at_ms, quote_input, assessment))
}

fn pump_curve_localnet_intent_eligible(decision_json: &str) -> bool {
    decision_json.contains("\"action\":\"EnterPaper\"")
        || decision_json.contains("\"action\":\"EnterPaperResearch\"")
}

fn candidate_observation_id_from_fingerprint(fingerprint: &str) -> String {
    let hash = fingerprint.bytes().fold(0xcbf29ce484222325u64, |hash, byte| {
        (hash ^ byte as u64).wrapping_mul(0x100000001b3)
    });
    format!("preselect-{:016x}", hash)
}


fn preselection_observation_id(
    mint: &str, state: &str, score: u8, flow: u32, buyers: u32, sellers: u32,
    candles: u32, market_age_ms: Option<u64>, last_seen_ms: u64,
    readiness_evidence: &str, missing_evidence: &str,
    pumpfun_curve_quote: &str, pumpfun_pumpswap_quote: &str,
) -> String {
    let age = market_age_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into());
    let fingerprint = format!(
        "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
        mint, state, score, flow, buyers, sellers, candles, age, last_seen_ms,
        readiness_evidence, missing_evidence, pumpfun_curve_quote, pumpfun_pumpswap_quote,
    );
    candidate_observation_id_from_fingerprint(&fingerprint)
}


fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => { eprintln!("paper_runtime_fatal={error}"); ExitCode::FAILURE }
    }
}


#[cfg(test)]
mod candidate_queue_json_tests {
    use super::{
        adaptive_setup_bucket, candidate_objects, json_field, stale_strategy_input_observation,
        pump_curve_localnet_assessment, pump_curve_localnet_intent_eligible,
        FreshPositionExitQuote, compare_exit_quote_priority, exit_idempotency_key,
    };
    use pumppilot_engine::paper_execution::PaperPosition;
    use pumppilot_engine::paper_snapshot::JupiterPositionExitQuote;
    use pumppilot_engine::collector_strategy_input::CollectorAdapterError;
    use pumppilot_engine::paper_ledger_client::PaperLedgerClient;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn mirror_round_trip_uses_central_slot_freshness_guard() {
        let mint = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi";
        let event = pumppilot_engine::pump_trade_event::PumpTradeEvent {
            mint: [1; 32],
            sol_amount: 100,
            token_amount: 200,
            is_buy: true,
            user: [2; 32],
            timestamp: 1,
            virtual_sol_reserves: 1_000_000,
            virtual_token_reserves: 2_000_000,
            real_sol_reserves: 300_000,
            real_token_reserves: 1_500_000,
            fee_recipient: [3; 32],
            fee_basis_points: 95,
            fee: 1,
            creator: [4; 32],
            creator_fee_basis_points: 30,
            creator_fee: 1,
            opaque_tail: vec![],
        };
        let mut mirror = pumppilot_engine::curve_mirror::CurveMirror::new();
        mirror.apply(pumppilot_engine::curve_mirror::CurveEvent {
            signature: "mirror-freshness-test".into(),
            slot: 10,
            transaction_index: Some(2),
            event_index: 1,
            provider_agreement_count: 2,
            confirmed: true,
            quote_mint: None,
            event,
        }).unwrap();

        let fresh = super::curve_mirror_round_trip_json(
            true, mint, &mirror, Some((10, 2, 1)), 1_000,
        );
        assert!(fresh.contains(r#""status":"indicative""#));
        assert!(fresh.contains(r#""execution_ready":false"#));

        let stale = super::curve_mirror_round_trip_json(
            true, mint, &mirror, Some((43, 0, 0)), 1_000,
        );
        assert!(stale.contains(r#""status":"stale""#));

        let future = super::curve_mirror_round_trip_json(
            true, mint, &mirror, Some((9, 0, 0)), 1_000,
        );
        assert!(future.contains(r#""status":"slot_order_invalid""#));
    }

    #[test]
    fn mirror_observations_are_suppressed_until_gap_free_sync() {
        let mirror = pumppilot_engine::curve_mirror::CurveMirror::new();
        assert!(super::build_curve_mirror_observation_if_valid(
            false, "11111111111111111111111111111111", &mirror, None, 1,
        ).is_none());
        assert!(super::build_curve_mirror_observation_if_valid(
            true, "11111111111111111111111111111111", &mirror, None, 1,
        ).is_none());
    }

    #[test]
    fn startup_retry_only_for_transient_transport_errors() {
        assert!(super::startup_retry_due("internal runtime connect: refused", 0));
        assert!(super::startup_retry_due("HTTP 503 unavailable", 0));
        assert!(!super::startup_retry_due("HTTP 400 invalid", 0));
        assert!(!super::startup_retry_due("integrity_check_failed", 0));
        assert!(!super::startup_retry_due(
            "internal runtime connect: refused",
            super::STARTUP_RESTORE_MAX_ATTEMPTS - 1,
        ));
        assert_eq!(super::startup_retry_delay(0), Duration::from_secs(1));
        assert_eq!(super::startup_retry_delay(10), Duration::from_secs(30));
    }

    #[test]
    fn confirmed_trade_event_json_decoder_is_strict_and_typed() {
        let key = "11111111111111111111111111111111";
        let event = format!(
            r#"{{"signature":"{}","event_index":0,"slot":1234,"transaction_index":7,
            "mint":"{}","user_wallet":"{}","fee_recipient":"{}","is_buy":true,
            "sol_amount":"100","token_amount":"200","virtual_sol_reserves":"1000",
            "virtual_token_reserves":"2000","real_sol_reserves":"900","real_token_reserves":"1900",
            "fee_basis_points":95,"fee":"1","creator":"{}","creator_fee_basis_points":30,
            "creator_fee":"1","block0_fee":"0","quote_mint":null,"ix_name":"buy",
            "event_timestamp":1765000000,"provider_count":2,
            "slot_coverage_complete":null}}"#,
            "1".repeat(64), key, key, key, key,
        );
        let decoded = super::decode_confirmed_trade_event(&event).unwrap();
        assert_eq!(decoded.slot, 1234);
        assert_eq!(decoded.transaction_index, Some(7));
        assert_eq!(decoded.provider_agreement_count, 2);
        assert!(decoded.confirmed);
        assert_eq!(decoded.event.sol_amount, 100);
        assert_eq!(decoded.event.fee_recipient, [0u8; 32]);
        assert!(super::decode_confirmed_trade_event(&event.replace(
            r#""slot_coverage_complete":null"#,
            r#""slot_coverage_complete":false"#,
        )).is_err());
    }

    #[test]
    fn base58_decoder_preserves_zero_pubkey_and_rejects_invalid_alphabet() {
        let key = "11111111111111111111111111111111";
        assert_eq!(super::decode_base58_pubkey(key).unwrap(), [0u8; 32]);
        let wrapped_sol = super::decode_base58_pubkey("So11111111111111111111111111111111111111112").unwrap();
        assert_ne!(wrapped_sol, [0u8; 32]);
        assert!(super::decode_base58_pubkey("0invalid").is_err());
        assert!(super::decode_base58_pubkey(&"1".repeat(33)).is_err());
        assert!(super::decode_base58_fixed::<64>(&"1".repeat(64)).is_ok());
        assert!(super::decode_base58_fixed::<64>(&"1".repeat(65)).is_err());
    }

    #[test]
    fn trade_event_array_parser_handles_nested_json_and_empty_pages() {
        let array = r#"[{"a":{"b":[1,2]}},{"c":"quoted } value"}]"#;
        assert_eq!(super::trade_event_array_objects(array).unwrap().len(), 2);
        assert!(super::trade_event_array_objects("[]").unwrap().is_empty());
    }

    fn sell_quote_test_position() -> PaperPosition {
        PaperPosition {
            position_id: "paper-position-1".to_string(),
            mint: "Mint111111111111111111111111111111111111".to_string(),
            remaining_token_quantity: 0.001,
            remaining_cost_basis_sol: 0.01,
            realized_net_pnl_sol: 0.0,
            closed: false,
            research_mode: false,
            exit_review_required: false,
            requested_reduction_bps: 0,
            entry_bucket: None,
        }
    }

    #[test]
    fn exit_quote_queue_prioritizes_persisted_full_exit_then_larger_reduction() {
        let mut ordinary = sell_quote_test_position();
        ordinary.position_id = "ordinary".to_string();
        let mut partial = sell_quote_test_position();
        partial.position_id = "partial".to_string();
        partial.requested_reduction_bps = 2_500;
        let mut full = sell_quote_test_position();
        full.position_id = "full".to_string();
        full.exit_review_required = true;
        let mut larger_partial = sell_quote_test_position();
        larger_partial.position_id = "larger-partial".to_string();
        larger_partial.requested_reduction_bps = 7_500;

        let mut positions = vec![ordinary, partial, full, larger_partial];
        positions.sort_by(compare_exit_quote_priority);
        assert_eq!(positions.iter().map(|p| p.position_id.as_str()).collect::<Vec<_>>(),
                   vec!["full", "larger-partial", "partial", "ordinary"]);
    }

    fn sell_quote_test_fixture() -> JupiterPositionExitQuote {
        JupiterPositionExitQuote {
            mint: "Mint111111111111111111111111111111111111".to_string(),
            token_amount_raw: 1_000,
            token_decimals: 6,
            out_amount_lamports: 10_000_000,
            age_ms: 0,
            price_impact_pct: 0.25,
            signature_fee_lamports: 5_000,
            priority_fee_lamports: 1_000,
            rent_fee_lamports: 0,
            jito_tip_lamports: Some(0),
            network_fees_complete: true,
            transfer_fee_complete: true,
            quote_only: true,
            transaction_built: false,
            simulated: false,
            execution_ready: false,
            indicative_only: true,
        }
    }

    #[test]
    fn pump_curve_localnet_assessment_preserves_incomplete_chain_costs() {
        let quote = r#"{
            "source":"pumpfun_bonding_curve_onchain_rpc",
            "curve_address":"11111111111111111111111111111111",
            "slot":123,
            "quote_size_lamports":100000000,
            "provider_quorum":true,
            "fee_schedule_complete":true,
            "execution_ready":false,
            "observed_at_ms":1000,
            "net_quote":{
                "venue":"pump_bonding_curve",
                "quote_input_lamports":100000000,
                "buy_tokens_gross_raw":200000000,
                "tokens_received_raw":199000000,
                "tokens_delivered_to_curve_raw":198000000,
                "sell_quote_net_lamports":80000000,
                "execution_ready":false,
                "chain_costs":{"complete":false,"execution_costs_complete":false}
            }
        }"#;
        let (curve, slot, observed, input, assessment) =
            pump_curve_localnet_assessment(quote, 2000).expect("complete fee schedule quote");
        assert_eq!(curve, "11111111111111111111111111111111");
        assert_eq!(slot, 123);
        assert_eq!(observed, 1000);
        assert_eq!(input, 100_000_000);
        assert!(assessment.contains(r#""execution_ready":false"#));
        assert!(assessment.contains(r#""chain_costs":{"complete":false"#));
        assert!(pump_curve_localnet_intent_eligible(r#"{ "action":"EnterPaperResearch" }"#));
        assert!(!pump_curve_localnet_intent_eligible(r#"{ "action":"Watch" }"#));
    }

    #[test]
    fn exit_idempotency_keys_are_deterministic_and_distinguish_partial_from_full() {
        // Same intent, retried after a lost response: identical key, so
        // the ledger replays/conflicts instead of closing twice.
        let tp1 = exit_idempotency_key("exit-engine", "pos-1", "take_profit", 0.50);
        assert_eq!(tp1, exit_idempotency_key("exit-engine", "pos-1", "take_profit", 0.50));
        // TP1 50% vs the later full close must not collide.
        assert_ne!(tp1, exit_idempotency_key("exit-engine", "pos-1", "take_profit", 1.0));
        assert_ne!(tp1, exit_idempotency_key("exit-engine", "pos-1", "trailing_stop", 1.0));
        assert_ne!(tp1, exit_idempotency_key("exit-engine", "pos-2", "take_profit", 0.50));
        assert_ne!(tp1, exit_idempotency_key("review-exit", "pos-1", "full", 1.0));
        // Long ids sharing the readable prefix still differ via the hash,
        // and keys stay within the ledger's 128-char bound.
        let long_a = format!("{}-a", "x".repeat(120));
        let long_b = format!("{}-b", "x".repeat(120));
        let key_a = exit_idempotency_key("exit-engine", &long_a, "stop_loss", 1.0);
        let key_b = exit_idempotency_key("exit-engine", &long_b, "stop_loss", 1.0);
        assert_ne!(key_a, key_b);
        assert!(key_a.len() <= 128 && tp1.len() <= 128);
    }

    #[test]
    fn pump_curve_localnet_assessment_gates_declared_incomplete_cash() {
        let base = r#"{
            "source":"pumpfun_bonding_curve_onchain_rpc",
            "curve_address":"11111111111111111111111111111111",
            "slot":123,"quote_size_lamports":100000000,
            "provider_quorum":true,"fee_schedule_complete":true,
            "execution_ready":false,"observed_at_ms":1000,
            "net_quote":{"venue":"pump_bonding_curve","quote_input_lamports":100000000,
                "buy_tokens_gross_raw":200000000,"tokens_received_raw":199000000,
                "tokens_delivered_to_curve_raw":198000000,"sell_quote_net_lamports":80000000,
                "execution_ready":false,
                "chain_costs":{"complete":false,"cash_requirements_complete":false,
                    "buy_ata_rent_deposit_lamports":null,
                    "sell_ata_rent_deposit_lamports":null}}
        }"#;
        // Declared incomplete cash with unmeasured rent: not eligible.
        assert!(pump_curve_localnet_assessment(base, 2000).is_none());
        // Both rent deposits proven zero: eligible.
        let zero_rent = base
            .replace(r#""buy_ata_rent_deposit_lamports":null"#, r#""buy_ata_rent_deposit_lamports":0"#)
            .replace(r#""sell_ata_rent_deposit_lamports":null"#, r#""sell_ata_rent_deposit_lamports":0"#);
        assert!(pump_curve_localnet_assessment(&zero_rent, 2000).is_some());
        // Declared complete cash: eligible.
        let complete = base.replace(
            r#""cash_requirements_complete":false"#, r#""cash_requirements_complete":true"#,
        );
        assert!(pump_curve_localnet_assessment(&complete, 2000).is_some());
    }

    #[test]
    fn pump_curve_localnet_assessment_rejects_missing_quorum_or_stale_quote() {
        let quote = r#"{
            "source":"pumpfun_bonding_curve_onchain_rpc",
            "curve_address":"11111111111111111111111111111111",
            "slot":123,"quote_size_lamports":100000000,
            "provider_quorum":false,"fee_schedule_complete":true,
            "execution_ready":false,"observed_at_ms":1000,
            "net_quote":{"venue":"pump_bonding_curve","quote_input_lamports":100000000,
                "buy_tokens_gross_raw":200000000,"tokens_received_raw":199000000,
                "tokens_delivered_to_curve_raw":198000000,"sell_quote_net_lamports":80000000,
                "execution_ready":false,"chain_costs":{"complete":false}}
        }"#;
        assert!(pump_curve_localnet_assessment(quote, 2000).is_none());
    }

    #[test]
    fn exact_position_sell_quote_must_match_mint_amount_and_decimals() {
        let position = sell_quote_test_position();
        let fresh = FreshPositionExitQuote {
            quote: sell_quote_test_fixture(),
            received_at: std::time::Instant::now(),
            token_amount_raw: 1_000,
            token_decimals: 6,
        };
        assert!(fresh.is_fresh_for(&position));

        let mut wrong_amount = fresh.quote.clone();
        wrong_amount.token_amount_raw = 999;
        let wrong_amount = FreshPositionExitQuote {
            quote: wrong_amount,
            received_at: std::time::Instant::now(),
            token_amount_raw: 1_000,
            token_decimals: 6,
        };
        assert!(!wrong_amount.is_fresh_for(&position));

        let mut wrong_decimals = sell_quote_test_fixture();
        wrong_decimals.token_decimals = 9;
        let wrong_decimals = FreshPositionExitQuote {
            quote: wrong_decimals,
            received_at: std::time::Instant::now(),
            token_amount_raw: 1_000,
            token_decimals: 6,
        };
        assert!(!wrong_decimals.is_fresh_for(&position));
    }

    #[test]
    fn exact_position_sell_quote_expires_after_three_seconds() {
        let position = sell_quote_test_position();
        let fresh = FreshPositionExitQuote {
            quote: sell_quote_test_fixture(),
            received_at: std::time::Instant::now() - Duration::from_secs(4),
            token_amount_raw: 1_000,
            token_decimals: 6,
        };
        assert!(!fresh.is_fresh_for(&position));
        assert!(fresh.into_fresh_quote(&position).is_none());
    }

    #[test]
    fn adaptive_setup_bucket_fails_to_pooled_bucket_on_insufficient_candles() {
        assert_eq!(adaptive_setup_bucket(&[]), 0);
    }

    #[test]
    fn accepts_json_serializer_whitespace_around_colons() {
        let body = r#"{
            "entry_authorization_supported": false,
            "candidates": [
                {"mint": "Mint111111111111111111111111111111111111", "state": "awaiting_evidence"}
            ]
        }"#;
        assert_eq!(json_field(body, "entry_authorization_supported"), Some("false"));
        let candidates = candidate_objects(body).unwrap();
        assert_eq!(candidates.len(), 1);
        assert!(candidates[0].contains("\"Mint111111111111111111111111111111111111\""));
    }

    #[test]
    fn stale_strategy_components_persist_as_watch_observations() {
        let (adapter, decision) = stale_strategy_input_observation("onchain_graph");
        assert!(adapter.contains("\"status\":\"stale\""));
        assert!(adapter.contains("onchain_graph"));
        assert!(decision.contains("\"action\":\"Watch\""));
        assert!(decision.contains("onchain_graph"));
        assert!(!decision.contains("EnterPaper"));
    }

    #[test]
    fn stale_envelope_persists_as_its_own_visible_observation() {
        // Audit 2026-12-09 P2-1: a stale envelope must not collapse into
        // the generic unavailable observation; it is the most common
        // evaluation failure and needs its own status and reason.
        let (adapter, decision) = super::strategy_input_adapter_observation(
            &CollectorAdapterError::StaleEnvelope,
        ).expect("stale envelope maps to an observation");
        assert!(adapter.contains("\"status\":\"stale_envelope\""));
        assert!(decision.contains("\"action\":\"Watch\""));
        assert!(decision.contains("stale_collector_strategy_input_envelope"));
        assert!(!decision.contains("EnterPaper"));
        assert!(!adapter.contains("unavailable"));
        // Untrustworthy envelopes stay hard errors, not observations.
        assert!(super::strategy_input_adapter_observation(
            &CollectorAdapterError::InvalidEnvelopeClock,
        ).is_none());
        assert!(super::strategy_input_adapter_observation(
            &CollectorAdapterError::MissingComponents(vec!["ohlcv_history"]),
        ).expect("missing components map").0.contains("\"status\":\"incomplete\""));
    }

    #[test]
    fn unavailable_collector_envelope_is_a_persistable_watch() {
        let missing = ["collector_strategy_input_unavailable"];
        let decision = super::incomplete_strategy_decision_json(&missing);
        assert!(decision.contains("\"action\":\"Watch\""));
        assert!(decision.contains("collector_strategy_input_unavailable"));
        assert!(!decision.contains("EnterPaper"));
    }

    #[test]
    fn empty_candidate_intake_is_not_reported_as_healthy() {
        assert_eq!(
            super::runtime_observation_health(0, None, None, false, false),
            ("degraded", Some("no_fresh_candidate_observations")),
        );
        assert_eq!(
            super::runtime_observation_health(2, None, None, false, false),
            ("healthy", None),
        );
        assert_eq!(
            super::runtime_observation_health(2, Some("candidate_queue_unavailable"), None, false, false),
            ("degraded", Some("candidate_queue_unavailable")),
        );
    }

    #[test]
    fn frozen_or_paused_account_is_never_reported_as_healthy_or_ready() {
        // Audit 2026-12-09 P2-4: a frozen account cannot take new entries,
        // so neither the startup heartbeat nor a cycle heartbeat may claim
        // ready/healthy while it is frozen or paused.
        assert_eq!(
            super::runtime_observation_health(2, None, None, true, false),
            ("degraded", Some("paper_account_entries_frozen")),
        );
        assert_eq!(
            super::runtime_observation_health(2, None, None, false, true),
            ("degraded", Some("paper_strategy_paused")),
        );
        assert_eq!(
            super::startup_heartbeat_status(false, false, true),
            ("ready", None),
        );
        assert_eq!(
            super::startup_heartbeat_status(true, false, true),
            ("degraded", Some("paper_account_entries_frozen_at_startup")),
        );
        assert_eq!(
            super::startup_heartbeat_status(false, true, true),
            ("degraded", Some("paper_strategy_paused_at_startup")),
        );
    }

    #[test]
    fn startup_heartbeat_is_degraded_when_calibration_is_not_ready() {
        // The calibration gate is evaluated before the startup heartbeat
        // is recorded, so the first heartbeat must not claim `ready`
        // while calibration is still unestablished.
        assert_eq!(
            super::startup_heartbeat_status(false, false, false),
            ("degraded", Some("learning_calibration_not_ready_at_startup")),
        );
        assert_eq!(
            super::startup_heartbeat_status(true, false, false),
            ("degraded", Some("paper_account_entries_frozen_at_startup")),
        );
        assert_eq!(
            super::startup_heartbeat_status(false, true, false),
            ("degraded", Some("paper_strategy_paused_at_startup")),
        );
    }

    #[test]
    fn learner_refresh_freeze_fires_only_after_three_consecutive_failures() {
        assert!(!super::learner_refresh_freeze_due(0));
        assert!(!super::learner_refresh_freeze_due(1));
        assert!(!super::learner_refresh_freeze_due(2));
        assert!(super::learner_refresh_freeze_due(3));
        assert!(super::learner_refresh_freeze_due(4));
    }

    #[test]
    fn one_or_two_refresh_failures_do_not_attempt_a_freeze() {
        // Point the client at a port nothing listens on: any freeze
        // attempt would fail loudly, so returning Ok proves no freeze
        // was attempted for the first two consecutive failures.
        let client = PaperLedgerClient::new(
            "http://127.0.0.1:1", &"x".repeat(32), Duration::from_secs(1),
        ).expect("test client builds");
        let failures = super::learner_refresh_failure_checked(
            &client, "test-account-id", 0, "edge_history_changed_during_refresh",
        ).expect("first failure must not freeze");
        assert_eq!(failures, 1);
        let failures = super::learner_refresh_failure_checked(
            &client, "test-account-id", failures, "edge_history_changed_during_refresh",
        ).expect("second failure must not freeze");
        assert_eq!(failures, 2);
        // The third consecutive failure does attempt the freeze, and the
        // refused freeze fails closed with its reason.
        let error = super::learner_refresh_failure_checked(
            &client, "test-account-id", failures, "edge_history_changed_during_refresh",
        ).expect_err("third failure must attempt the freeze");
        assert_eq!(error, "adaptive_learning_history_refresh_failed:paper_freeze_failed:adaptive_learning_history_refresh_failed");
    }

    fn serve_freeze_requests() -> (u16, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let freeze_requests = Arc::new(AtomicUsize::new(0));
        let counted = freeze_requests.clone();
        thread::spawn(move || {
            while let Ok((mut socket, _)) = listener.accept() {
                // Read the full request (headers + Content-Length body)
                // before responding: closing the socket while the client
                // is still writing the freeze body resets the connection
                // and the client reports a read failure.
                let mut received = Vec::new();
                let mut chunk = [0u8; 512];
                let mut header_end = None;
                let mut content_length = 0usize;
                loop {
                    match socket.read(&mut chunk) {
                        Ok(0) | Err(_) => break,
                        Ok(count) => {
                            received.extend_from_slice(&chunk[..count]);
                            if header_end.is_none() {
                                if let Some(pos) = received.windows(4).position(|w| w == b"\r\n\r\n") {
                                    header_end = Some(pos + 4);
                                    let headers = String::from_utf8_lossy(&received[..pos]);
                                    for line in headers.lines() {
                                        if line.to_ascii_lowercase().starts_with("content-length:") {
                                            if let Some((_, v)) = line.split_once(':') {
                                                content_length = v.trim().parse().unwrap_or(0);
                                            }
                                        }
                                    }
                                }
                            }
                            if let Some(end) = header_end {
                                if received.len() >= end + content_length { break; }
                            }
                        }
                    }
                }
                if received.starts_with(b"POST /internal/v1/paper/freeze") {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
                let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
            }
        });
        (port, freeze_requests)
    }

    #[test]
    fn third_consecutive_refresh_failure_freezes_exactly_once() {
        use std::sync::atomic::Ordering;
        let (port, freeze_requests) = serve_freeze_requests();
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            "test-runtime-secret-which-is-longer-than-32-bytes",
            Duration::from_secs(2),
        ).unwrap();
        let failures = super::learner_refresh_failure_checked(
            &client, "test-account-id", 0, "edge_history_changed_during_refresh",
        ).expect("first failure must not freeze");
        let failures = super::learner_refresh_failure_checked(
            &client, "test-account-id", failures, "edge_history_changed_during_refresh",
        ).expect("second failure must not freeze");
        assert_eq!(freeze_requests.load(Ordering::SeqCst), 0);
        let failures = super::learner_refresh_failure_checked(
            &client, "test-account-id", failures, "edge_history_changed_during_refresh",
        ).expect("third failure freezes and the freeze succeeds");
        assert_eq!(failures, 3);
        // The server saw exactly one freeze POST across the three calls.
        assert_eq!(freeze_requests.load(Ordering::SeqCst), 1);
    }

    fn serve_one_calibration_response(body: &'static str) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            if let Ok((mut socket, _)) = listener.accept() {
                let mut received = Vec::new();
                let mut chunk = [0u8; 512];
                loop {
                    match socket.read(&mut chunk) {
                        Ok(0) | Err(_) => break,
                        Ok(count) => {
                            received.extend_from_slice(&chunk[..count]);
                            if received.windows(4).any(|w| w == b"\r\n\r\n") { break; }
                        }
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(), body
                );
                let _ = socket.write_all(response.as_bytes());
            }
        });
        port
    }

    fn calibration_client(port: u16) -> PaperLedgerClient {
        PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            "test-runtime-secret-which-is-longer-than-32-bytes",
            Duration::from_secs(2),
        ).unwrap()
    }

    #[test]
    fn learning_calibration_gate_has_consequences() {
        // Audit 2026-12-09 P1-2: `ready` is a gate, not a log line. A
        // ready calibration reports ready with no error; a not-ready one
        // fails closed with the not-ready reason; an unavailable endpoint
        // fails closed with the refresh-failed reason.
        let port = serve_one_calibration_response(
            r#"{"ready":true,"remaining_seconds":0}"#,
        );
        assert_eq!(
            super::evaluate_learning_calibration(&calibration_client(port)),
            super::LearningCalibrationEvaluation {
                ready: true, calibration_mode_enabled: false,
                bootstrap_lane_open: false, error: None,
            },
        );
        let port = serve_one_calibration_response(
            r#"{"ready":false,"remaining_seconds":3600}"#,
        );
        assert_eq!(
            super::evaluate_learning_calibration(&calibration_client(port)),
            super::LearningCalibrationEvaluation {
                ready: false, calibration_mode_enabled: false,
                bootstrap_lane_open: false,
                error: Some("learning_calibration_not_ready".to_string()),
            },
        );
        // No server listening: the refresh fails and the gate stays closed.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = listener.local_addr().unwrap().port();
        drop(listener);
        assert_eq!(
            super::evaluate_learning_calibration(&calibration_client(closed_port)),
            super::LearningCalibrationEvaluation {
                ready: false, calibration_mode_enabled: false,
                bootstrap_lane_open: false,
                error: Some("learning_calibration_refresh_failed".to_string()),
            },
        );
    }

    #[test]
    fn learning_calibration_read_parses_calibration_mode() {
        // PAPER calibration mode (D1) rides in the same payload: an enabled
        // mode is visible to the daemon, a missing object reads as disabled
        // (fail-closed), and the mode never flips the readiness gate.
        let port = serve_one_calibration_response(
            r#"{"ready":false,"remaining_seconds":3600,"calibration_mode":{"enabled":true,"max_trades":30,"trades_opened":0}}"#,
        );
        let evaluation = super::evaluate_learning_calibration(&calibration_client(port));
        assert!(!evaluation.ready);
        assert!(evaluation.calibration_mode_enabled);
        assert!(!evaluation.bootstrap_lane_open);
        assert_eq!(evaluation.error, Some("learning_calibration_not_ready".to_string()));
        let port = serve_one_calibration_response(
            r#"{"ready":true,"remaining_seconds":0}"#,
        );
        let evaluation = super::evaluate_learning_calibration(&calibration_client(port));
        assert!(evaluation.ready);
        assert!(!evaluation.calibration_mode_enabled);
        assert!(!evaluation.bootstrap_lane_open);
        assert_eq!(evaluation.error, None);
        // Bootstrap lane (P3): lane_open inside calibration_mode.bootstrap
        // is honoured only together with the calibration flag; a lane_open
        // claim without calibration, or without the bootstrap object,
        // reads as closed.
        let port = serve_one_calibration_response(
            r#"{"ready":true,"remaining_seconds":0,"calibration_mode":{"enabled":true,"bootstrap":{"lane_open":true}}}"#,
        );
        let evaluation = super::evaluate_learning_calibration(&calibration_client(port));
        assert!(evaluation.calibration_mode_enabled);
        assert!(evaluation.bootstrap_lane_open);
        let port = serve_one_calibration_response(
            r#"{"ready":true,"remaining_seconds":0,"calibration_mode":{"enabled":false,"bootstrap":{"lane_open":true}}}"#,
        );
        let evaluation = super::evaluate_learning_calibration(&calibration_client(port));
        assert!(!evaluation.bootstrap_lane_open);
        let port = serve_one_calibration_response(
            r#"{"ready":true,"remaining_seconds":0,"calibration_mode":{"enabled":true,"bootstrap":{"lane_open":false}}}"#,
        );
        let evaluation = super::evaluate_learning_calibration(&calibration_client(port));
        assert!(!evaluation.bootstrap_lane_open);
    }

    #[test]
    fn heartbeat_error_is_reduced_to_a_safe_code_prefix() {
        assert_eq!(super::safe_heartbeat_error("candidate_queue_fetch: bearer secret"), "candidate_queue_fetch");
        assert_eq!(super::safe_heartbeat_error("unsafe value with spaces"), "unsafevaluewithspaces");
        assert_eq!(super::safe_heartbeat_error(""), "runtime_degraded");
    }

    #[test]
    fn preselection_id_changes_when_readiness_evidence_changes() {
        let base = super::preselection_observation_id(
            "Mint111111111111111111111111111111111111", "awaiting_evidence",
            20, 3, 2, 1, 4, Some(1000), 1796417934882,
            r#"{"provider_a":"fresh","provider_b":"fresh"}"#, r#"["onchain_graph"]"#,
            "null", "null",
        );
        let changed = super::preselection_observation_id(
            "Mint111111111111111111111111111111111111", "awaiting_evidence",
            20, 3, 2, 1, 4, Some(1000), 1796417934882,
            r#"{"provider_a":"fresh","provider_b":"stale"}"#, r#"["onchain_graph"]"#,
            "null", "null",
        );
        assert_ne!(base, changed);
    }

    #[test]
    fn heartbeat_error_classifies_safe_internal_api_failures() {
        assert_eq!(
            super::safe_heartbeat_error("candidate_watch_observation_persist:internal paper API returned HTTP 409: strategy_observation_idempotency_conflict"),
            "candidate_observation_idempotency_conflict",
        );
        assert_eq!(
            super::safe_heartbeat_error("candidate_watch_observation_persist:internal paper API returned HTTP 400: invalid_internal_strategy_observation"),
            "candidate_observation_http_400_invalid",
        );
    }

    #[test]
    fn heartbeat_error_classifies_candidate_persistence_transport_failures() {
        assert_eq!(
            super::safe_heartbeat_error("candidate_decision_persist:internal runtime connect: private-host:443"),
            "candidate_api_connect_failure",
        );
        assert_eq!(
            super::safe_heartbeat_error("candidate_decision_persist:internal runtime read timeout: sensitive detail"),
            "candidate_api_read_timeout",
        );
        assert_eq!(
            super::safe_heartbeat_error("candidate_decision_persist:malformed internal HTTP response"),
            "candidate_api_malformed_response",
        );
        assert_eq!(
            super::safe_heartbeat_error("candidate_decision_persist:invalid strategy observation payload"),
            "candidate_observation_payload_invalid",
        );
    }

    #[test]
    fn calibration_refresh_failure_log_names_the_endpoint() {
        assert_eq!(
            super::calibration_refresh_failure_log("internal runtime read: Resource temporarily unavailable (os error 11)"),
            "paper_runtime_learning_calibration_refresh_failed=candidate_api_read_failure;endpoint=/internal/v1/runtime/calibration",
        );
    }

    #[test]
    fn successful_learning_refresh_does_not_claim_entries_frozen() {
        // Audit 2026-12-09 P2-5: the refresh succeeded, so the log must
        // not claim entries were frozen on error.
        let log = super::adaptive_learning_refreshed_log(3, 42);
        assert!(log.contains("\"event\":\"adaptive_learning_refreshed\""));
        assert!(log.contains("\"new_closed_outcomes\":3"));
        assert!(log.contains("\"total_closed_outcomes\":42"));
        assert!(log.contains("\"entries_frozen_on_error\":false"));
        assert!(!log.contains("\"entries_frozen_on_error\":true"));
    }

    #[test]
    fn refused_freeze_is_a_loud_error_not_a_silent_ignore() {
        // Audit 2026-12-09 P1-5: a freeze the API refuses must fail
        // closed with its reason, never `let _ =` it away. Point the
        // client at a port nothing listens on so the freeze is refused.
        let client = PaperLedgerClient::new(
            "http://127.0.0.1:1", &"x".repeat(32), Duration::from_secs(1),
        ).expect("test client builds");
        let error = super::freeze_account_checked(
            &client, "test-account-id", "test_freeze_refused",
        ).expect_err("refused freeze must error");
        assert_eq!(error, "paper_freeze_failed:test_freeze_refused");
    }

    #[test]
    fn audit_copy_renames_gate_metadata_without_mutating_typed_source() {
        let source = r#"{"entry_authorization_supported":false,"components":{"market":{"status":"fresh"}}}"#;
        let audit = super::audit_safe_collector_envelope(source);
        assert!(source.contains("\"entry_authorization_supported\":false"));
        assert!(audit.contains("\"entry_gate_supported\":false"));
        assert!(!audit.contains("entry_authorization_supported"));
        assert!(audit.contains("\"components\":{"));
    }

    #[test]
    fn nested_readiness_audit_copy_renames_non_secret_authorization_metadata() {
        let source = r#"{"entry_authorization_supported":false,"nested":{"market":"fresh"}}"#;
        let audit = super::audit_safe_collector_envelope(source);
        let wrapped = format!(r#"{{"base":{},"collector_envelope":{}}}"#, audit, audit);
        assert!(source.contains("entry_authorization_supported"));
        assert!(!wrapped.contains("entry_authorization_supported"));
        assert!(wrapped.contains("entry_gate_supported"));
        assert!(wrapped.contains("\"collector_envelope\""));
    }

    #[test]
    fn pumpswap_localnet_intent_gate_is_independent_of_jupiter_assessment() {
        let entry = r#"{ "action":"EnterPaperResearch" }"#;
        let pumpswap = r#"{ "venue":"pumpswap", "quote_model_eligible":true }"#;
        // Jupiter evidence is deliberately not an input to this gate.
        assert!(super::pumpswap_localnet_intent_eligible(entry, pumpswap));
    }

    #[test]
    fn pumpswap_localnet_intent_gate_rejects_watch_and_ineligible_quote() {
        let watch = r#"{ "action":"Watch" }"#;
        let entry = r#"{ "action":"EnterPaper" }"#;
        let pumpswap = r#"{ "venue":"pumpswap", "quote_model_eligible":false }"#;
        assert!(!super::pumpswap_localnet_intent_eligible(watch, pumpswap));
        assert!(!super::pumpswap_localnet_intent_eligible(entry, pumpswap));
    }

    #[test]
    fn candidate_observation_id_changes_when_jupiter_quote_assessment_changes() {
        let first = "mint|watch|20|2|1|1|5|Some(1000)|123|ready|[]|null|watch_decision|quote_id_1_age_10";
        let refreshed = "mint|watch|20|2|1|1|5|Some(1000)|123|ready|[]|null|watch_decision|quote_id_2_age_12";
        assert_ne!(
            super::candidate_observation_id_from_fingerprint(first),
            super::candidate_observation_id_from_fingerprint(refreshed),
        );
    }

    #[test]
    fn paper_risk_budget_scales_with_conservative_account_equity_and_exposure() {
        let snapshot = r#"{
            "reconciliation":"passed","source":"postgresql_fill_ledger",
            "account":{"account_mode":"research","paused":false,"entries_frozen":false,"max_open_positions":5,
                "max_single_position_fraction":"0.10","max_aggregate_exposure_fraction":"0.60",
                "risk_fraction":"0.01","stop_distance_fraction":"0.10"},
            "risk":{"equity_realized_only_sol":"1.0","estimated_available_capital_sol":"0.50",
                "open_cost_basis_exposure_sol":"0.10","daily_realized_pnl_24h_sol":"0",
                "open_position_count":0,"mark_to_market_available":false,
                "risk_snapshot_completeness":"partial"}
        }"#;
        let budget = super::assess_paper_risk_budget(snapshot, 100_000_000)
            .expect("0.1 SOL quote is within 1 SOL account's 0.1 SOL single-trade cap");
        assert!((budget.max_position_sol - 0.10).abs() < 1e-9);
        assert!((budget.requested_quote_sol - 0.10).abs() < 1e-9);
        assert!(super::assess_paper_risk_budget(snapshot, 100_000_001).is_err());
    }

    #[test]
    fn paper_risk_budget_fails_closed_on_partial_or_frozen_account_state() {
        let frozen = r#"{
            "reconciliation":"passed","source":"postgresql_fill_ledger",
            "account":{"account_mode":"research","paused":false,"entries_frozen":true,"max_open_positions":5,
                "max_single_position_fraction":"0.10","max_aggregate_exposure_fraction":"0.60",
                "risk_fraction":"0.01","stop_distance_fraction":"0.10"},
            "risk":{"equity_realized_only_sol":"1.0","estimated_available_capital_sol":"0.50",
                "open_cost_basis_exposure_sol":"0.10","daily_realized_pnl_24h_sol":"0",
                "open_position_count":0,"mark_to_market_available":false,
                "risk_snapshot_completeness":"partial"}
        }"#;
        assert_eq!(
            super::assess_paper_risk_budget(frozen, 10_000_000),
            Err("paper_account_paused_or_frozen"),
        );
        let unreconciled = frozen.replace("\"reconciliation\":\"passed\"", "\"reconciliation\":\"failed\"");
        assert_eq!(
            super::assess_paper_risk_budget(&unreconciled, 10_000_000),
            Err("paper_account_snapshot_not_reconciled"),
        );
    }

    #[test]
    fn paper_risk_budget_blocks_daily_loss_and_open_position_limit() {
        let base = r#"{
            "reconciliation":"passed","source":"postgresql_fill_ledger",
            "account":{"account_mode":"research","paused":false,"entries_frozen":false,
                "max_open_positions":5,"max_single_position_fraction":"0.10",
                "max_aggregate_exposure_fraction":"0.60","risk_fraction":"0.01",
                "stop_distance_fraction":"0.10"},
            "risk":{"equity_realized_only_sol":"1.0","estimated_available_capital_sol":"0.50",
                "open_cost_basis_exposure_sol":"0.10","daily_realized_pnl_24h_sol":"0",
                "open_position_count":0,"mark_to_market_available":false,
                "risk_snapshot_completeness":"partial"}
        }"#;
        let daily_loss = base.replace("\"daily_realized_pnl_24h_sol\":\"0\"", "\"daily_realized_pnl_24h_sol\":\"-0.02\"");
        assert_eq!(
            super::assess_paper_risk_budget(&daily_loss, 10_000_000),
            Err("paper_daily_loss_limit_reached"),
        );
        let max_positions = base.replace("\"open_position_count\":0", "\"open_position_count\":5");
        assert_eq!(
            super::assess_paper_risk_budget(&max_positions, 10_000_000),
            Err("paper_open_position_limit_reached"),
        );
    }

    #[test]
    fn monotonic_alignment_requires_matching_boot_and_time_namespace() {
        assert_eq!(
            super::monotonic_clock_alignment_status(
                Some("boot-a"), Some("time:[42]"),
                Some("boot-a"), Some("time:[42]")),
            "same_boot_and_time_namespace",
        );
        assert_eq!(
            super::monotonic_clock_alignment_status(
                Some("boot-a"), Some("time:[42]"),
                Some("boot-b"), Some("time:[42]")),
            "boot_id_mismatch",
        );
        assert_eq!(
            super::monotonic_clock_alignment_status(
                Some("boot-a"), Some("time:[42]"),
                Some("boot-a"), Some("time:[99]")),
            "time_namespace_mismatch",
        );
        assert_eq!(
            super::monotonic_clock_alignment_status(
                None, Some("time:[42]"), Some("boot-a"), Some("time:[42]")),
            "clock_alignment_unknown",
        );
    }

    #[test]
    fn signature_receive_to_decision_uses_shared_boot_and_time_namespace_clock() {
        let trace = r#"[
            {"signature":"5igNatureABC","slot":123,"provider_observations":[
                {"provider_id":"publicnode","stream_received_monotonic_ns":1000000000,
                 "host_boot_id":"boot-a","time_namespace_id":"time:[42]"}
            ]}
        ]"#;
        let aligned = super::build_event_receive_to_decision_json(
            trace, Some("boot-a"), Some("time:[42]"), Some(1_005_123_000));
        assert!(aligned.contains("\"receive_to_decision_us\":5123"));
        assert!(aligned.contains("\"clock_alignment_status\":\"same_boot_and_time_namespace\""));
    }

    #[test]
    fn signature_receive_to_decision_fails_closed_on_clock_mismatch() {
        let trace = r#"[
            {"signature":"5igNatureABC","slot":123,"provider_observations":[
                {"provider_id":"publicnode","stream_received_monotonic_ns":1000000000,
                 "host_boot_id":"boot-a","time_namespace_id":"time:[42]"}
            ]}
        ]"#;
        let boot_mismatch = super::build_event_receive_to_decision_json(
            trace, Some("boot-b"), Some("time:[42]"), Some(1_005_123_000));
        assert!(boot_mismatch.contains("\"receive_to_decision_us\":null"));
        assert!(boot_mismatch.contains("\"clock_alignment_status\":\"boot_id_mismatch\""));
        let namespace_mismatch = super::build_event_receive_to_decision_json(
            trace, Some("boot-a"), Some("time:[99]"), Some(1_005_123_000));
        assert!(namespace_mismatch.contains("\"receive_to_decision_us\":null"));
        assert!(namespace_mismatch.contains("\"clock_alignment_status\":\"time_namespace_mismatch\""));
    }

    #[test]
    fn signature_receive_to_decision_marks_missing_anchor_unknown() {
        let trace = r#"[{"signature":"5igNatureABC","slot":123,"provider_observations":[
            {"provider_id":"publicnode","stream_received_monotonic_ns":null,
             "host_boot_id":null,"time_namespace_id":null}
        ]}]"#;
        let result = super::build_event_receive_to_decision_json(
            trace, Some("boot-a"), Some("time:[42]"), Some(1_005_123_000));
        assert!(result.contains("\"receive_to_decision_us\":null"));
        assert!(result.contains("\"clock_alignment_status\":\"receive_anchor_missing\""));
    }

    #[test]
    fn launch_slot_coverage_object_is_preserved_as_structured_json() {
        let envelope = r#"{"launch_slot_coverage":{"status":"incomplete","complete_count":2,"incomplete_count":1,"missing_count":0,"slots":[{"offset":2,"slot":102,"status":"incomplete","gap_reason":"provider_block_disagreement"}]}}"#;
        let coverage = super::json_raw_value(envelope, "launch_slot_coverage").unwrap();
        assert!(coverage.starts_with('{') && coverage.ends_with('}'));
        assert!(coverage.contains("\"provider_block_disagreement\""));
        assert!(coverage.contains("\"slot\":102"));
    }

    #[test]
    fn cycle_account_snapshot_fetches_once_and_caches_failure() {
        // Batch 4: one account snapshot per candidate cycle, shared
        // by every entry candidate; failure is cached fail-closed
        // instead of retried per candidate.
        let mut cache = super::CycleAccountSnapshot::new();
        let mut fetches = 0;
        for expected_from_cache in [false, true, true] {
            let (result, from_cache, _age_us) = cache.get_or_fetch(|| {
                fetches += 1;
                Ok("{\"reconciliation\":\"passed\"}".to_string())
            });
            assert_eq!(result, Ok("{\"reconciliation\":\"passed\"}"));
            assert_eq!(from_cache, expected_from_cache);
        }
        assert_eq!(fetches, 1);
        assert_eq!(cache.fetch_count, 1);

        let mut failing = super::CycleAccountSnapshot::new();
        let mut attempts = 0;
        for _ in 0..3 {
            let (result, _, _) = failing.get_or_fetch(|| {
                attempts += 1;
                Err("api_down".to_string())
            });
            assert_eq!(result, Err("api_down"));
        }
        assert_eq!(attempts, 1);
    }

    #[test]
    fn decision_to_intent_log_line_names_stage_venue_and_duration() {
        let line = super::decision_to_intent_log_line(
            "trace-1", "pumpswap", 12_345, "obs-1");
        assert!(line.contains("stage=decision_to_intent"));
        assert!(line.contains("venue=pumpswap"));
        assert!(line.contains("duration_us=12345"));
        assert!(line.contains("observation_id=obs-1"));
    }

    #[test]
    fn hot_persist_intent_join_merges_intent_and_failure_accounting() {
        // Spawned hot jobs keep the inline path's funnel/error
        // accounting when joined at cycle end.
        let ok = std::thread::spawn(|| Ok(super::HotPersistIntentOutcome {
            intent_queued: true,
            decision_to_intent_us: Some(999),
        }));
        let failed = std::thread::spawn(|| {
            Err::<super::HotPersistIntentOutcome, String>(
                "candidate_decision_persist:api_down".to_string())
        });
        let mut hot_funnel = super::DecisionFunnel::default();
        let mut cycle_funnel = super::DecisionFunnel::default();
        let mut first_error = None;
        let mut samples = Vec::new();
        super::join_hot_persist_intent_jobs(
            vec![ok, failed], &mut hot_funnel, &mut cycle_funnel,
            &mut first_error, &mut samples);
        assert_eq!(samples, vec![999]);
        assert_eq!(
            hot_funnel.stage_count(super::FunnelStage::LocalnetIntentQueued), 1);
        assert_eq!(
            cycle_funnel.stage_count(super::FunnelStage::LocalnetIntentQueued), 1);
        assert_eq!(
            first_error.as_deref(),
            Some("candidate_decision_persist:api_down"));
    }

    #[test]
    fn runtime_heartbeat_file_touch_writes_mtime_marker() {
        let path = std::env::temp_dir().join(format!(
            "pumppilot-heartbeat-test-{}", std::process::id()));
        std::env::set_var("PAPER_RUNTIME_HEARTBEAT_FILE", &path);
        super::touch_runtime_heartbeat_file();
        std::env::remove_var("PAPER_RUNTIME_HEARTBEAT_FILE");
        let written = std::fs::read_to_string(&path)
            .expect("heartbeat file written");
        assert!(written.parse::<u64>().is_ok());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rejects_missing_or_non_array_candidates() {
        assert!(candidate_objects(r#"{"candidates": null}"#).is_err());
        assert!(candidate_objects(r#"{"other": []}"#).is_err());
    }
}
