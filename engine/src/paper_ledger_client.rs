//! Rust-side client for the authenticated internal paper-ledger API.
//!
//! This client is intended for private service-to-service traffic inside the
//! collector network. It deliberately supports plain HTTP only; never point it
//! at an internet-facing endpoint. The API's HMAC secret must remain server-side.
use crate::paper_execution::{PaperCloseRequest, PaperFill, PaperOpenRequest, PaperPosition, PaperSide};
use crate::strategy::EntryAction;
use crate::paper_execution::PaperRecoverySnapshot;
use crate::paper_snapshot::{parse_recovery_snapshot, parse_edge_history_page, parse_market_context, parse_position_controller_state, parse_exit_engine_state, parse_ohlcv_history, parse_jupiter_round_trip_quote, parse_curve_round_trip_quote, parse_jupiter_position_exit_quote, parse_learner_snapshot, parse_exit_reliability, parse_quant_research_evidence, ExitReliabilityEvidence, ExitReliabilitySnapshot, QuantResearchEvidence, PaperEdgeHistoryPage, MarketContextSnapshot, PaperPositionControllerState, PaperExitEngineState, OhlcvHistory, JupiterRoundTripQuote, CurveRoundTripQuote, JupiterPositionExitQuote, LearnerSnapshot};
use std::fmt;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_REQUEST_BYTES: usize = 64 * 1024;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
/// Bounds for the versioned learner snapshot only. The snapshot carries
/// the full dedup set, so it legitimately exceeds the 64 KiB request /
/// 1 MiB response budgets of every other internal call. The server
/// enforces the same 10 MiB cap, so this cannot be used to smuggle an
/// unbounded payload through the client.
const MAX_LEARNER_SNAPSHOT_BYTES: usize = 10 * 1024 * 1024;
static NONCE_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
pub struct PaperLedgerClientError(pub String);

impl fmt::Display for PaperLedgerClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for PaperLedgerClientError {}

#[derive(Clone, Debug)]
pub struct PaperLedgerClient {
    host: String,
    port: u16,
    authority: String,
    secret: Vec<u8>,
    timeout: Duration,
}

impl PaperLedgerClient {
    /// Evaluate and persist the temporary runtime learning-calibration gate.
    pub fn runtime_calibration_status(&self) -> Result<String, PaperLedgerClientError> {
        self.send("GET", "/internal/v1/runtime/calibration", b"")
    }

    /// Configure an internal Docker-network URL such as http://api:8080.
    /// TLS is intentionally not implemented here: this client must stay on a
    /// private service network, never a public or mobile-facing route.
    pub fn new(base_url: &str, secret: &str, timeout: Duration) -> Result<Self, PaperLedgerClientError> {
        if secret.as_bytes().len() < 32 {
            return Err(PaperLedgerClientError("internal paper secret must be at least 32 bytes".into()));
        }
        let authority = base_url.strip_prefix("http://")
            .ok_or_else(|| PaperLedgerClientError("internal runtime URL must use private-network http://".into()))?;
        if authority.is_empty() || authority.chars().any(|ch| matches!(ch, '/' | '?' | '#' | '@')) {
            return Err(PaperLedgerClientError("invalid internal runtime authority".into()));
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((host, port_text)) if !host.is_empty() => {
                let port = port_text.parse::<u16>()
                    .map_err(|_| PaperLedgerClientError("invalid internal runtime port".into()))?;
                if port == 0 { return Err(PaperLedgerClientError("invalid internal runtime port".into())); }
                (host.to_string(), port)
            }
            _ => (authority.to_string(), 8080),
        };
        if host.is_empty() || !host.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-') {
            return Err(PaperLedgerClientError("invalid internal runtime host".into()));
        }
        if timeout.is_zero() {
            return Err(PaperLedgerClientError("internal runtime timeout must be positive".into()));
        }
        Ok(Self {
            host,
            port,
            authority: authority.to_string(),
            secret: secret.as_bytes().to_vec(),
            timeout,
        })
    }

    /// Persist an entry before committing the candidate PaperBook to memory.
    /// If the response is lost after the database commit, retrying the same
    /// idempotency key replays the original fill and remains safe.
    /// Persist every evaluated candidate, including Watch and Reject, before any paper action.
    /// Persist authenticated runtime liveness and per-cycle PAPER progress counters.
    /// Counters for candidate observations, imports, closes and directives are deltas for
    /// this cycle; the API accumulates them while keeping learner/restore counts monotonic.
    pub fn record_runtime_heartbeat(
        &self,
        account_id: &str,
        instance_id: &str,
        status: &str,
        started_at_ms: u64,
        heartbeat_at_ms: u64,
        cycle: u64,
        restored_positions: u32,
        restored_closed_outcomes: u64,
        learner_samples: u64,
        candidate_observations: u64,
        local_roundtrips_imported: u64,
        new_closed_outcomes: u64,
        directives_persisted: u64,
        last_error: Option<&str>,
    ) -> Result<(), PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64
            || instance_id.is_empty() || instance_id.len() > 64
            || !matches!(status, "ready" | "healthy" | "degraded")
            || started_at_ms == 0 || heartbeat_at_ms < started_at_ms
            || last_error.map(|value| value.len() > 160).unwrap_or(false) {
            return Err(PaperLedgerClientError("invalid paper runtime heartbeat".into()));
        }
        let error_json = last_error
            .map(|value| format!("\"{}\"", escape_json(value)))
            .unwrap_or_else(|| "null".into());
        let body = format!(
            "{{\"account_id\":\"{}\",\"instance_id\":\"{}\",\"status\":\"{}\",\"started_at_ms\":{},\"heartbeat_at_ms\":{},\"cycle\":{},\"restored_positions\":{},\"restored_closed_outcomes\":{},\"learner_samples\":{},\"candidate_observations\":{},\"local_roundtrips_imported\":{},\"new_closed_outcomes\":{},\"directives_persisted\":{},\"last_error\":{}}}",
            escape_json(account_id), escape_json(instance_id), status, started_at_ms,
            heartbeat_at_ms, cycle, restored_positions, restored_closed_outcomes,
            learner_samples, candidate_observations, local_roundtrips_imported,
            new_closed_outcomes, directives_persisted, error_json
        );
        self.send("POST", "/internal/v1/paper/runtime-heartbeat", body.as_bytes())?;
        Ok(())
    }

    pub fn record_strategy_observation(
        &self,
        account_id: &str,
        request: &PaperOpenRequest,
        evidence_json: &str,
        engine_version: &str,
        observed_at_ms: u64,
    ) -> Result<String, PaperLedgerClientError> {
        if request.idempotency_key.is_empty() || request.idempotency_key.len() > 128
            || request.mint.is_empty() || request.mint.len() > 128
            || engine_version.is_empty() || engine_version.len() > 64
            || observed_at_ms == 0 || !is_json_object(evidence_json) {
            return Err(PaperLedgerClientError("invalid strategy observation payload".into()));
        }
        validate_decision_labels(&request.decision)?;
        let action = match request.decision.action {
            EntryAction::Reject => "Reject",
            EntryAction::Watch => "Watch",
            EntryAction::EnterPaper => "EnterPaper",
            EntryAction::EnterPaperResearch => "EnterPaperResearch",
        };
        let reasons = request.decision.reasons.iter()
            .map(|reason| format!("\"{}\"", escape_json(reason)))
            .collect::<Vec<_>>().join(",");
        let decision_json = format!(
            "{{\"action\":\"{}\",\"score\":{},\"research_mode\":{},\"calibration_mode\":{},\"stages_passed\":{},\"stages_total\":{},\"reasons\":[{}]{}}}",
            action, request.decision.score, request.decision.research_mode,
            request.decision.calibration_mode,
            request.decision.stages_passed, request.decision.stages_total, reasons,
            decision_labels_json(&request.decision)
        );
        let body = format!(
            "{{\"account_id\":\"{}\",\"observation_id\":\"{}\",\"mint\":\"{}\",\"decision\":{},\"evidence\":{},\"engine_version\":\"{}\",\"observed_at_ms\":{}}}",
            escape_json(account_id), escape_json(&request.idempotency_key),
            escape_json(&request.mint), decision_json, evidence_json,
            escape_json(engine_version), observed_at_ms
        );
        self.send("POST", "/internal/v1/paper/observation", body.as_bytes())
    }

    pub fn record_entry(
        &self,
        account_id: &str,
        request: &PaperOpenRequest,
        fill: &PaperFill,
        position: &PaperPosition,
        evidence_json: &str,
        engine_version: &str,
    ) -> Result<String, PaperLedgerClientError> {
        if fill.side != PaperSide::Buy || position.closed
            || position.position_id != request.idempotency_key
            || position.mint != request.mint
            || position.research_mode != request.decision.research_mode
            || !is_json_object(evidence_json) {
            return Err(PaperLedgerClientError("inconsistent paper entry persistence payload".into()));
        }
        validate_decision_labels(&request.decision)?;
        let action = match request.decision.action {
            EntryAction::EnterPaper => "EnterPaper",
            EntryAction::EnterPaperResearch => "EnterPaperResearch",
            _ => return Err(PaperLedgerClientError("strategy decision does not authorize paper entry".into())),
        };
        let reasons = request.decision.reasons.iter()
            .map(|reason| format!("\"{}\"", escape_json(reason)))
            .collect::<Vec<_>>().join(",");
        let decision_json = format!(
            "{{\"action\":\"{}\",\"score\":{},\"research_mode\":{},\"calibration_mode\":{},\"stages_passed\":{},\"stages_total\":{},\"reasons\":[{}]{}}}",
            action, request.decision.score, request.decision.research_mode,
            request.decision.calibration_mode,
            request.decision.stages_passed, request.decision.stages_total, reasons,
            decision_labels_json(&request.decision)
        );
        let request_json = format!(
            "{{\"idempotency_key\":\"{}\",\"mint\":\"{}\",\"entry_quote_price\":{},\"quote_age_ms\":{},\"quote_fresh\":{},\"fill_fraction\":{},\"fee_fraction\":{},\"slippage_fraction\":{}}}",
            escape_json(&request.idempotency_key), escape_json(&request.mint),
            number(request.entry_quote_price)?, request.quote_age_ms, request.quote_fresh,
            number(request.fill_fraction)?, number(request.fee_fraction)?, number(request.slippage_fraction)?
        );
        let fill_json = format!(
            "{{\"filled_size_sol\":{},\"token_quantity\":{},\"effective_price\":{},\"fee_sol\":{},\"slippage_fraction\":{},\"partial\":{}}}",
            number(fill.filled_size_sol)?, number(fill.token_quantity)?,
            number(fill.effective_price)?, number(fill.fee_sol)?,
            number(request.slippage_fraction)?, fill.partial
        );
        let position_json = position_json(position)?;
        let body = format!(
            "{{\"account_id\":\"{}\",\"decision\":{},\"evidence\":{},\"request\":{},\"fill\":{},\"position\":{},\"engine_version\":\"{}\"}}",
            escape_json(account_id), decision_json, evidence_json, request_json,
            fill_json, position_json, escape_json(engine_version)
        );
        self.send("POST", "/internal/v1/paper/entry", body.as_bytes())
    }

    /// Persist a partial or full exit before committing the candidate PaperBook.
    pub fn record_exit(
        &self,
        account_id: &str,
        request: &PaperCloseRequest,
        fill: &PaperFill,
        position: &PaperPosition,
    ) -> Result<String, PaperLedgerClientError> {
        if fill.side != PaperSide::Sell || fill.position_id != request.position_id
            || position.position_id != request.position_id {
            return Err(PaperLedgerClientError("inconsistent paper exit persistence payload".into()));
        }
        let exit_reason_json = request.exit_reason
            .map(|reason| format!(",\"exit_reason\":\"{}\"", reason.as_str()))
            .unwrap_or_default();
        // Persist the provenance of modelled PAPER exits separately from
        // locally confirmed validator round trips.
        let exit_context_json = "{\"source\":\"conservative_jupiter_quote_paper_model\",\"model_only\":true,\"quote_only\":true,\"transaction_built\":false,\"simulated\":false,\"execution_ready\":false,\"live_execution_authorized\":false,\"slippage_reserve_bps\":50}";
        let request_json = format!(
            "{{\"idempotency_key\":\"{}\",\"exit_quote_price\":{},\"quote_age_ms\":{},\"quote_fresh\":{},\"close_fraction\":{},\"fee_fraction\":{},\"slippage_fraction\":{},\"exit_context\":{}{} }}",
            escape_json(&request.idempotency_key), number(request.exit_quote_price)?,
            request.quote_age_ms, request.quote_fresh, number(request.close_fraction)?,
            number(request.fee_fraction)?, number(request.slippage_fraction)?,
            exit_context_json, exit_reason_json
        );
        let fill_json = format!(
            "{{\"filled_size_sol\":{},\"token_quantity\":{},\"effective_price\":{},\"fee_sol\":{},\"slippage_fraction\":{},\"realized_net_pnl_sol\":{}}}",
            number(fill.filled_size_sol)?, number(fill.token_quantity)?,
            number(fill.effective_price)?, number(fill.fee_sol)?,
            number(request.slippage_fraction)?, number(fill.realized_net_pnl_sol)?
        );
        let body = format!(
            "{{\"account_id\":\"{}\",\"position_id\":\"{}\",\"request\":{},\"fill\":{},\"position\":{}}}",
            escape_json(account_id), escape_json(&request.position_id), request_json,
            fill_json, position_json(position)?
        );
        self.send("POST", "/internal/v1/paper/exit", body.as_bytes())
    }

    /// Retrieve the PostgreSQL snapshot and run server-side fill reconciliation.
    /// Fetch the latest server-computed health state for the strategy account.
    pub fn strategy_health_status(&self, account_id: &str) -> Result<String, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 {
            return Err(PaperLedgerClientError("invalid strategy health account id".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid strategy health account id".into()));
        }
        let path = format!("/internal/v1/paper/accounts/{}/strategy-health", safe_id);
        let body = self.send("GET", &path, b"")?;
        for status in ["critical", "degraded", "healthy", "insufficient_data"] {
            if body.contains(&format!("\"status\":\"{}\" ", status))
                || body.contains(&format!("\"status\":\"{}\"", status)) {
                return Ok(status.to_string());
            }
        }
        Err(PaperLedgerClientError("invalid strategy health response".into()))
    }

    /// Fetch only exact dual-provider confirmed Pump TradeEvents. This is observation
    /// evidence; callers must not treat it as a quote or execution authorization.
    pub fn confirmed_trade_events(
        &self, after: Option<(u64, u64, u32)>, limit: u16,
    ) -> Result<String, PaperLedgerClientError> {
        if !(1..=500).contains(&limit) {
            return Err(PaperLedgerClientError("invalid confirmed TradeEvent page limit".into()));
        }
        let mut path = format!("/internal/v1/runtime/trade-events?limit={}", limit);
        if let Some((slot, transaction_index, event_index)) = after {
            path.push_str(&format!(
                "&after_slot={}&after_transaction_index={}&after_event_index={}",
                slot, transaction_index, event_index
            ));
        }
        self.send("GET", &path, b"")
    }

    /// Append a validated dual-provider page to the durable journal and advance
    /// its cursor atomically on the collector side. events_json must be a JSON
    /// array produced by the strict feed decoder, not arbitrary caller data.
    pub fn persist_trade_event_batch(
        &self, runtime_id: &str, events_json: &str,
        cursor: (u64, u64, u32),
    ) -> Result<String, PaperLedgerClientError> {
        if runtime_id.is_empty() || runtime_id.len() > 96
            || !runtime_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || !is_json_array(events_json) {
            return Err(PaperLedgerClientError("invalid TradeEvent journal batch".into()));
        }
        let body = format!(
            "{{\"runtime_id\":\"{}\",\"events\":{},\"cursor\":{{\"slot\":{},\"transaction_index\":{},\"event_index\":{}}}}}",
            escape_json(runtime_id), events_json, cursor.0, cursor.1, cursor.2,
        );
        self.send("POST", "/internal/v1/runtime/trade-events/journal", body.as_bytes())
    }

    /// Read the durable journal from a keyset cursor. On every daemon start,
    /// replay from the beginning to reconstruct the in-memory CurveMirror;
    /// never resume from the ingest cursor with an empty mirror.
    pub fn trade_event_journal_page(
        &self, runtime_id: &str, after: Option<(u64, u64, u32)>, limit: u16,
    ) -> Result<String, PaperLedgerClientError> {
        if runtime_id.is_empty() || runtime_id.len() > 96
            || !runtime_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || !(1..=500).contains(&limit) {
            return Err(PaperLedgerClientError("invalid TradeEvent journal read".into()));
        }
        let mut path = format!(
            "/internal/v1/runtime/trade-events/journal?runtime_id={}&limit={}",
            runtime_id, limit,
        );
        if let Some((slot, transaction_index, event_index)) = after {
            path.push_str(&format!(
                "&after_slot={}&after_transaction_index={}&after_event_index={}",
                slot, transaction_index, event_index
            ));
        }
        self.send("GET", &path, b"")
    }

    /// Read the bounded latest-per-mint snapshot used to restore CurveMirror.
    /// The endpoint returns a stable ingest cursor so callers can reject a
    /// snapshot that changed while its keyset pages were being read.
    pub fn trade_event_mirror_state_page(
        &self, runtime_id: &str, after_mint: Option<&str>, limit: u16,
    ) -> Result<String, PaperLedgerClientError> {
        if runtime_id.is_empty() || runtime_id.len() > 96
            || !runtime_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || !(1..=500).contains(&limit)
            || after_mint.map(|mint| !(32..=44).contains(&mint.len())
                || !mint.bytes().all(|b| b.is_ascii_alphanumeric()
                    && !matches!(b, b'0' | b'O' | b'I' | b'l'))).unwrap_or(false) {
            return Err(PaperLedgerClientError("invalid TradeEvent mirror-state read".into()));
        }
        let after_mint_json = after_mint
            .map(|mint| format!("\"{}\"", mint))
            .unwrap_or_else(|| "null".to_string());
        let body = format!(
            "{{\"runtime_id\":\"{}\",\"after_mint\":{},\"limit\":{}}}",
            runtime_id, after_mint_json, limit,
        );
        self.send(
            "POST", "/internal/v1/runtime/trade-events/mirror-state/read", body.as_bytes(),
        )
    }

    /// Permanently invalidate a durable mirror checkpoint after fork/provider evidence changes.
    pub fn invalidate_trade_event_mirror_checkpoint(
        &self, runtime_id: &str, rollback_slot: u64, reason: &str,
    ) -> Result<String, PaperLedgerClientError> {
        if runtime_id.is_empty() || runtime_id.len() > 96
            || !runtime_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || !matches!(reason, "fork_rollback" | "provider_disagreement"
                | "late_hydration" | "slot_coverage_revision" | "operator_invalidation") {
            return Err(PaperLedgerClientError("invalid TradeEvent checkpoint invalidation".into()));
        }
        let body = format!(
            "{{\"runtime_id\":\"{}\",\"rollback_slot\":{},\"reason\":\"{}\"}}",
            runtime_id, rollback_slot, reason,
        );
        self.send(
            "POST", "/internal/v1/runtime/trade-events/mirror-state/invalidate", body.as_bytes(),
        )
    }

    pub fn account_snapshot(&self, account_id: &str) -> Result<String, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 {
            return Err(PaperLedgerClientError("invalid paper account id".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid paper account id".into()));
        }
        let path = format!("/internal/v1/paper/accounts/{}/snapshot", safe_id);
        self.send("GET", &path, b"")
    }

    /// Fetch and strictly decode the server-reconciled snapshot before enabling paper processing.
    pub fn recovery_snapshot(&self, account_id: &str) -> Result<PaperRecoverySnapshot, PaperLedgerClientError> {
        let body = self.account_snapshot(account_id)?;
        parse_recovery_snapshot(&body).map_err(PaperLedgerClientError)
    }

    /// Fetch the account's bounded chronological walk-forward OOS cohort for
    /// the Rust PAPER capital allocator. Truncated cohorts are rejected by parser.
    pub fn quant_research_evidence(
        &self, account_id: &str,
    ) -> Result<QuantResearchEvidence, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 {
            return Err(PaperLedgerClientError("invalid quant research account id".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid quant research account id".into()));
        }
        let path = format!("/internal/v1/paper/accounts/{}/quant-research-evidence", safe_id);
        let body = self.send("GET", &path, b"")?;
        parse_quant_research_evidence(&body).map_err(PaperLedgerClientError)
    }

    /// Read the account's terminal PAPER exit-intent outcomes as of now.
    pub fn exit_reliability(
        &self, account_id: &str,
    ) -> Result<ExitReliabilitySnapshot, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 {
            return Err(PaperLedgerClientError("invalid exit reliability account id".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid exit reliability account id".into()));
        }
        let path = format!("/internal/v1/paper/accounts/{}/exit-reliability", safe_id);
        let body = self.send("GET", &path, b"")?;
        let snapshot = parse_exit_reliability(&body).map_err(PaperLedgerClientError)?;
        if snapshot.as_of_before_ms.is_some() {
            return Err(PaperLedgerClientError("unexpected exit reliability cutoff".into()));
        }
        Ok(snapshot)
    }

    /// Read only exit-intent evidence that existed before a walk-forward OOS cutoff.
    pub fn exit_reliability_before(
        &self, account_id: &str, before_ms: u64,
    ) -> Result<ExitReliabilitySnapshot, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 || before_ms == 0 || before_ms > i64::MAX as u64 {
            return Err(PaperLedgerClientError("invalid pre-OOS exit reliability request".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid pre-OOS exit reliability account id".into()));
        }
        let path = format!(
            "/internal/v1/paper/accounts/{}/exit-reliability/before/{}",
            safe_id, before_ms,
        );
        let body = self.send("GET", &path, b"")?;
        let snapshot = parse_exit_reliability(&body).map_err(PaperLedgerClientError)?;
        if snapshot.as_of_before_ms != Some(before_ms) {
            return Err(PaperLedgerClientError("pre-OOS exit reliability cutoff mismatch".into()));
        }
        Ok(snapshot)
    }


    /// Persist an account-wide integrity pause. This latch survives process restarts.
    pub fn freeze_account(&self, account_id: &str, reason: &str) -> Result<(), PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 || reason.is_empty() || reason.len() > 160 {
            return Err(PaperLedgerClientError("invalid paper freeze request".into()));
        }
        let body = format!(
            "{{\"account_id\":\"{}\",\"reason\":\"{}\"}}",
            escape_json(account_id), escape_json(reason)
        );
        self.send("POST", "/internal/v1/paper/freeze", body.as_bytes()).map(|_| ())
    }

    /// Persist a stale, risk, or pause latch, or release only a stale-input freeze.
    pub fn sync_entry_freeze(&self, account_id: &str, command: &str) -> Result<(), PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64
            || !matches!(command, "latch_stale" | "latch_risk" | "latch_pause" | "release_stale") {
            return Err(PaperLedgerClientError("invalid paper entry freeze request".into()));
        }
        let body = format!(
            "{{\"account_id\":\"{}\",\"command\":\"{}\"}}",
            escape_json(account_id), command
        );
        self.send("POST", "/internal/v1/paper/entry-freeze", body.as_bytes()).map(|_| ())
    }

    /// Fetch the latest durable learner snapshot for the account.
    /// A missing snapshot (or any fetch failure) is an ordinary error:
    /// callers fall back to the full keyset replay.
    pub fn learner_snapshot(
        &self, account_id: &str,
    ) -> Result<LearnerSnapshot, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 {
            return Err(PaperLedgerClientError("invalid learner snapshot request".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid paper account id".into()));
        }
        let path = format!(
            "/internal/v1/paper/accounts/{}/learner-snapshot", safe_id,
        );
        let body = self.send_with_limits(
            "GET", &path, b"", self.timeout,
            MAX_LEARNER_SNAPSHOT_BYTES, MAX_LEARNER_SNAPSHOT_BYTES,
        )?;
        parse_learner_snapshot(&body).map_err(PaperLedgerClientError)
    }

    /// Persist the versioned learner snapshot for the account. The server
    /// re-validates the document schema and stores it as a single row;
    /// a later snapshot overwrites it. The body is the escaped snapshot
    /// document, so the snapshot JSON itself is never re-serialized.
    pub fn save_learner_snapshot(
        &self, account_id: &str, snapshot_json: &str,
    ) -> Result<(), PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64
            || snapshot_json.is_empty() || snapshot_json.len() > MAX_LEARNER_SNAPSHOT_BYTES {
            return Err(PaperLedgerClientError("invalid learner snapshot save request".into()));
        }
        let body = format!(
            "{{\"account_id\":\"{}\",\"snapshot_json\":\"{}\"}}",
            escape_json(account_id), escape_json(snapshot_json)
        );
        self.send_with_limits(
            "POST", "/internal/v1/paper/learner-snapshot", body.as_bytes(), self.timeout,
            MAX_LEARNER_SNAPSHOT_BYTES, MAX_RESPONSE_BYTES,
        ).map(|_| ())
    }

    /// Fetch one bounded page of reconciled closed-trade learner outcomes.
    /// Keyset pagination: `after_outcome_id` is the last outcome_id of the
    /// previous page (None starts from the beginning). A close committed
    /// between pages carries a higher outcome_id, so it is picked up by
    /// the next fetch instead of aborting the refresh on a changed total.
    pub fn edge_history_page(
        &self, account_id: &str, after_outcome_id: Option<u64>, limit: usize,
    ) -> Result<PaperEdgeHistoryPage, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 || limit == 0 || limit > 1000 {
            return Err(PaperLedgerClientError("invalid edge history request".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid paper account id".into()));
        }
        let path = match after_outcome_id {
            Some(cursor) => format!(
                "/internal/v1/paper/accounts/{}/edge-history?after_outcome_id={}&limit={}",
                safe_id, cursor, limit
            ),
            None => format!(
                "/internal/v1/paper/accounts/{}/edge-history?limit={}",
                safe_id, limit
            ),
        };
        let body = self.send("GET", &path, b"")?;
        parse_edge_history_page(&body).map_err(PaperLedgerClientError)
    }

    /// Persist one idempotent adaptive directive before updating local PaperBook state.
    pub fn record_position_directive(
        &self, account_id: &str, position_id: &str, action: &str,
        basis_points: Option<u16>, reason: &str, observed_at_ms: u64,
    ) -> Result<(), PaperLedgerClientError> {
        let allowed = ["freeze_new_entries", "pause_strategy", "tighten_risk", "reduce_exposure", "exit_review"];
        if account_id.is_empty() || account_id.len() > 64 || position_id.is_empty()
            || position_id.len() > 128 || reason.is_empty() || reason.len() > 512
            || !allowed.contains(&action) || (action == "reduce_exposure") != basis_points.is_some()
            || basis_points.map(|v| v == 0 || v > 10000).unwrap_or(false) {
            return Err(PaperLedgerClientError("invalid position directive".into()));
        }
        let seed = format!("{}|{}|{}|{}", account_id, position_id, action, observed_at_ms);
        let directive_id = sha256_hex(seed.as_bytes());
        let bp = basis_points.map(|v| v.to_string()).unwrap_or_else(|| "null".into());
        let body = format!(
            "{{\"directive_id\":\"{}\",\"account_id\":\"{}\",\"position_id\":\"{}\",\"action\":\"{}\",\"basis_points\":{},\"reason\":\"{}\"}}",
            directive_id, escape_json(account_id), escape_json(position_id), action, bp, escape_json(reason)
        );
        self.send("POST", "/internal/v1/paper/position-directive", body.as_bytes()).map(|_| ())
    }
    /// Create (idempotently) the durable exit intent for one exit
    /// decision before any quote/close attempt (audit 2.2). The
    /// intent idempotency key is the close request key, so record_exit
    /// advances exactly this intent in its transaction.
    ///
    /// `decision_observed_at_ms` is the wall-clock moment the exit
    /// decision was made (batch 4 migration 146, wired from Rust in
    /// batch 5): the API derives and persists decision->intent
    /// latency from it. Telemetry never blocks an exit: `None`/`0`
    /// omits the field (stored as missing, not zero), and if the
    /// timestamped create fails for any reason it is retried once
    /// without the field -- notably a replay of an intent first
    /// created under an earlier decision timestamp, which the server
    /// rejects as an idempotency conflict, must resume the exit
    /// instead of trapping the position. A failure of the bare retry
    /// is the real error and is returned.
    pub fn create_exit_intent(
        &self, account_id: &str, position_id: &str, mint: &str,
        reason: &str, requested_fraction: f64, idempotency_key: &str,
        decision_observed_at_ms: Option<u64>,
    ) -> Result<(), PaperLedgerClientError> {
        let decision_observed_at_ms =
            decision_observed_at_ms.filter(|value| *value > 0);
        let body = exit_intent_body(
            account_id, position_id, mint, reason, requested_fraction,
            idempotency_key, decision_observed_at_ms)?;
        match self.send("POST", "/internal/v1/paper/exit-intents", body.as_bytes()) {
            Ok(_) => Ok(()),
            Err(error) if decision_observed_at_ms.is_some() => {
                let bare = exit_intent_body(
                    account_id, position_id, mint, reason,
                    requested_fraction, idempotency_key, None)?;
                let _ = error;
                self.send(
                    "POST", "/internal/v1/paper/exit-intents", bare.as_bytes(),
                ).map(|_| ())
            }
            Err(error) => Err(error),
        }
    }

    /// Open exit intents for restart recovery: filled intents are
    /// reconciled, pending ones resume through their exit paths.
    pub fn open_exit_intents(&self, account_id: &str)
        -> Result<Vec<(String, String, String)>, PaperLedgerClientError> {
        let path = format!("/internal/v1/paper/accounts/{}/exit-intents/open", account_id);
        let body = self.send("GET", &path, b"")?;
        // Dependency-free extraction: rows are flat objects; split on
        // exit_intent_id occurrences and read the sibling fields.
        fn field(chunk: &str, key: &str) -> String {
            let needle = format!("\"{key}\":\"");
            match chunk.find(&needle) {
                Some(start) => {
                    let rest = &chunk[start + needle.len()..];
                    rest.split('"').next().unwrap_or("").to_string()
                }
                None => String::new(),
            }
        }
        let mut out = Vec::new();
        for chunk in body.split("\"exit_intent_id\":\"").skip(1) {
            let id = chunk.split('"').next().unwrap_or("").to_string();
            if !id.is_empty() {
                out.push((id, field(chunk, "state"), field(chunk, "position_id")));
            }
        }
        Ok(out)
    }

    pub fn advance_exit_intent(&self, exit_intent_id: &str, target: &str)
        -> Result<(), PaperLedgerClientError> {
        let body = format!(
            "{{\"exit_intent_id\":\"{}\",\"target\":\"{}\"}}",
            escape_json(exit_intent_id), escape_json(target));
        self.send("POST", "/internal/v1/paper/exit-intents/advance", body.as_bytes()).map(|_| ())
    }

    /// Load durable ExitEngine state and the original position open timestamp.
    pub fn exit_engine_state(
        &self, account_id: &str, position_id: &str,
    ) -> Result<PaperExitEngineState, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 || position_id.is_empty()
            || position_id.len() > 128 || !position_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
            return Err(PaperLedgerClientError("invalid ExitEngine state identity".into()));
        }
        let path = format!("/internal/v1/paper/accounts/{}/positions/{}/exit-engine-state", account_id, position_id);
        let body = self.send("GET", &path, b"")?;
        parse_exit_engine_state(&body).map_err(PaperLedgerClientError)
    }

    /// Compare-and-swap the durable peak/first-TP state before an exit action is applied.
    pub fn record_exit_engine_state(
        &self, account_id: &str, position_id: &str, entry_price: f64,
        peak_price: f64, first_take_profit_taken: bool, observed_at_ms: u64,
        expected_version: u64,
    ) -> Result<u64, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 || position_id.is_empty()
            || position_id.len() > 128 || !position_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || !entry_price.is_finite() || entry_price <= 0.0
            || !peak_price.is_finite() || peak_price < entry_price || observed_at_ms == 0 {
            return Err(PaperLedgerClientError("invalid ExitEngine state".into()));
        }
        let body = format!(
            "{{\"account_id\":\"{}\",\"position_id\":\"{}\",\"entry_price\":{},\"peak_price\":{},\"first_take_profit_taken\":{},\"observed_at_ms\":{},\"expected_version\":{}}}",
            escape_json(account_id), escape_json(position_id), entry_price, peak_price,
            first_take_profit_taken, observed_at_ms, expected_version
        );
        let response = self.send("POST", "/internal/v1/paper/exit-engine-state", body.as_bytes())?;
        let root = crate::paper_snapshot::Parser::new(&response).finish()
            .map_err(PaperLedgerClientError)?;
        let root = crate::paper_snapshot::object(&root).map_err(PaperLedgerClientError)?;
        let version = crate::paper_snapshot::number(root, "version").map_err(PaperLedgerClientError)?;
        if version.fract() != 0.0 || version < 1.0 || version > u64::MAX as f64 {
            return Err(PaperLedgerClientError("invalid ExitEngine state response version".into()));
        }
        Ok(version as u64)
    }

    /// Restore one position's adaptive hysteresis counter from the authenticated ledger.
    pub fn position_controller_state(
        &self, account_id: &str, position_id: &str,
    ) -> Result<PaperPositionControllerState, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 || position_id.is_empty()
            || position_id.len() > 128 || !position_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
            return Err(PaperLedgerClientError("invalid controller state identity".into()));
        }
        let path = format!("/internal/v1/paper/accounts/{}/positions/{}/controller-state", account_id, position_id);
        let body = self.send("GET", &path, b"")?;
        parse_position_controller_state(&body).map_err(PaperLedgerClientError)
    }

    /// Persist the latest per-position hysteresis counter. The server rejects stale timestamps
    /// and accepts exact retries, so a lost HTTP response cannot double-increment the counter.
    pub fn record_position_controller_state(
        &self, account_id: &str, position_id: &str, adverse_observations: u8,
        observed_at_ms: u64, expected_previous_observed_at_ms: u64,
    ) -> Result<(), PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 || position_id.is_empty()
            || position_id.len() > 128 || !position_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || observed_at_ms == 0 {
            return Err(PaperLedgerClientError("invalid controller state".into()));
        }
        let body = format!(
            "{{\"account_id\":\"{}\",\"position_id\":\"{}\",\"adverse_observations\":{},\"observed_at_ms\":{},\"expected_previous_observed_at_ms\":{}}}",
            escape_json(account_id), escape_json(position_id), adverse_observations, observed_at_ms, expected_previous_observed_at_ms
        );
        self.send("POST", "/internal/v1/paper/controller-state", body.as_bytes()).map(|_| ())
    }

    /// Fetch strictly validated closed one-minute candles from the private collector.
    pub fn ohlcv_history(&self, mint: &str, limit: usize) -> Result<OhlcvHistory, PaperLedgerClientError> {
        if mint.len() < 32 || mint.len() > 64 || !mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        ) || !(35..=300).contains(&limit) {
            return Err(PaperLedgerClientError("invalid OHLCV history request".into()));
        }
        let path = format!("/internal/v1/market/{}/ohlcv?limit={}", mint, limit);
        let body = self.send("GET", &path, b"")?;
        parse_ohlcv_history(&body).map_err(PaperLedgerClientError)
    }

    /// Fetch current DEX context for an open paper position. Observation-only; no executable sell quote.
    pub fn market_context(&self, mint: &str) -> Result<MarketContextSnapshot, PaperLedgerClientError> {
        if mint.len() < 32 || mint.len() > 64 || !mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        ) { return Err(PaperLedgerClientError("invalid market mint".into())); }
        let path = format!("/internal/v1/market/{}/context", mint);
        let body = self.send("GET", &path, b"")?;
        parse_market_context(&body).map_err(PaperLedgerClientError)
    }


    /// Read the collector's informational candidate queue. This endpoint cannot authorize entries.
    /// Fetch the HMAC-authenticated, versioned collector evidence envelope for one mint.
    pub fn strategy_input_evidence(
        &self, mint: &str, account_id: &str,
    ) -> Result<String, PaperLedgerClientError> {
        let valid_mint = (32..=44).contains(&mint.len()) && mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        );
        let valid_account_id = account_id.len() == 36 && account_id.bytes().all(
            |b| b.is_ascii_hexdigit() || b == b'-'
        );
        if !valid_mint || !valid_account_id {
            return Err(PaperLedgerClientError("invalid strategy input mint or account id".into()));
        }
        let path = format!(
            "/internal/v1/market/{}/strategy-input-evidence?account_id={}",
            mint, account_id,
        );
        // Evidence assembly spans several bounded database reads. Keep this
        // read-only request isolated from the shorter execution/ledger timeout so
        // transient database latency does not discard an otherwise valid candidate.
        self.send_with_timeout("GET", &path, b"", Duration::from_secs(15))
    }

    /// Fetch the latest exact-notional Jupiter buy/sell quote pair through the
    /// HMAC-authenticated private API. The response is quote evidence only.
    pub fn paper_round_trip_quote(
        &self, mint: &str, size_lamports: u64, max_age_seconds: u8,
    ) -> Result<JupiterRoundTripQuote, PaperLedgerClientError> {
        let valid_mint = (32..=44).contains(&mint.len()) && mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        );
        if !valid_mint || size_lamports == 0 || !(1..=30).contains(&max_age_seconds) {
            return Err(PaperLedgerClientError("invalid round-trip quote request".into()));
        }
        let path = format!(
            "/internal/v1/market/{}/paper-round-trip-quote?size_lamports={}&max_age_seconds={}",
            mint, size_lamports, max_age_seconds
        );
        let body = self.send("GET", &path, b"")?;
        parse_jupiter_round_trip_quote(&body).map_err(PaperLedgerClientError)
    }

    /// Fetch a fresh exact-size bonding-curve round trip through the
    /// HMAC-authenticated private API. Venue counterpart of
    /// `paper_round_trip_quote` for pre-graduation mints Jupiter cannot
    /// route; the collector throttles the dual-RPC fetch per mint and
    /// persists the quote before responding. The fetch spans several
    /// background RPC grants, so it gets a longer deadline than the
    /// 5 s ledger default (freshness is judged on the quote's own
    /// age_ms, not on fetch duration). Quote evidence only.
    pub fn paper_curve_round_trip_quote(
        &self, mint: &str, size_lamports: u64, substitution: bool,
        demand_confirmed: bool,
    ) -> Result<CurveRoundTripQuote, PaperLedgerClientError> {
        let valid_mint = (32..=44).contains(&mint.len()) && mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        );
        if !valid_mint || size_lamports == 0 {
            return Err(PaperLedgerClientError("invalid curve quote request".into()));
        }
        let path = format!(
            "/internal/v1/market/{}/paper-curve-round-trip-quote?size_lamports={}{}{}",
            mint, size_lamports,
            if substitution { "&substitution=1" } else { "" },
            if demand_confirmed { "&demand=1" } else { "" }
        );
        let body = self.send_with_timeout("GET", &path, b"", Duration::from_secs(25))?;
        parse_curve_round_trip_quote(&body).map_err(PaperLedgerClientError)
    }

    pub fn paper_position_exit_quote(
        &self, mint: &str, token_amount_raw: u128,
    ) -> Result<JupiterPositionExitQuote, PaperLedgerClientError> {
        let valid_mint = (32..=44).contains(&mint.len()) && mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        );
        if !valid_mint || token_amount_raw == 0 {
            return Err(PaperLedgerClientError("invalid position exit quote request".into()));
        }
        let path = format!(
            "/internal/v1/market/{}/paper-position-exit-quote?token_amount_raw={}",
            mint, token_amount_raw
        );
        let body = self.send("GET", &path, b"")?;
        parse_jupiter_position_exit_quote(&body).map_err(PaperLedgerClientError)
    }

    /// Fetch only finalized and reconciled loopback local-validator executions.
    /// The caller still validates the sealed execution evidence and original strategy envelope.
    pub fn local_execution_evidence(&self, account_id: &str, limit: usize) -> Result<String, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64
            || !account_id.bytes().all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
            || !(1..=10).contains(&limit) {
            return Err(PaperLedgerClientError("invalid local execution evidence account or limit".into()));
        }
        let path = format!(
            "/internal/v1/paper/local-executions/reconciled?account_id={}&limit={}",
            account_id, limit,
        );
        self.send("GET", &path, b"")
    }

    pub fn candidate_queue(&self, limit: usize) -> Result<String, PaperLedgerClientError> {
        if !(1..=200).contains(&limit) {
            return Err(PaperLedgerClientError("invalid candidate queue limit".into()));
        }
        let path = format!("/internal/v1/candidates/queue?limit={}", limit);
        self.send("GET", &path, b"")
    }

    /// Persist an explicit Rust-side WATCH observation for collector candidates.
    /// This is deliberately not a StrategyInput evaluation and can never open a paper position.
    pub fn record_candidate_preselection_watch(
        &self, account_id: &str, mint: &str, observation_id: &str,
        candidate_state: &str, preselection_score: u8, dual_provider_flow_events: u32,
        unique_buyers_5m: u32, unique_sellers_5m: u32, candles_1m_count: u32,
        market_data_age_ms: Option<u64>, readiness_evidence_json: &str,
        missing_evidence_json: &str, pumpfun_curve_quote_json: &str, observed_at_ms: u64,
    ) -> Result<(), PaperLedgerClientError> {
        let valid_mint = (32..=64).contains(&mint.len()) && mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        );
        if account_id.is_empty() || account_id.len() > 64 || !valid_mint
            || observation_id.is_empty() || observation_id.len() > 128
            || !["awaiting_evidence", "awaiting_engine_input", "blocked"].contains(&candidate_state)
            || preselection_score > 100 || observed_at_ms == 0
            || !is_json_object(readiness_evidence_json)
            || !is_json_array(missing_evidence_json)
            || !(pumpfun_curve_quote_json == "null" || is_json_object(pumpfun_curve_quote_json)) {
            return Err(PaperLedgerClientError("invalid candidate preselection observation".into()));
        }
        let age = market_data_age_ms.map(|v| v.to_string()).unwrap_or_else(|| "null".into());
        let evidence = format!(
            r#"{{"source":"collector_autonomous_candidate_preselection","candidate_state":"{}","preselection_score":{},"dual_provider_flow_events":{},"unique_buyers_5m":{},"unique_sellers_5m":{},"candles_1m_count":{},"market_data_age_ms":{},"readiness_evidence":{},"missing_evidence":{},"pumpfun_curve_quote":{},"strategy_input_ready":false,"entry_authorized":false}}"#,
            candidate_state, preselection_score, dual_provider_flow_events,
            unique_buyers_5m, unique_sellers_5m, candles_1m_count, age,
            readiness_evidence_json, missing_evidence_json, pumpfun_curve_quote_json
        );
        let body = format!(
            "{{\"account_id\":\"{}\",\"observation_id\":\"{}\",\"mint\":\"{}\",\"decision\":{{\"action\":\"Watch\",\"score\":0,\"research_mode\":false,\"stages_passed\":0,\"stages_total\":7,\"reasons\":[\"rust_strategy_input_not_constructed\"]}},\"evidence\":{},\"engine_version\":\"{}\",\"observed_at_ms\":{}}}",
            escape_json(account_id), escape_json(observation_id), mint, evidence,
            env!("CARGO_PKG_VERSION"), observed_at_ms
        );
        self.send("POST", "/internal/v1/paper/observation", body.as_bytes()).map(|_| ())
    }

    /// Persist the actual Rust candidate decision and its immutable source envelope.
    /// This is an observation record only; it never creates a paper fill or position.
    pub fn record_candidate_strategy_decision(
        &self, account_id: &str, mint: &str, observation_id: &str,
        decision_json: &str, evidence_json: &str, observed_at_ms: u64,
    ) -> Result<(), PaperLedgerClientError> {
        let valid_mint = (32..=64).contains(&mint.len()) && mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        );
        if account_id.is_empty() || account_id.len() > 64 || !valid_mint
            || observation_id.is_empty() || observation_id.len() > 128
            || observed_at_ms == 0 || !is_json_object(decision_json)
            || !is_json_object(evidence_json) {
            return Err(PaperLedgerClientError("invalid strategy observation payload".into()));
        }
        let body = format!(
            "{{\"account_id\":\"{}\",\"observation_id\":\"{}\",\"mint\":\"{}\",\"decision\":{},\"evidence\":{},\"engine_version\":\"{}\",\"observed_at_ms\":{}}}",
            escape_json(account_id), escape_json(observation_id), mint, decision_json,
            evidence_json, env!("CARGO_PKG_VERSION"), observed_at_ms
        );
        self.send("POST", "/internal/v1/paper/observation", body.as_bytes()).map(|_| ())
    }


    /// Persist a venue-typed localnet simulation intent after the exact strategy
    /// decision and route economics gate have passed. This never creates a fill
    /// or authorizes Mainnet execution.
    pub fn record_localnet_candidate_intent(
        &self,
        account_id: &str,
        mint: &str,
        observation_id: &str,
        strategy_input_envelope: &str,
        route_venue: &str,
        route_address: &str,
        route_slot: u64,
        route_observed_at_ms: u64,
        quote_input_raw: u64,
        assessment_json: &str,
        cohort_source: crate::bootstrap::CohortSource,
    ) -> Result<String, PaperLedgerClientError> {
        let valid_pubkey = |value: &str| {
            (32..=44).contains(&value.len()) && value.bytes().all(
                |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
            )
        };
        let assessment_key = match route_venue {
            "pump" => "pump_curve_assessment",
            "pumpswap" => "pumpswap_assessment",
            _ => return Err(PaperLedgerClientError("unsupported localnet route venue".into())),
        };
        if account_id.is_empty() || account_id.len() > 64
            || !valid_pubkey(mint) || !valid_pubkey(route_address)
            || observation_id.is_empty() || observation_id.len() > 128
            || route_slot == 0 || route_observed_at_ms == 0 || quote_input_raw == 0
            || strategy_input_envelope.len() < 2 || strategy_input_envelope.len() > 28_000
            || !is_json_object(strategy_input_envelope)
            || !is_json_object(assessment_json) {
            return Err(PaperLedgerClientError("invalid localnet candidate intent payload".into()));
        }
        let digest = sha256_hex(strategy_input_envelope.as_bytes());
        let idempotency_scope = format!("{}|{}", account_id, observation_id);
        let idempotency_key = format!("localnet-intent-{}", sha256_hex(idempotency_scope.as_bytes()));
        let (pool_address, bonding_curve_address) = if route_venue == "pump" {
            ("null".to_string(), format!("\"{}\"", route_address))
        } else {
            (format!("\"{}\"", route_address), "null".to_string())
        };
        let labels_fragment = match cohort_source {
            crate::bootstrap::CohortSource::Normal => String::new(),
            crate::bootstrap::CohortSource::Bootstrap => format!(
                ",\"cohort_source\":\"bootstrap\",\"edge_exception\":\"{}\"",
                crate::bootstrap::EDGE_EXCEPTION_BOOTSTRAP
            ),
        };
        let body = format!(
            "{{\"account_id\":\"{}\",\"observation_id\":\"{}\",\"mint\":\"{}\",\"idempotency_key\":\"{}\",\"strategy_input_digest\":\"{}\",\"strategy_input_envelope\":\"{}\",\"route_venue\":\"{}\",\"pool_address\":{},\"bonding_curve_address\":{},\"route_slot\":{},\"route_observed_at_ms\":{},\"quote_input_raw\":{},\"{}\":{}{}}}",
            escape_json(account_id), escape_json(observation_id), mint,
            escape_json(&idempotency_key), digest, escape_json(strategy_input_envelope),
            route_venue, pool_address, bonding_curve_address, route_slot,
            route_observed_at_ms, quote_input_raw, assessment_key, assessment_json,
            labels_fragment,
        );
        self.send("POST", "/internal/v1/paper/localnet-candidate-intent", body.as_bytes())
    }

    /// Persist one bootstrap-shadow eligibility measurement (P2).
    /// Measurement only: the row records that a candidate's only
    /// blockers were the unproven-edge annotations; it authorizes
    /// nothing and is written whether or not the lane flag is on.
    pub fn record_bootstrap_shadow_observation(
        &self,
        account_id: &str,
        observation_id: &str,
        mint: &str,
        action: &str,
        score: u8,
        stages_passed: u32,
        stages_total: u32,
        veto_codes: &[&str],
        evidence_json: &str,
        observed_at_ms: u64,
    ) -> Result<String, PaperLedgerClientError> {
        let valid_mint = (32..=64).contains(&mint.len()) && mint.bytes().all(
            |b| b.is_ascii_alphanumeric() && !matches!(b, b'0' | b'I' | b'O' | b'l')
        );
        let valid_vetoes = !veto_codes.is_empty() && veto_codes.iter().all(|code| {
            matches!(*code,
                crate::bootstrap::EDGE_VETO_CALIBRATION_MODE
                | crate::bootstrap::EDGE_VETO_STRATEGY_UNPROVEN)
        });
        if account_id.is_empty() || account_id.len() > 64 || !valid_mint
            || observation_id.is_empty() || observation_id.len() > 128
            || !matches!(action, "Reject" | "Watch" | "EnterPaper" | "EnterPaperResearch")
            || score > 100 || stages_passed > 7 || stages_total != 7
            || observed_at_ms == 0 || !valid_vetoes || !is_json_object(evidence_json) {
            return Err(PaperLedgerClientError("invalid bootstrap shadow payload".into()));
        }
        let vetoes = veto_codes.iter()
            .map(|code| format!("\"{}\"", escape_json(code)))
            .collect::<Vec<_>>().join(",");
        let body = format!(
            "{{\"account_id\":\"{}\",\"observation_id\":\"{}\",\"mint\":\"{}\",\"action\":\"{}\",\"score\":{},\"stages_passed\":{},\"stages_total\":{},\"veto_codes\":[{}],\"evidence\":{},\"observed_at_ms\":{}}}",
            escape_json(account_id), escape_json(observation_id), mint,
            action, score, stages_passed, stages_total,
            vetoes, evidence_json, observed_at_ms
        );
        self.send("POST", "/internal/v1/paper/bootstrap-shadow", body.as_bytes())
    }

    /// Report a detective kill criterion or the lane graduation to the
    /// ledger. The endpoint only ever latches the lane OFF; it can
    /// never enable it (activation is a separate operator act).
    pub fn report_bootstrap_lane_event(
        &self,
        account_id: &str,
        event: &str,
        criterion: &str,
    ) -> Result<String, PaperLedgerClientError> {
        let valid = match event {
            "kill" => matches!(criterion,
                "evidence_integrity" | "post_hoc_gate_failure" | "eligible_rate_anomaly"),
            "graduated" => criterion == "edge_available",
            _ => false,
        };
        if account_id.is_empty() || account_id.len() > 64 || !valid {
            return Err(PaperLedgerClientError("invalid bootstrap lane event".into()));
        }
        let body = format!(
            "{{\"account_id\":\"{}\",\"event\":\"{}\",\"criterion\":\"{}\"}}",
            escape_json(account_id), event, criterion
        );
        self.send("POST", "/internal/v1/paper/bootstrap-lane-event", body.as_bytes())
    }

    /// Fetch the active educational-prior artifact (F1), or the
    /// API's `status: "none"` document when no artifact is active.
    /// The response is an artifact document for
    /// `edge_prior::BucketPrior::from_json`; parsing and validation
    /// live there, fail-closed.
    pub fn edge_prior_artifact(&self) -> Result<String, PaperLedgerClientError> {
        self.send("GET", "/internal/v1/paper/edge-prior", b"")
    }

    /// Persist one educational-prior shadow report (F2). Measurement
    /// only, like the bootstrap shadow: the report carries combined
    /// (prior + real) estimates next to the real-only assessments and
    /// authorizes nothing; no decision path reads it back.
    pub fn record_edge_prior_shadow(
        &self,
        report_json: &str,
    ) -> Result<String, PaperLedgerClientError> {
        if !is_json_object(report_json) {
            return Err(PaperLedgerClientError("invalid edge prior shadow payload".into()));
        }
        self.send("POST", "/internal/v1/paper/edge-prior-shadow", report_json.as_bytes())
    }

    /// Fetch the latest recorded learning recalibration for the
    /// account (accelerated learning, 2026-12-28). The response is a
    /// `status: "none"` document when no recalibration has been
    /// recorded yet; parsing lives in
    /// `learning_recalibration::parse_latest_recalibration_count`,
    /// fail-closed. Read-only: the record is a log of computations
    /// and no authorization path consumes it.
    pub fn learning_recalibration_latest(
        &self,
        account_id: &str,
    ) -> Result<String, PaperLedgerClientError> {
        if account_id.is_empty() || account_id.len() > 64 {
            return Err(PaperLedgerClientError("invalid recalibration account id".into()));
        }
        let safe_id = escape_path_segment(account_id);
        if safe_id != account_id {
            return Err(PaperLedgerClientError("invalid recalibration account id".into()));
        }
        let path = format!("/internal/v1/paper/accounts/{}/learning-recalibration", safe_id);
        self.send("GET", &path, b"")
    }

    /// Persist one event-driven learning recalibration report. The
    /// report is a durable record that the full learning state was
    /// recomputed at this outcome count; it authorizes nothing and
    /// no decision path reads it back.
    pub fn record_learning_recalibration(
        &self,
        report_json: &str,
    ) -> Result<String, PaperLedgerClientError> {
        if !is_json_object(report_json) {
            return Err(PaperLedgerClientError("invalid learning recalibration payload".into()));
        }
        self.send("POST", "/internal/v1/paper/learning-recalibration", report_json.as_bytes())
    }

    fn send(&self, method: &str, path: &str, body: &[u8]) -> Result<String, PaperLedgerClientError> {
        self.send_with_timeout(method, path, body, self.timeout)
    }

    fn send_with_timeout(
        &self, method: &str, path: &str, body: &[u8], timeout: Duration,
    ) -> Result<String, PaperLedgerClientError> {
        self.send_with_limits(method, path, body, timeout, MAX_REQUEST_BYTES, MAX_RESPONSE_BYTES)
    }

    fn send_with_limits(
        &self, method: &str, path: &str, body: &[u8], timeout: Duration,
        max_request_bytes: usize, max_response_bytes: usize,
    ) -> Result<String, PaperLedgerClientError> {
        let allowed_path = path.starts_with("/internal/v1/paper/")
            || path.starts_with("/internal/v1/market/")
            || path.starts_with("/internal/v1/candidates/")
            || path.starts_with("/internal/v1/runtime/");
        if body.len() > max_request_bytes || !allowed_path {
            return Err(PaperLedgerClientError("internal service request exceeds bounds".into()));
        }
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)
            .map_err(|_| PaperLedgerClientError("system clock before unix epoch".into()))?
            .as_secs().to_string();
        let nonce = format!(
            "{:x}-{:x}-{:x}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos(),
            NONCE_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        // aiohttp request.path excludes the query string; sign the same canonical path
        // while retaining pagination parameters in the HTTP request target.
        let signed_path = path.split('?').next().unwrap_or(path);
        let signature = hmac_sha256_hex(
            &self.secret,
            format!("{}\n{}\n{}\n{}\n{}", timestamp, nonce, method, signed_path, sha256_hex(body)).as_bytes()
        );
        let address = (self.host.as_str(), self.port).to_socket_addrs()
            .map_err(|e| PaperLedgerClientError(format!("internal runtime DNS: {e}")))?
            .next().ok_or_else(|| PaperLedgerClientError("internal runtime host did not resolve".into()))?;
        // The nominal timeout is a hard deadline for the whole request:
        // connect, write and every response-read retry share it. Retrying
        // a timed-out read with a fresh full timeout multiplied the
        // nominal timeout by up to 3x, so a 5 s calibration read could
        // block a cycle for 15 s and race the 60 s refresh cadence.
        let deadline = Instant::now() + timeout;
        let mut stream = TcpStream::connect_timeout(
            &address, deadline.saturating_duration_since(Instant::now()),
        )
            .map_err(|e| PaperLedgerClientError(format!("internal runtime connect: {e}")))?;
        stream.set_write_timeout(Some(deadline.saturating_duration_since(Instant::now())))
            .map_err(|e| PaperLedgerClientError(format!("internal runtime write timeout: {e}")))?;
        let header = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-PumpPilot-Timestamp: {}\r\nX-PumpPilot-Nonce: {}\r\nX-PumpPilot-Signature: {}\r\n\r\n",
            method, path, self.authority, body.len(), timestamp, nonce, signature
        );
        stream.write_all(header.as_bytes())
            .and_then(|_| stream.write_all(body))
            .map_err(|e| PaperLedgerClientError(format!("internal runtime write: {e}")))?;
        let mut response = Vec::new();
        let mut read_succeeded = false;
        let mut last_read_error = None;
        for attempt in 0..=2 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(PaperLedgerClientError("internal runtime read: timeout".into()));
            }
            stream.set_read_timeout(Some(remaining))
                .map_err(|e| PaperLedgerClientError(format!("internal runtime read timeout: {e}")))?;
            let mut limited = (&mut stream).take((max_response_bytes + 1) as u64);
            match limited.read_to_end(&mut response) {
                Ok(_) => { read_succeeded = true; break; }
                Err(error) if attempt < 2 && matches!(
                    error.kind(),
                    std::io::ErrorKind::Interrupted
                        | std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                ) => {
                    // A read timeout does not invalidate the TCP stream. Retry the
                    // same response read; never resend a potentially mutating request.
                    last_read_error = Some(error);
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => {
                    return Err(PaperLedgerClientError(format!("internal runtime read: {error}")));
                }
            }
        }
        if !read_succeeded {
            let reason = last_read_error
                .map(|error| error.to_string())
                .unwrap_or_else(|| "transient read retry limit reached".into());
            return Err(PaperLedgerClientError(format!("internal runtime read: {reason}")));
        }
        if response.len() > max_response_bytes {
            return Err(PaperLedgerClientError("internal runtime response too large".into()));
        }
        parse_http_response(&response)
    }
}

fn position_json(position: &PaperPosition) -> Result<String, PaperLedgerClientError> {
    // The entry bucket travels with the position so the server can persist
    // it alongside the ledger row; `null` keeps legacy positions (opened
    // before the bucket existed) on the explicit pooled fallback.
    let (entry_regime, entry_setup) = match position.entry_bucket {
        Some(key) => (key.regime.to_string(), key.setup.to_string()),
        None => ("null".to_string(), "null".to_string()),
    };
    Ok(format!(
        "{{\"position_id\":\"{}\",\"remaining_token_quantity\":{},\"remaining_cost_basis_sol\":{},\"realized_net_pnl_sol\":{},\"closed\":{},\"requested_reduction_bps\":{},\"exit_review_required\":{},\"entry_regime\":{},\"entry_setup\":{}}}",
        escape_json(&position.position_id), number(position.remaining_token_quantity)?,
        number(position.remaining_cost_basis_sol)?, number(position.realized_net_pnl_sol)?,
        position.closed, position.requested_reduction_bps, position.exit_review_required,
        entry_regime, entry_setup
    ))
}

/// Exit-intent request body. `decision_observed_at_ms` is included
/// only when present and positive: an absent/implausible decision
/// timestamp is missing telemetry (NULL server-side), never a reason
/// to reject or delay the exit.
fn exit_intent_body(
    account_id: &str, position_id: &str, mint: &str, reason: &str,
    requested_fraction: f64, idempotency_key: &str,
    decision_observed_at_ms: Option<u64>,
) -> Result<String, PaperLedgerClientError> {
    if account_id.is_empty() || position_id.is_empty() || mint.is_empty()
        || reason.is_empty() || idempotency_key.is_empty()
        || idempotency_key.len() > 160
        || !requested_fraction.is_finite()
        || requested_fraction <= 0.0 || requested_fraction > 1.0 {
        return Err(PaperLedgerClientError("invalid exit intent".into()));
    }
    let decision = match decision_observed_at_ms.filter(|value| *value > 0) {
        Some(value) => format!(",\"decision_observed_at_ms\":{value}"),
        None => String::new(),
    };
    Ok(format!(
        "{{\"exit_intent_id\":\"{}\",\"account_id\":\"{}\",\"position_id\":\"{}\",\"mint\":\"{}\",\"reason\":\"{}\",\"requested_fraction\":{},\"idempotency_key\":\"{}\"{}}}",
        escape_json(idempotency_key), escape_json(account_id),
        escape_json(position_id), escape_json(mint), escape_json(reason),
        number(requested_fraction)?, escape_json(idempotency_key), decision))
}

fn number(value: f64) -> Result<String, PaperLedgerClientError> {
    if !value.is_finite() {
        return Err(PaperLedgerClientError("non-finite paper execution value".into()));
    }
    Ok(value.to_string())
}

/// Serialize the bootstrap cohort labels of a decision as a JSON
/// fragment (leading comma included) for the decision document. The
/// labels are always sent, paired exactly as the ledger requires.
fn decision_labels_json(decision: &crate::strategy::StrategyDecision) -> String {
    let exception = match decision.edge_exception {
        Some(value) => format!("\"{}\"", escape_json(value)),
        None => "null".to_string(),
    };
    format!(
        ",\"cohort_source\":\"{}\",\"edge_exception\":{}",
        decision.cohort_source.as_str(), exception
    )
}

/// Fail fast when a decision's cohort labels are incoherent: the
/// bootstrap cohort exists only with its single exception, and the
/// exception exists only with the cohort.
fn validate_decision_labels(
    decision: &crate::strategy::StrategyDecision,
) -> Result<(), PaperLedgerClientError> {
    let coherent = match decision.cohort_source {
        crate::bootstrap::CohortSource::Normal => decision.edge_exception.is_none(),
        crate::bootstrap::CohortSource::Bootstrap => {
            decision.edge_exception == Some(crate::bootstrap::EDGE_EXCEPTION_BOOTSTRAP)
        }
    };
    if coherent {
        Ok(())
    } else {
        Err(PaperLedgerClientError("incoherent decision cohort labels".into()))
    }
}

fn is_json_object(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.starts_with('{') && trimmed.ends_with('}')
}

fn is_json_array(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.starts_with('[') && trimmed.ends_with(']')
}

fn escape_json(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c <= '\u{1f}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn escape_path_segment(value: &str) -> String {
    value.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_').collect()
}

fn parse_http_response(response: &[u8]) -> Result<String, PaperLedgerClientError> {
    let split = response.windows(4).position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| PaperLedgerClientError("malformed internal HTTP response".into()))?;
    let headers = std::str::from_utf8(&response[..split])
        .map_err(|_| PaperLedgerClientError("invalid internal HTTP headers".into()))?;
    let status = headers.lines().next().and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| PaperLedgerClientError("missing internal HTTP status".into()))?;
    let mut body = &response[split + 4..];
    if let Some(line) = headers.lines().find(|line| line.to_ascii_lowercase().starts_with("content-length:")) {
        let length = line.split_once(':').and_then(|(_, v)| v.trim().parse::<usize>().ok())
            .ok_or_else(|| PaperLedgerClientError("invalid internal response length".into()))?;
        if body.len() < length {
            return Err(PaperLedgerClientError("truncated internal HTTP response".into()));
        }
        body = &body[..length];
    }
    let body = String::from_utf8(body.to_vec())
        .map_err(|_| PaperLedgerClientError("internal response is not UTF-8".into()))?;
    if !(200..300).contains(&status) {
        return Err(PaperLedgerClientError(format!("internal paper API returned HTTP {status}: {body}")));
    }
    Ok(body)
}

fn sha256(input: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
        0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
        0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
        0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
        0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
        0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
        0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
        0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2,
    ];
    let mut h = [0x6a09e667u32,0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut data = input.to_vec();
    data.push(0x80);
    while data.len() % 64 != 56 { data.push(0); }
    data.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in data.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[i*4],chunk[i*4+1],chunk[i*4+2],chunk[i*4+3]]);
        }
        for i in 16..64 {
            let s0 = w[i-15].rotate_right(7) ^ w[i-15].rotate_right(18) ^ (w[i-15] >> 3);
            let s1 = w[i-2].rotate_right(17) ^ w[i-2].rotate_right(19) ^ (w[i-2] >> 10);
            w[i] = w[i-16].wrapping_add(s0).wrapping_add(w[i-7]).wrapping_add(s1);
        }
        let (mut a,mut b,mut c,mut d,mut e,mut f,mut g,mut hh) =
            (h[0],h[1],h[2],h[3],h[4],h[5],h[6],h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh=g; g=f; f=e; e=d.wrapping_add(temp1);
            d=c; c=b; b=a; a=temp1.wrapping_add(temp2);
        }
        h[0]=h[0].wrapping_add(a); h[1]=h[1].wrapping_add(b);
        h[2]=h[2].wrapping_add(c); h[3]=h[3].wrapping_add(d);
        h[4]=h[4].wrapping_add(e); h[5]=h[5].wrapping_add(f);
        h[6]=h[6].wrapping_add(g); h[7]=h[7].wrapping_add(hh);
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() { out[i*4..i*4+4].copy_from_slice(&word.to_be_bytes()); }
    out
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes { out.push(DIGITS[(byte >> 4) as usize] as char); out.push(DIGITS[(byte & 15) as usize] as char); }
    out
}

pub fn sha256_hex(input: &[u8]) -> String { hex(&sha256(input)) }

fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    let mut normalized = [0u8; 64];
    if key.len() > 64 { normalized[..32].copy_from_slice(&sha256(key)); }
    else { normalized[..key.len()].copy_from_slice(key); }
    let mut inner = Vec::with_capacity(64 + message.len());
    let mut outer = Vec::with_capacity(96);
    for byte in normalized { inner.push(byte ^ 0x36); outer.push(byte ^ 0x5c); }
    inner.extend_from_slice(message);
    outer.extend_from_slice(&sha256(&inner));
    hex(&sha256(&outer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn hmac_matches_python_api_known_vector() {
        let secret = vec![b'x'; 48];
        let body = br#"{"action":"EnterPaper"}"#;
        let canonical = format!(
            "1796198400\nnonce-0123456789abcdef\nPOST\n/internal/v1/paper/entry\n{}",
            sha256_hex(body)
        );
        assert_eq!(
            hmac_sha256_hex(&secret, canonical.as_bytes()),
            "e8e8c305271fab5107d7700c3e42f302747e29a4e756615bfad835b99439b462"
        );
    }

    #[test]
    fn rejects_public_tls_or_malformed_runtime_urls() {
        assert!(PaperLedgerClient::new("https://api:8080", &"x".repeat(32), Duration::from_secs(2)).is_err());
        assert!(PaperLedgerClient::new("http://api:8080/path", &"x".repeat(32), Duration::from_secs(2)).is_err());
        assert!(PaperLedgerClient::new("http://api:8080", "short", Duration::from_secs(2)).is_err());
    }

    #[test]
    fn internal_http_request_is_signed_and_response_is_parsed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let secret = "test-runtime-secret-which-is-longer-than-32-bytes";
        let server_secret = secret.as_bytes().to_vec();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut received = Vec::new();
            let mut chunk = [0u8; 512];
            loop {
                let count = socket.read(&mut chunk).unwrap();
                if count == 0 { break; }
                received.extend_from_slice(&chunk[..count]);
                if let Some(split) = received.windows(4).position(|w| w == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&received[..split]);
                    let length = header.lines()
                        .find(|line| line.to_ascii_lowercase().starts_with("content-length:"))
                        .and_then(|line| line.split_once(':'))
                        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if received.len() >= split + 4 + length { break; }
                }
            }
            let text = String::from_utf8_lossy(&received);
            assert!(text.contains("GET /internal/v1/paper/accounts/account-1/snapshot HTTP/1.1"));
            assert!(text.contains("X-PumpPilot-Signature: "));
            assert!(text.contains("X-PumpPilot-Nonce: "));
            let signature_line = text.lines().find(|line| line.starts_with("X-PumpPilot-Signature: ")).unwrap();
            let signature = signature_line.trim_start_matches("X-PumpPilot-Signature: ");
            let nonce_line = text.lines().find(|line| line.starts_with("X-PumpPilot-Nonce: ")).unwrap();
            let nonce = nonce_line.trim_start_matches("X-PumpPilot-Nonce: ");
            let timestamp_line = text.lines().find(|line| line.starts_with("X-PumpPilot-Timestamp: ")).unwrap();
            let timestamp = timestamp_line.trim_start_matches("X-PumpPilot-Timestamp: ");
            let canonical = format!(
                "{}\n{}\nGET\n/internal/v1/paper/accounts/account-1/snapshot\n{}",
                timestamp, nonce, sha256_hex(b"")
            );
            assert_eq!(signature, hmac_sha256_hex(&server_secret, canonical.as_bytes()));
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").unwrap();
        });
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"), secret, Duration::from_secs(2)
        ).unwrap();
        assert_eq!(client.account_snapshot("account-1").unwrap(), "{}");
        server.join().unwrap();
    }

    #[test]
    fn learner_snapshot_round_trips_through_stub_server() {
        // Empty but valid runtime document: no closed trades yet.
        let document = "{\"version\":1,\"last_edge_outcome_id\":null,\
            \"net_edge\":{\"version\":1,\"total_recorded\":0,\"last_closed_at_ms\":0,\
            \"seen_position_ids\":[],\"buckets\":[]},\
            \"indicator\":{\"version\":1,\"last_closed_at_ms\":0,\"buckets\":[]}}";
        let envelope = format!(
            "{{\"version\":1,\"snapshot_json\":\"{}\",\"last_edge_outcome_id\":null,\"recorded_count\":0}}",
            escape_json(document),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut received = Vec::new();
            let mut chunk = [0u8; 512];
            loop {
                let count = socket.read(&mut chunk).unwrap();
                if count == 0 { break; }
                received.extend_from_slice(&chunk[..count]);
                if received.windows(4).any(|w| w == b"\r\n\r\n") { break; }
            }
            let text = String::from_utf8_lossy(&received);
            assert!(text.contains("GET /internal/v1/paper/accounts/account-1/learner-snapshot HTTP/1.1"));
            let body = envelope.as_bytes();
            socket.write_all(format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len(),
            ).as_bytes()).unwrap();
            socket.write_all(body).unwrap();
        });
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            "test-runtime-secret-which-is-longer-than-32-bytes",
            Duration::from_secs(2),
        ).unwrap();
        let snapshot = client.learner_snapshot("account-1").unwrap();
        assert_eq!(snapshot.recorded_count, 0);
        assert_eq!(snapshot.last_edge_outcome_id, None);
        assert_eq!(snapshot.snapshot_json, document);
        server.join().unwrap();
    }

    #[test]
    fn learner_snapshot_save_posts_escaped_document() {
        let document = "{\"version\":1,\"last_edge_outcome_id\":null,\
            \"net_edge\":{\"version\":1,\"total_recorded\":0,\"last_closed_at_ms\":0,\
            \"seen_position_ids\":[],\"buckets\":[]},\
            \"indicator\":{\"version\":1,\"last_closed_at_ms\":0,\"buckets\":[]}}";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let expected = document.to_string();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut received = Vec::new();
            let mut chunk = [0u8; 512];
            loop {
                let count = socket.read(&mut chunk).unwrap();
                if count == 0 { break; }
                received.extend_from_slice(&chunk[..count]);
                if let Some(split) = received.windows(4).position(|w| w == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&received[..split]);
                    let length = header.lines()
                        .find(|line| line.to_ascii_lowercase().starts_with("content-length:"))
                        .and_then(|line| line.split_once(':'))
                        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if received.len() >= split + 4 + length { break; }
                }
            }
            let text = String::from_utf8_lossy(&received);
            assert!(text.contains("POST /internal/v1/paper/learner-snapshot HTTP/1.1"));
            assert!(text.contains(&format!("\"snapshot_json\":\"{}\"", escape_json(&expected))));
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").unwrap();
        });
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            "test-runtime-secret-which-is-longer-than-32-bytes",
            Duration::from_secs(2),
        ).unwrap();
        client.save_learner_snapshot("account-1", document).unwrap();
        server.join().unwrap();
    }

    #[test]
    fn stalled_response_cannot_exceed_the_nominal_timeout() {
        // Audit 2026-12-09 P2-3: the nominal timeout is a hard deadline
        // for the whole request. The old code retried a timed-out read
        // with a fresh full timeout, so a 500 ms read could take ~1.5 s
        // (3 x 500 ms plus sleeps) and race the 60 s refresh cadence.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            // Hold the connection open without responding; the client's
            // read must time out instead of hanging on a silent server.
            thread::sleep(Duration::from_secs(10));
            drop(socket);
        });
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            "test-runtime-secret-which-is-longer-than-32-bytes",
            Duration::from_millis(500),
        ).unwrap();
        let started = Instant::now();
        let error = client.send_with_timeout(
            "GET", "/internal/v1/runtime/calibration", b"", Duration::from_millis(500),
        ).expect_err("stalled server must time out");
        let elapsed = started.elapsed();
        assert!(error.0.contains("timeout"), "error names the timeout: {error}");
        assert!(elapsed < Duration::from_millis(1100), "elapsed {elapsed:?} exceeds the deadline");
        drop(server);
    }


    fn mock_http_server(status: u16, body: &'static str) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut received = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let count = socket.read(&mut chunk).unwrap();
                if count == 0 { break; }
                received.extend_from_slice(&chunk[..count]);
                if let Some(split) = received.windows(4).position(|w| w == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&received[..split]);
                    let length = header.lines()
                        .find(|line| line.to_ascii_lowercase().starts_with("content-length:"))
                        .and_then(|line| line.split_once(':'))
                        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if received.len() >= split + 4 + length { break; }
                }
            }
            let response = format!(
                "HTTP/1.1 {} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                status, body.len(), body
            );
            socket.write_all(response.as_bytes()).unwrap();
        });
        (port, server)
    }

    #[test]
    fn exit_intent_body_carries_decision_timestamp_only_when_present() {
        let stamped = exit_intent_body(
            "account-1", "position-1", "mint-1", "stop_loss", 1.0,
            "exit-key-1", Some(1_766_000_000_123),
        ).unwrap();
        assert!(stamped.contains(
            r#""decision_observed_at_ms":1766000000123"#), "{stamped}");
        // Missing/zero decision time is omitted (missing telemetry),
        // never serialized as 0 and never an error.
        for missing in [None, Some(0)] {
            let bare = exit_intent_body(
                "account-1", "position-1", "mint-1", "stop_loss", 1.0,
                "exit-key-1", missing,
            ).unwrap();
            assert!(!bare.contains("decision_observed_at_ms"), "{bare}");
        }
        assert!(exit_intent_body(
            "account-1", "position-1", "mint-1", "stop_loss", 0.0,
            "exit-key-1", Some(1),
        ).is_err());
    }

    #[test]
    fn exit_intent_retries_without_telemetry_when_stamped_create_fails() {
        // First (stamped) create is rejected -- e.g. replay of an
        // intent first created under an earlier decision timestamp.
        // The exit must resume via one bare retry, not trap.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let mut requests = Vec::new();
            for status in [500u16, 200] {
                let (mut socket, _) = listener.accept().unwrap();
                let mut received = Vec::new();
                let mut chunk = [0u8; 1024];
                loop {
                    let count = socket.read(&mut chunk).unwrap();
                    if count == 0 { break; }
                    received.extend_from_slice(&chunk[..count]);
                    if let Some(split) =
                        received.windows(4).position(|w| w == b"\r\n\r\n") {
                        let header = String::from_utf8_lossy(&received[..split]);
                        let length = header.lines()
                            .find(|line| line.to_ascii_lowercase()
                                .starts_with("content-length:"))
                            .and_then(|line| line.split_once(':'))
                            .and_then(|(_, value)|
                                value.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if received.len() >= split + 4 + length { break; }
                    }
                }
                requests.push(String::from_utf8_lossy(&received).into_owned());
                socket.write_all(format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: 2\r\n\
                     Connection: close\r\n\r\n{{}}"
                ).as_bytes()).unwrap();
            }
            requests
        });
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            "test-runtime-secret-which-is-longer-than-32-bytes",
            Duration::from_secs(2),
        ).unwrap();
        client.create_exit_intent(
            "account-1", "position-1", "mint-1", "stop_loss", 1.0,
            "exit-key-1", Some(1_766_000_000_123),
        ).unwrap();
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains(
            r#""decision_observed_at_ms":1766000000123"#));
        assert!(!requests[1].contains("decision_observed_at_ms"));
        assert!(requests[1].contains(r#""idempotency_key":"exit-key-1""#));
    }

    fn valid_open_request() -> PaperOpenRequest {
        use crate::market::Pattern;
        use crate::strategy::{EntryAction, StrategyDecision};
        PaperOpenRequest {
            idempotency_key: "rust-client-open-001".into(),
            mint: "synthetic-client-mint".into(),
            decision: StrategyDecision {
                action: EntryAction::EnterPaper, score: 80,
                estimated_position_sol: 0.1, pattern: Pattern::BullishBreakout,
                reasons: vec!["synthetic_test"], stages_passed: 7,
                stages_total: 7, research_mode: false, calibration_mode: false, cohort_source: crate::bootstrap::CohortSource::Normal, edge_exception: None,
            },
            entry_quote_price: 1.0, quote_age_ms: 100, quote_fresh: true,
            fill_fraction: 1.0, fee_fraction: 0.001, slippage_fraction: 0.002,
        }
    }

    #[test]
    fn persisted_open_commits_candidate_only_after_database_ack() {
        let (port, server) = mock_http_server(200, r#"{"replayed":false}"#);
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            &"runtime-client-secret-long-enough-for-hmac".to_string(),
            Duration::from_secs(2),
        ).unwrap();
        let mut book = crate::paper_execution::PaperBook::default();
        let request = valid_open_request();
        let result = book.open_persisted(
            &client, "account-uuid", request, "{}", "unit-test-engine",
            crate::edge_optimizer::SetupKey { regime: 1, setup: 3 },
        );
        assert!(result.is_ok());
        assert_eq!(book.positions().len(), 1);
        assert_eq!(
            book.positions()[0].entry_bucket,
            Some(crate::edge_optimizer::SetupKey { regime: 1, setup: 3 }),
        );
        server.join().unwrap();
    }

    #[test]
    fn persisted_open_does_not_publish_candidate_when_database_rejects_it() {
        let (port, server) = mock_http_server(503, r#"{"error":"unavailable"}"#);
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            &"runtime-client-secret-long-enough-for-hmac".to_string(),
            Duration::from_secs(2),
        ).unwrap();
        let mut book = crate::paper_execution::PaperBook::default();
        let result = book.open_persisted(
            &client, "account-uuid", valid_open_request(), "{}", "unit-test-engine",
            crate::edge_optimizer::SetupKey { regime: 1, setup: 3 },
        );
        assert!(result.is_err());
        assert!(book.positions().is_empty());
        server.join().unwrap();
    }

    #[test]
    fn startup_restore_uses_authenticated_reconciled_snapshot() {
        let body = r#"{"account":{"account_mode":"validated","paused":false,"entries_frozen":false},"positions":[{"position_id":"restored-position","mint":"restored-mint","position_mode":"validated","status":"open","remaining_token_quantity":"1.5","remaining_cost_basis_sol":"0.2","realized_net_pnl_sol":"-0.01","requested_reduction_bps":1250,"exit_review_required":true}],"seen_idempotency_keys":["rust-client-open-001"],"reconciliation":"passed","source":"postgresql_fill_ledger"}"#;
        let (port, server) = mock_http_server(200, body);
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            &"runtime-client-secret-long-enough-for-hmac".to_string(),
            Duration::from_secs(2),
        ).unwrap();
        let mut book = crate::paper_execution::PaperBook::restore_persisted(&client, "account-uuid").unwrap();
        let position = book.position("restored-position").unwrap();
        assert_eq!(position.remaining_token_quantity, 1.5);
        assert_eq!(position.realized_net_pnl_sol, -0.01);
        assert!(position.exit_review_required);
        let mut request = valid_open_request();
        request.idempotency_key = "rust-client-open-001".into();
        assert_eq!(book.open(request), Err("recovered_idempotency_key_requires_ledger_replay"));
        server.join().unwrap();
    }

    fn mock_http_server_owned(status: u16, body: String) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut received = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let count = socket.read(&mut chunk).unwrap();
                if count == 0 { break; }
                received.extend_from_slice(&chunk[..count]);
                if let Some(split) = received.windows(4).position(|w| w == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&received[..split]);
                    let length = header.lines()
                        .find(|line| line.to_ascii_lowercase().starts_with("content-length:"))
                        .and_then(|line| line.split_once(':'))
                        .and_then(|(_, value)| value.trim().parse::<usize>().ok()).unwrap_or(0);
                    if received.len() >= split + 4 + length { break; }
                }
            }
            let response = format!(
                "HTTP/1.1 {} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                status, body.len(), body
            );
            socket.write_all(response.as_bytes()).unwrap();
        });
        (port, server)
    }

    #[test]
    fn runtime_rebuilds_learner_from_authenticated_persisted_history() {
        let outcomes = (0..40).map(|i| format!(
            "{{\"outcome_id\":{},\"position_id\":\"restored-{i}\",\"regime\":1,\"setup\":7,\"net_return_fraction\":\"{}\",\"outcome_version\":2,\"manifest_digest\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"closed_at_ms\":{}}}",
            i + 1, if i % 2 == 0 { "0.019" } else { "0.021" }, i + 1
        )).collect::<Vec<_>>().join(",");
        let body = format!(
            "{{\"reconciliation\":\"passed\",\"source\":\"postgresql_reconciled_paper_edge_outcomes\",\"limit\":500,\"has_more\":false,\"next_cursor\":40,\"outcomes\":[{}]}}",
            outcomes
        );
        let (port, server) = mock_http_server_owned(200, body);
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            &"runtime-client-secret-long-enough-for-hmac".to_string(),
            Duration::from_secs(2),
        ).unwrap();
        let mut runtime = crate::strategy_runtime::AdaptiveNetEdgeRuntime::default();
        assert_eq!(runtime.restore_learner_history(&client, "account-uuid").unwrap(), 40);
        let assessment = runtime.learner.assess(crate::edge_optimizer::SetupKey { regime: 1, setup: 7 });
        assert_eq!(assessment.action, crate::edge_optimizer::EdgeAction::AllowValidated);
        assert_eq!(assessment.sample_count, 40);
        assert_eq!(assessment.risk_multiplier, 1.0);
        assert!(assessment.mean_net_return.unwrap() > 0.0);
        assert!(assessment.lower_confidence_bound.unwrap() > 0.0);
        // The mock response is the reconciled closed-outcome ledger projection;
        // the restored learner must not depend on process-local state.
        assert_eq!(runtime.learner.recorded_count(), 40);
        server.join().unwrap();
    }

    /// A close committed between two pages must not abort the refresh.
    /// Regression test for the offset-pagination failure
    /// (`edge_history_changed_during_refresh`): the server walks the
    /// monotonic outcome_id cursor, so a row inserted after page 1 is
    /// simply returned by page 2 and the restore completes with every
    /// outcome, no duplicates, no error.
    #[test]
    fn learner_refresh_survives_outcome_inserted_between_pages() {
        use std::sync::{Arc, Mutex};
        use std::sync::atomic::{AtomicBool, Ordering};

        struct StopOnDrop(Arc<AtomicBool>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        fn outcome_row(id: u64) -> String {
            format!(
                "{{\"outcome_id\":{id},\"position_id\":\"keyset-{id}\",\"regime\":1,\"setup\":7,\
                 \"net_return_fraction\":\"{}\",\"outcome_version\":2,\"manifest_digest\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"closed_at_ms\":{id}}}",
                if id % 2 == 0 { "0.019" } else { "0.021" }
            )
        }

        // The ledger starts with outcomes 1-3. Outcome 4 is committed
        // after the first page is served, exactly as a live close would.
        let store: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(vec![1, 2, 3]));
        let requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let _stop_guard = StopOnDrop(Arc::clone(&stop));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let server_store = Arc::clone(&store);
        let server_requests = Arc::clone(&requests);
        let server_stop = Arc::clone(&stop);
        let server = thread::spawn(move || {
            let mut served_pages = 0usize;
            while !server_stop.load(Ordering::SeqCst) {
                let (mut socket, _) = match listener.accept() {
                    Ok(pair) => pair,
                    Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(_) => break,
                };
                let _ = socket.set_read_timeout(Some(Duration::from_secs(2)));
                let mut received = Vec::new();
                let mut chunk = [0u8; 1024];
                loop {
                    match socket.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(count) => {
                            received.extend_from_slice(&chunk[..count]);
                            if received.windows(4).any(|w| w == b"\r\n\r\n") { break; }
                        }
                        Err(_) => break,
                    }
                }
                let target = String::from_utf8_lossy(&received)
                    .lines().next().unwrap_or("")
                    .split_whitespace().nth(1).unwrap_or("").to_string();
                server_requests.lock().unwrap().push(target.clone());
                let after = target.split("after_outcome_id=").nth(1)
                    .and_then(|rest| rest.split('&').next())
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(0);
                let limit = target.split("limit=").nth(1)
                    .and_then(|rest| rest.split('&').next())
                    .and_then(|value| value.parse::<usize>().ok())
                    .unwrap_or(500);
                // The server returns at most 2 rows per page even though the
                // client asks for 500: a page smaller than the limit is legal,
                // `has_more` is what drives the walk.
                let mut guard = server_store.lock().unwrap();
                served_pages += 1;
                let rows: Vec<u64> = guard.iter().copied()
                    .filter(|id| *id > after).take(2).collect();
                if served_pages == 1 {
                    // A close commits between page 1 and page 2.
                    guard.push(4);
                }
                let more = guard.iter().any(|id| *id > rows.last().copied().unwrap_or(after));
                let has_more = !rows.is_empty() && more;
                let next_cursor = rows.last().copied();
                let body = format!(
                    "{{\"reconciliation\":\"passed\",\"source\":\"postgresql_reconciled_paper_edge_outcomes\",\
                     \"limit\":{},\"has_more\":{},\"next_cursor\":{},\"outcomes\":[{}]}}",
                    limit, has_more,
                    next_cursor.map(|id| id.to_string()).unwrap_or_else(|| "null".into()),
                    rows.iter().map(|id| outcome_row(*id)).collect::<Vec<_>>().join(","),
                );
                drop(guard);
                let response = format!(
                    "HTTP/1.1 200 Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(), body
                );
                let _ = socket.write_all(response.as_bytes());
            }
        });
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            &"runtime-client-secret-long-enough-for-hmac".to_string(),
            Duration::from_secs(2),
        ).unwrap();
        let mut runtime = crate::strategy_runtime::AdaptiveNetEdgeRuntime::default();
        assert_eq!(runtime.restore_learner_history(&client, "account-uuid").unwrap(), 4);
        assert_eq!(runtime.learner.recorded_count(), 4);
        // The walk resumed by cursor, not by offset: page 2 asked for
        // rows after outcome 2, and the inserted outcome 4 came along.
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 2, "restore walked exactly two pages: {seen:?}");
        assert!(seen[0].contains("limit=500") && !seen[0].contains("after_outcome_id"),
            "first page starts from the beginning: {}", seen[0]);
        assert!(seen[1].contains("after_outcome_id=2"),
            "second page resumed after outcome 2: {}", seen[1]);
        drop(seen);
        // A later close is picked up by the incremental refresh, which
        // resumes from the stored cursor instead of re-walking history.
        store.lock().unwrap().push(5);
        assert_eq!(runtime.refresh_learner_history(&client, "account-uuid").unwrap(), 1);
        assert_eq!(runtime.learner.recorded_count(), 5);
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 3, "refresh fetched exactly one page: {seen:?}");
        assert!(seen[2].contains("after_outcome_id=4"),
            "refresh resumed after outcome 4: {}", seen[2]);
        drop(seen);
        drop(_stop_guard);
        server.join().unwrap();
    }

    #[test]
    fn strategy_evidence_read_fails_fast_on_stall_without_resending_request() {
        // Audit 2026-12-09 P2-3: the nominal timeout is a hard deadline
        // for the whole request. A 50 ms budget cannot cover a 100 ms
        // server stall: the read must fail fast instead of multiplying
        // the timeout across retries, and the request must still be sent
        // exactly once (never resent).
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut received = Vec::new();
            let mut chunk = [0u8; 512];
            loop {
                let count = socket.read(&mut chunk).unwrap();
                if count == 0 { break; }
                received.extend_from_slice(&chunk[..count]);
                if received.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            // Exactly one request: the client never resends, even on timeout.
            assert_eq!(received.windows(3).filter(|w| *w == b"GET").count(), 1);
            thread::sleep(Duration::from_millis(100));
            let body = r#"{"evidence":"ready"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(), body
            );
            let _ = socket.write_all(response.as_bytes());
        });
        let client = PaperLedgerClient::new(
            &format!("http://127.0.0.1:{port}"),
            "runtime-client-secret-long-enough-for-hmac",
            Duration::from_millis(50),
        ).unwrap();
        let started = Instant::now();
        let error = client.send_with_timeout(
            "GET",
            "/internal/v1/market/11111111111111111111111111111111/strategy-input-evidence",
            b"",
            Duration::from_millis(50),
        ).expect_err("100 ms stall must exceed the 50 ms deadline");
        assert!(error.0.contains("timeout"), "error names the timeout: {error}");
        assert!(started.elapsed() < Duration::from_millis(500), "deadline multiplied: {:?}", started.elapsed());
        server.join().unwrap();
    }

    #[test]
    fn json_string_escaping_handles_control_characters() {
        assert_eq!(escape_json("a\"b\nc"), "a\\\"b\\nc");
    }
}
