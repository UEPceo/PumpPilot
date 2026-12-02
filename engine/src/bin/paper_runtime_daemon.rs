//! Persistent paper supervisor. Startup is fail-closed: restore and learner history
//! must reconcile with PostgreSQL before the service reports ready. Market observations
//! can request durable review/reduction directives, but no quote-backed exit is executed.
use pumppilot_engine::paper_execution::PaperBook;
use pumppilot_engine::paper_ledger_client::PaperLedgerClient;
use pumppilot_engine::adaptive::{PositionAction, RegimeObservation};
use pumppilot_engine::paper_snapshot::MarketContextSnapshot;
use std::collections::HashMap;
use pumppilot_engine::strategy_runtime::AdaptiveNetEdgeRuntime;
use std::env;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn required(name: &str) -> Result<String, String> {
    env::var(name).map_err(|_| format!("missing_required_env:{name}"))
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

fn persist_and_apply_market_directives(
    client: &PaperLedgerClient, account_id: &str, book: &mut PaperBook,
    runtime: &mut AdaptiveNetEdgeRuntime,
) -> Result<usize, String> {
    let positions = book.positions().into_iter()
        .filter(|position| !position.closed)
        .map(|position| (position.position_id.clone(), position.mint.clone()))
        .collect::<Vec<_>>();
    let mut contexts: HashMap<String, MarketContextSnapshot> = HashMap::new();
    let mut directives_written = 0usize;
    for (position_id, mint) in positions {
        let context = if let Some(existing) = contexts.get(&mint) {
            existing.clone()
        } else {
            let loaded = client.market_context(&mint).unwrap_or(MarketContextSnapshot {
                feed_healthy: false, market_data_fresh: false, price_change_pct: None, liquidity_drop_pct: None,
            });
            contexts.insert(mint.clone(), loaded.clone());
            loaded
        };
        let observation = RegimeObservation {
            feed_healthy: context.feed_healthy && context.market_data_fresh,
            sell_quote_fresh: false, liquidity_drop_pct: context.liquidity_drop_pct,
            drawdown_from_peak_pct: None, price_change_pct: context.price_change_pct,
            organic_buyers_change_pct: None, volatility_ratio: None,
            strategy_expectancy_bps: None, strategy_closed_trade_count: 0,
        };
        let decision = runtime.evaluate_position_market(&position_id, &observation);
        let reason = if decision.reasons.is_empty() { "market_observation".to_string() }
            else { decision.reasons.join("|") };
        for action in &decision.actions {
            let already_applied = match action {
                PositionAction::FreezeNewEntries => book.risk_state().new_entries_frozen,
                PositionAction::PauseStrategy => book.risk_state().strategy_paused,
                PositionAction::TightenRisk => true,
                PositionAction::ReduceExposure { basis_points } => book.position(&position_id)
                    .map(|p| p.requested_reduction_bps >= *basis_points).unwrap_or(false),
                PositionAction::ExitReview => book.position(&position_id)
                    .map(|p| p.exit_review_required).unwrap_or(false),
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
        println!(
            "{{\"service\":\"pumppilot-paper-runtime\",\"event\":\"market_position_observed\",\"position_id\":\"{}\",\"mint\":\"{}\",\"regime\":\"{:?}\",\"actions\":\"{:?}\",\"market_data_fresh\":{},\"feed_healthy\":{},\"sell_quote_fresh\":false}}",
            position_id, mint, decision.regime, decision.actions, context.market_data_fresh, context.feed_healthy
        );
    }
    Ok(directives_written)
}
fn run() -> Result<(), String> {
    let base_url = required("PUMPPILOT_INTERNAL_API_URL")?;
    let secret = required("PUMPPILOT_INTERNAL_PAPER_SECRET")?;
    let account_id = required("PAPER_ACCOUNT_ID")?;
    let interval: u64 = env::var("PAPER_RECONCILE_INTERVAL_SECONDS")
        .unwrap_or_else(|_| "15".into()).parse().map_err(|_| "invalid_reconcile_interval")?;
    if !(5..=300).contains(&interval) { return Err("reconcile_interval_must_be_5_to_300_seconds".into()); }
    let client = PaperLedgerClient::new(&base_url, &secret, Duration::from_secs(5))
        .map_err(|e| e.to_string())?;

    // Both restores must succeed before the daemon announces readiness.
    let mut book = match PaperBook::restore_persisted(&client, &account_id) {
        Ok(book) => book,
        Err(error) => {
            let _ = client.freeze_account(&account_id, "startup_position_recovery_failed");
            return Err(format!("startup_position_recovery_failed:{error}"));
        }
    };
    let mut runtime = AdaptiveNetEdgeRuntime::default();
    let restored = match runtime.restore_learner_history(&client, &account_id) {
        Ok(count) => count,
        Err(error) => {
            let _ = client.freeze_account(&account_id, "startup_edge_history_recovery_failed");
            return Err(format!("startup_edge_history_recovery_failed:{error}"));
        }
    };
    println!(
        "{{\"service\":\"pumppilot-paper-runtime\",\"status\":\"ready\",\"mode\":\"paper_only\",\"restored_positions\":{},\"restored_closed_outcomes\":{},\"new_entries_frozen\":{},\"strategy_paused\":{},\"market_adapter\":\"dexscreener_context_no_execution_quote\"}}",
        book.positions().len(), restored, book.risk_state().new_entries_frozen,
        book.risk_state().strategy_paused
    );

    let mut cycles = 0u64;
    loop {
        thread::sleep(Duration::from_secs(interval));
        cycles += 1;
        if let Err(error) = book.reconcile_persisted(&client, &account_id) {
            eprintln!("paper_runtime_integrity_failure={error}");
            // The book remains paused/frozen and the same latch is written to PostgreSQL.
            continue;
        }
        // Observe open positions independently; persist each directive before local mutation.
        let directives = match persist_and_apply_market_directives(&client, &account_id, &mut book, &mut runtime) {
            Ok(count) => count,
            Err(error) => {
                let _ = client.freeze_account(&account_id, "market_observation_or_directive_persistence_failed");
                eprintln!("paper_runtime_market_observation_failure={error}");
                return Err(error);
            }
        };
        // Append only newly committed outcomes after the full position snapshot reconciles.
        match runtime.refresh_learner_history(&client, &account_id) {
            Ok(outcomes) => println!(
                "{{\"service\":\"pumppilot-paper-runtime\",\"status\":\"healthy\",\"cycle\":{},\"positions\":{},\"new_closed_outcomes\":{},\"directives_persisted\":{},\"entries_frozen\":{},\"strategy_paused\":{},\"market_adapter\":\"dexscreener_context_no_execution_quote\"}}",
                cycles, book.positions().len(), outcomes, directives, book.risk_state().new_entries_frozen,
                book.risk_state().strategy_paused
            ),
            Err(error) => {
                let _ = client.freeze_account(&account_id, "periodic_edge_history_recovery_failed");
                eprintln!("paper_runtime_edge_history_failure={error}");
                return Err(error);
            }
        }
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => { eprintln!("paper_runtime_fatal={error}"); ExitCode::FAILURE }
    }
}
