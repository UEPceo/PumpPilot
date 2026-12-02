//! Persistent paper supervisor. Startup is fail-closed: restore and learner history
//! must reconcile with PostgreSQL before the service reports ready. No market adapter
//! is connected here, so this daemon deliberately does not create or close positions.
use pumppilot_engine::paper_execution::PaperBook;
use pumppilot_engine::paper_ledger_client::PaperLedgerClient;
use pumppilot_engine::strategy_runtime::AdaptiveNetEdgeRuntime;
use std::env;
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

fn required(name: &str) -> Result<String, String> {
    env::var(name).map_err(|_| format!("missing_required_env:{name}"))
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
        "{{\"service\":\"pumppilot-paper-runtime\",\"status\":\"ready\",\"mode\":\"paper_only\",\"restored_positions\":{},\"restored_closed_outcomes\":{},\"new_entries_frozen\":{},\"strategy_paused\":{},\"market_adapter\":\"not_configured_no_entries\"}}",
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
        // Append only newly committed outcomes after the full position snapshot reconciles.
        // Any partial page or integrity failure durably freezes the account.
        match runtime.refresh_learner_history(&client, &account_id) {
            Ok(outcomes) => println!(
                "{{\"service\":\"pumppilot-paper-runtime\",\"status\":\"healthy\",\"cycle\":{},\"positions\":{},\"new_closed_outcomes\":{},\"entries_frozen\":{},\"strategy_paused\":{},\"market_adapter\":\"not_configured_no_entries\"}}",
                cycles, book.positions().len(), outcomes, book.risk_state().new_entries_frozen,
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
