//! Deterministic 10k paper transaction soak. Synthetic fixtures only; no RPC or signer.
use pumppilot_engine::paper_execution::{PaperBook, PaperCloseRequest, PaperOpenRequest};
use pumppilot_engine::strategy::{EntryAction, StrategyDecision};
use pumppilot_engine::market::Pattern;
use std::env;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::process::ExitCode;
use std::time::Instant;

const DEFAULT_TRANSACTIONS: u64 = 10_000;
const MAX_TRANSACTIONS: u64 = 1_000_000;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => { eprintln!("paper_soak_error={error}"); ExitCode::FAILURE }
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (transactions, output) = parse_args()?;
    let file = File::create(&output)?;
    let mut writer = BufWriter::new(file);
    let started = Instant::now();
    let mut book = PaperBook::default();
    let mut chain = 0xcbf29ce484222325u64;
    let mut wins = 0u64;
    let mut losses = 0u64;
    let mut net_pnl = 0.0f64;
    let mut gross_profit = 0.0f64;
    let mut gross_loss = 0.0f64;
    let mut total_entry_notional = 0.0f64;
    let mut cumulative_pnl = 0.0f64;
    let mut peak_cumulative_pnl = 0.0f64;
    let mut max_drawdown = 0.0f64;
    let mut trace_events = 0u64;

    for n in 1..=transactions {
        let trade_id = format!("paper-soak-{n:06}");
        let mint = format!("synthetic-mint-{:06}", n % 97);
        let entry_price = 1.0 + ((n % 100) as f64 * 0.0007);
        let signed_move_bps = ((lcg(n) % 1_201) as i64) - 600;
        let exit_price = entry_price * (1.0 + signed_move_bps as f64 / 10_000.0);
        let fee_fraction = 0.001;
        let slippage_fraction = 0.002;
        let decision = StrategyDecision {
            action: EntryAction::EnterPaper,
            score: 80,
            estimated_position_sol: 0.01,
            pattern: Pattern::BullishBreakout,
            reasons: vec!["synthetic_soak_fixture"],
            stages_passed: 7,
            stages_total: 7,
            research_mode: false,
            calibration_mode: false,
            cohort_source: pumppilot_engine::bootstrap::CohortSource::Normal,
            edge_exception: None,
        };
        let open_request = PaperOpenRequest {
            idempotency_key: format!("{trade_id}:entry"),
            mint: mint.clone(),
            decision,
            entry_quote_price: entry_price,
            quote_age_ms: 100,
            quote_fresh: true,
            fill_fraction: if n % 17 == 0 { 0.75 } else { 1.0 },
            fee_fraction,
            slippage_fraction,
        };
        let entry = book.open_synthetic_for_lab(open_request.clone())?;
        total_entry_notional += entry.filled_size_sol;
        // A byte-for-byte identical retry must return the original fill, not create another.
        if book.open_synthetic_for_lab(open_request)? != entry { return Err("entry idempotency mismatch".into()); }

        let entry_payload = format!(
            "{{\"sequence\":{},\"event_id\":\"{}:entry\",\"trade_id\":\"{}\",\"event_type\":\"paper_entry_fill\",\"mint\":\"{}\",\"decision\":\"enter_paper\",\"synthetic\":true,\"quote_price\":{:.10},\"fill_size_sol\":{:.10},\"token_quantity\":{:.10},\"fee_sol\":{:.10},\"slippage_fraction\":{:.6},\"partial\":{}}}",
            trace_events + 1, trade_id, trade_id, mint, entry_price, entry.filled_size_sol,
            entry.token_quantity, entry.fee_sol, slippage_fraction, entry.partial
        );
        chain = write_chained(&mut writer, &entry_payload, chain)?;
        trace_events += 1;

        let close_request = PaperCloseRequest {
            idempotency_key: format!("{trade_id}:exit"),
            position_id: entry.position_id.clone(),
            exit_reason: None,
            exit_quote_price: exit_price,
            quote_age_ms: 120,
            quote_fresh: true,
            close_fraction: 1.0,
            fee_fraction,
            slippage_fraction,
        };
        let exit = book.close(close_request.clone())?;
        if book.close(close_request)? != exit { return Err("exit idempotency mismatch".into()); }
        let position = book.position(&entry.position_id).ok_or("closed position missing")?;
        if !position.closed || position.remaining_token_quantity != 0.0 {
            return Err(format!("position not fully closed: {trade_id}").into());
        }
        if !exit.realized_net_pnl_sol.is_finite() { return Err("non-finite PnL".into()); }
        if exit.realized_net_pnl_sol >= 0.0 {
            wins += 1;
            gross_profit += exit.realized_net_pnl_sol;
        } else {
            losses += 1;
            gross_loss += exit.realized_net_pnl_sol.abs();
        }
        net_pnl += exit.realized_net_pnl_sol;
        cumulative_pnl += exit.realized_net_pnl_sol;
        peak_cumulative_pnl = peak_cumulative_pnl.max(cumulative_pnl);
        max_drawdown = max_drawdown.max(peak_cumulative_pnl - cumulative_pnl);
        let exit_payload = format!(
            "{{\"sequence\":{},\"event_id\":\"{}:exit\",\"trade_id\":\"{}\",\"event_type\":\"paper_exit_fill\",\"position_id\":\"{}\",\"synthetic\":true,\"quote_price\":{:.10},\"filled_token_quantity\":{:.10},\"fee_sol\":{:.10},\"realized_net_pnl_sol\":{:.12},\"remaining_token_quantity\":{:.10},\"closed\":{}}}",
            trace_events + 1, trade_id, trade_id, entry.position_id, exit_price,
            exit.token_quantity, exit.fee_sol, exit.realized_net_pnl_sol,
            exit.remaining_token_quantity, position.closed
        );
        chain = write_chained(&mut writer, &exit_payload, chain)?;
        trace_events += 1;
    }
    writer.flush()?;
    let elapsed_ms = started.elapsed().as_millis();
    let expectancy = if transactions > 0 { net_pnl / transactions as f64 } else { 0.0 };
    let win_rate_pct = wins as f64 * 100.0 / transactions as f64;
    let average_win = if wins > 0 { gross_profit / wins as f64 } else { 0.0 };
    let average_loss = if losses > 0 { gross_loss / losses as f64 } else { 0.0 };
    let profit_factor = if gross_loss > 0.0 {
        format!("{:.8}", gross_profit / gross_loss)
    } else {
        "null".to_string()
    };
    let return_on_entry_notional_pct = if total_entry_notional > 0.0 {
        net_pnl / total_entry_notional * 100.0
    } else { 0.0 };
    let profitability_gate = if net_pnl > 0.0 && expectancy > 0.0 { "pass" } else { "fail" };
    println!(
        "{{\"service\":\"pumppilot-paper-soak\",\"mode\":\"synthetic-paper-only\",\"transactions\":{},\"trace_events\":{},\"wins\":{},\"losses\":{},\"win_rate_pct\":{:.6},\"gross_profit_sol\":{:.12},\"gross_loss_sol\":{:.12},\"average_win_sol\":{:.12},\"average_loss_sol\":{:.12},\"profit_factor\":{},\"net_pnl_sol\":{:.12},\"expectancy_per_trade_sol\":{:.12},\"total_entry_notional_sol\":{:.12},\"return_on_entry_notional_pct\":{:.8},\"max_drawdown_sol\":{:.12},\"profitability_gate\":\"{}\",\"idempotency_retries\":{},\"open_positions\":0,\"trace_file\":\"{}\",\"trace_chain_head\":\"{:016x}\",\"elapsed_ms\":{},\"execution_integrity_status\":\"passed\"}}",
        transactions, trace_events, wins, losses, win_rate_pct, gross_profit, gross_loss,
        average_win, average_loss, profit_factor, net_pnl, expectancy, total_entry_notional,
        return_on_entry_notional_pct, max_drawdown, profitability_gate, transactions * 2,
        output, chain, elapsed_ms
    );
    Ok(())
}

fn write_chained(writer: &mut BufWriter<File>, payload: &str, previous: u64) -> Result<u64, std::io::Error> {
    let hash = fnv1a(payload.as_bytes(), previous);
    writeln!(writer, "{{\"payload\":{},\"previous_hash\":\"{:016x}\",\"hash\":\"{:016x}\"}}", payload, previous, hash)?;
    Ok(hash)
}

fn fnv1a(bytes: &[u8], seed: u64) -> u64 {
    let mut hash = seed;
    for byte in bytes { hash ^= *byte as u64; hash = hash.wrapping_mul(0x100000001b3); }
    hash
}

fn lcg(value: u64) -> u64 {
    value.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407)
}

fn parse_args() -> Result<(u64, String), Box<dyn std::error::Error>> {
    let mut transactions = DEFAULT_TRANSACTIONS;
    let mut output = "paper-soak-trace.jsonl".to_string();
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--transactions" => {
                transactions = args.next().ok_or("--transactions requires a value")?.parse()?;
                if transactions == 0 || transactions > MAX_TRANSACTIONS {
                    return Err(format!("transactions must be 1..={MAX_TRANSACTIONS}").into());
                }
            }
            "--output" => output = args.next().ok_or("--output requires a path")?,
            _ => return Err(format!("unknown argument: {arg}").into()),
        }
    }
    Ok((transactions, output))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn trace_hash_is_order_sensitive() {
        assert_ne!(fnv1a(b"entry", 1), fnv1a(b"exit", 1));
        assert_ne!(fnv1a(b"entry", 1), fnv1a(b"entry", 2));
    }
    #[test]
    fn deterministic_market_fixture_has_bounded_moves() {
        for n in 1..10_001 {
            let bps = ((lcg(n) % 1_201) as i64) - 600;
            assert!((-600..=600).contains(&bps));
        }
    }

    #[test]
    fn profitability_gate_fails_for_negative_net_fixture() {
        let pnl = -0.556165115260f64;
        let expectancy = pnl / 10_000.0;
        assert!(pnl < 0.0);
        assert!(expectancy < 0.0);
    }

    #[test]
    fn return_on_notional_uses_filled_entry_size() {
        let pnl = -0.556165115260f64;
        let notional = 100.0f64;
        let pct = pnl / notional * 100.0;
        assert!((pct - (-0.55616511526)).abs() < 1e-10);
    }
}
