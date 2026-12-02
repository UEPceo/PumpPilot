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
        let entry = book.open(open_request.clone())?;
        // A byte-for-byte identical retry must return the original fill, not create another.
        if book.open(open_request)? != entry { return Err("entry idempotency mismatch".into()); }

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
        if exit.realized_net_pnl_sol >= 0.0 { wins += 1; } else { losses += 1; }
        net_pnl += exit.realized_net_pnl_sol;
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
    println!(
        "{{\"service\":\"pumppilot-paper-soak\",\"mode\":\"synthetic-paper-only\",\"transactions\":{},\"trace_events\":{},\"wins\":{},\"losses\":{},\"net_pnl_sol\":{:.12},\"idempotency_retries\":{},\"open_positions\":0,\"trace_file\":\"{}\",\"trace_chain_head\":\"{:016x}\",\"elapsed_ms\":{},\"status\":\"passed\"}}",
        transactions, trace_events, wins, losses, net_pnl, transactions * 2,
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
}
