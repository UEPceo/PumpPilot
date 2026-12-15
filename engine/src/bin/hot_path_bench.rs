//! Hot-path micro-benchmark against the current `main` APIs:
//! TradeEvent CPI decode -> CurveMirror update -> pure exit `recommend()`
//! -> indicative round-trip quote.
//!
//! Synthetic, deterministic input. This measures IN-PROCESS CPU latency
//! only: it does not measure network, RPC, Yellowstone, Postgres, signing,
//! Jito submission, Solana landing or confirmation latency, and its numbers
//! must never be quoted as order-submission or end-to-end trading latency.
//! The mirror quotes exercised here are indicative only
//! (`execution_ready=false`); nothing here authorizes an entry or an exit.
//!
//!   cargo run --release --locked --bin hot_path_bench -- --events 1000000
use std::time::Instant;

use pumppilot_engine::curve_mirror::{CurveEvent, CurveMirror};
use pumppilot_engine::exit_engine::{recommend, ExitConfig, ExitObservation};
use pumppilot_engine::latency::{EventClock, PipelineLatency, Stage};
use pumppilot_engine::pump_trade_event::{PumpTradeEvent, EVENT_IX_TAG, TRADE_EVENT_DISCRIMINATOR};

/// One synthetic emit-CPI TradeEvent frame in the 217-byte core layout that
/// `PumpTradeEvent::decode_cpi` accepts on `main`.
fn event_bytes(mint_id: u64, is_buy: bool, vsol: u64, vtok: u64) -> Vec<u8> {
    let mut p = EVENT_IX_TAG.to_vec();
    p.extend_from_slice(&TRADE_EVENT_DISCRIMINATOR);
    let mut mint = [0u8; 32];
    // +1: the all-zero mint is invalid and CurveMirror rejects it.
    mint[..8].copy_from_slice(&(mint_id + 1).to_le_bytes());
    p.extend_from_slice(&mint);
    p.extend_from_slice(&10_000_000u64.to_le_bytes()); // sol_amount
    p.extend_from_slice(&300_000_000_000u64.to_le_bytes()); // token_amount
    p.push(is_buy as u8);
    p.extend_from_slice(&[9u8; 32]); // user
    p.extend_from_slice(&1_765_000_000i64.to_le_bytes()); // timestamp
    p.extend_from_slice(&vsol.to_le_bytes());
    p.extend_from_slice(&vtok.to_le_bytes());
    p.extend_from_slice(&(vsol - 30_000_000_000).to_le_bytes()); // real_sol_reserves
    p.extend_from_slice(&(vtok - 279_900_000_000_000).to_le_bytes()); // real_token_reserves
    p.extend_from_slice(&[3u8; 32]); // fee_recipient
    for v in [95u64, 95_000] {
        p.extend_from_slice(&v.to_le_bytes()); // fee_basis_points, fee
    }
    p.extend_from_slice(&[4u8; 32]); // creator
    for v in [30u64, 30_000] {
        p.extend_from_slice(&v.to_le_bytes()); // creator_fee_basis_points, creator_fee
    }
    p
}

fn parse_events(args: &[String]) -> u64 {
    let mut events: u64 = 1_000_000;
    let mut i = 1;
    while i < args.len() {
        if args[i] == "--events" {
            events = args
                .get(i + 1)
                .and_then(|v| v.parse().ok())
                .filter(|v| (1_000..=50_000_000).contains(v))
                .unwrap_or_else(|| {
                    eprintln!("--events must be 1000..=50000000");
                    std::process::exit(2)
                });
            i += 2;
        } else {
            eprintln!("unknown argument: {}", args[i]);
            std::process::exit(2);
        }
    }
    events
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let events = parse_events(&args);
    let mints = 2_000u64;
    let frames: Vec<Vec<u8>> = (0..4_096u64)
        .map(|i| {
            let vsol = 30_000_000_000 + (i % 400) * 100_000_000;
            let vtok = (1_073_000_000_000_000u128 * 30_000_000_000u128 / vsol as u128) as u64;
            event_bytes(i % mints, i % 3 != 0, vsol, vtok)
        })
        .collect();
    // CurveEvent owns its signature; pre-build them so the mirror stage
    // measures the same clone the daemon pays, not string formatting.
    let signatures: Vec<String> = (0..frames.len())
        .map(|i| format!("bench-signature-{i}"))
        .collect();
    // Same exit parameters the PAPER daemon configures today.
    let exit_config = ExitConfig {
        hard_stop_fraction: 0.20,
        first_take_profit_fraction: 0.35,
        first_take_profit_close_fraction: 0.5,
        final_take_profit_fraction: 1.0,
        trailing_activation_fraction: 0.20,
        trailing_drawdown_fraction: 0.15,
        max_hold_seconds: 600,
        minimum_liquidity_ratio: 0.70,
        max_quote_age_ms: 3_000,
    };
    // Synthetic entry price: the initial curve ratio used to build frames.
    let entry_price = 30_000_000_000f64 / 1_073_000_000_000_000f64;

    let mut mirror = CurveMirror::new();
    let latency = PipelineLatency::new();
    let mut decode_errors = 0u64;
    let mut mirror_errors = 0u64;
    let mut quote_errors = 0u64;
    let mut exit_recommendations = 0u64;
    let started = Instant::now();
    for n in 0..events {
        let frame_index = (n % frames.len() as u64) as usize;
        let frame = &frames[frame_index];
        let mut clock = EventClock::start();
        let event = match PumpTradeEvent::decode_cpi(frame) {
            Ok(event) => event,
            Err(_) => {
                decode_errors += 1;
                continue;
            }
        };
        clock.mark(&latency, Stage::Decode);
        let slot = 1_000_000 + n / 50;
        let mint = event.mint;
        // Mirror stage includes CurveEvent construction, as in the daemon.
        let applied = mirror.apply(CurveEvent {
            signature: signatures[frame_index].clone(),
            slot,
            transaction_index: Some(n % 50),
            event_index: 0,
            provider_agreement_count: 2,
            confirmed: true,
            quote_mint: None,
            event,
        });
        if applied.is_err() {
            mirror_errors += 1;
        }
        clock.mark(&latency, Stage::MirrorUpdate);
        if let Some(state) = mirror.get(&mint) {
            let current_price =
                state.virtual_sol_reserves as f64 / state.virtual_token_reserves as f64;
            let recommendation = recommend(
                exit_config,
                ExitObservation {
                    entry_price,
                    current_price,
                    peak_price: entry_price.max(current_price),
                    entry_liquidity: None,
                    current_liquidity: None,
                    held_seconds: n % 700,
                    quote_age_ms: 0,
                    creator_sold: false,
                    first_take_profit_already_taken: false,
                },
            );
            if let Ok(recommendation) = recommendation {
                if recommendation.reason.is_some() {
                    exit_recommendations += 1;
                }
            }
        }
        clock.mark(&latency, Stage::Decision);
        // Indicative only: execution_ready stays false by construction.
        let quote = mirror.indicative_round_trip(&mint, 50_000_000);
        if quote.is_err() {
            quote_errors += 1;
        }
        std::hint::black_box(&quote);
        clock.mark(&latency, Stage::Quote);
        clock.finish(&latency);
    }
    let elapsed = started.elapsed();
    let report = latency.report_json();
    println!(
        "{{\"measurement\":\"in_process_cpu_only\",\"network_rpc_yellowstone_landing_measured\":false,\
         \"execution_ready\":false,\"events\":{},\"elapsed_ms\":{},\"events_per_second\":{:.0},\
         \"mirrored_mints\":{},\"decode_errors\":{},\"mirror_errors\":{},\"quote_errors\":{},\
         \"exit_recommendations\":{},\"report\":{}}}",
        events,
        elapsed.as_millis(),
        events as f64 / elapsed.as_secs_f64(),
        mirror.len(),
        decode_errors,
        mirror_errors,
        quote_errors,
        exit_recommendations,
        report
    );
}
