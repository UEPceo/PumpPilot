//! One-shot collector-to-engine StrategyInput bridge for the disarmed LIVE observer.
//! Reads a single authenticated collector envelope from stdin and emits a decision report.
//! It never signs, builds transactions, or broadcasts.
use pumppilot_engine::collector_strategy_input::{
    adapt_collector_strategy_input, decode_collector_strategy_input_json,
};
use std::env;
use std::io::{self, Read};
use std::time::{SystemTime, UNIX_EPOCH};

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

fn escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn main() {
    let mint = match env::args().nth(1) {
        Some(value) => value,
        None => {
            eprintln!("usage: live_strategy_input_adapter <mint>");
            std::process::exit(2);
        }
    };
    let mut raw = String::new();
    if io::stdin().read_to_string(&mut raw).is_err() || raw.is_empty() {
        println!("{}", r#"{"status":"blocked","reason":"collector_envelope_missing"}"#);
        std::process::exit(1);
    }
    let envelope = match decode_collector_strategy_input_json(raw.as_bytes(), &mint) {
        Ok(value) => value,
        Err(error) => {
            println!("{{\"status\":\"blocked\",\"reason\":\"collector_decode_failed\",\"detail\":\"{}\"}}", escape(&format!("{error:?}")));
            std::process::exit(1);
        }
    };
    let build = match adapt_collector_strategy_input(envelope, &mint, now_ms()) {
        Ok(value) => value,
        Err(error) => {
            println!("{{\"status\":\"blocked\",\"reason\":\"collector_evidence_rejected\",\"detail\":\"{}\"}}", escape(&format!("{error:?}")));
            std::process::exit(1);
        }
    };
    let decision = build.evaluate();
    let reasons = decision.reasons.iter().map(|reason| format!("\"{}\"", escape(reason))).collect::<Vec<_>>().join(",");
    println!(
        "{{\"status\":\"validated\",\"action\":\"{:?}\",\"score\":{},\"estimated_position_sol\":{},\"stages_passed\":{},\"stages_total\":{},\"missing_evidence\":[{}],\"reasons\":[{}],\"transaction_built\":false,\"signature_created\":false,\"network_broadcast\":false}}",
        decision.action, decision.score, decision.estimated_position_sol,
        decision.stages_passed, decision.stages_total,
        build.missing_evidence.iter().map(|v| format!("\"{}\"", escape(v))).collect::<Vec<_>>().join(","),
        reasons
    );
}
