//! Long-running headless lab supervisor. Runs deterministic suites on a schedule.
use pumppilot_engine::adaptive_lab::run_suite as run_adaptive_suite;
use pumppilot_engine::lab::run_suite;
use pumppilot_engine::strategy_lab::run_suite as run_strategy_suite;
use pumppilot_engine::paper_execution::{run_lab_smoke, run_portfolio_lab_smoke, run_realistic_quote_paper_outcome_smoke};
use std::env;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn main() -> ExitCode {
    let (interval, max_cycles) = match parse_args() {
        Ok(v) => v,
        Err(e) => { eprintln!("argument error: {e}"); return ExitCode::from(2); }
    };
    let mut cycle = 0u64;
    loop {
        cycle += 1;
        let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let base = run_suite();
        let adaptive = run_adaptive_suite();
        let strategy = run_strategy_suite();
        let paper_execution_ok = run_lab_smoke();
        let portfolio_risk_ok = run_portfolio_lab_smoke();
        let realistic_quote_ok = run_realistic_quote_paper_outcome_smoke();
        let passed = base.passed + adaptive.passed + strategy.passed
            + usize::from(paper_execution_ok) + usize::from(portfolio_risk_ok)
            + usize::from(realistic_quote_ok);
        let failed = base.failed + adaptive.failed + strategy.failed
            + usize::from(!paper_execution_ok) + usize::from(!portfolio_risk_ok)
            + usize::from(!realistic_quote_ok);
        println!(
            "{{\"service\":\"pumppilot-headless-lab\",\"cycle\":{cycle},\"started_at_unix\":{started},\"passed\":{passed},\"failed\":{failed},\"base_scenarios\":{},\"adaptive_scenarios\":{},\"strategy_scenarios\":{},\"paper_execution_scenarios\":3,\"status\":\"{}\"}}",
            base.runs.len(), adaptive.runs.len(), strategy.runs.len(), if failed == 0 { "healthy" } else { "failed" }
        );
        if failed != 0 { return ExitCode::FAILURE; }
        if max_cycles.map(|limit| cycle >= limit).unwrap_or(false) { return ExitCode::SUCCESS; }
        thread::sleep(Duration::from_secs(interval));
    }
}

fn parse_args() -> Result<(u64, Option<u64>), String> {
    let mut interval = 60u64;
    let mut max_cycles = None;
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--interval-seconds" => {
                interval = args.next().ok_or("--interval-seconds requires a value")?
                    .parse().map_err(|_| "invalid interval")?;
                if !(1..=86_400).contains(&interval) { return Err("interval must be 1..86400".into()); }
            }
            "--max-cycles" => {
                let value: u64 = args.next().ok_or("--max-cycles requires a value")?
                    .parse().map_err(|_| "invalid max cycles")?;
                if value == 0 { return Err("max cycles must be positive".into()); }
                max_cycles = Some(value);
            }
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }
    Ok((interval, max_cycles))
}

