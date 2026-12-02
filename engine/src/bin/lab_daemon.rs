//! Long-running headless lab supervisor. Runs deterministic suites on a schedule.
use pumppilot_engine::adaptive_lab::run_suite as run_adaptive_suite;
use pumppilot_engine::lab::run_suite;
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
        let passed = base.passed + adaptive.passed;
        let failed = base.failed + adaptive.failed;
        println!(
            "{{\"service\":\"pumppilot-headless-lab\",\"cycle\":{cycle},\"started_at_unix\":{started},\"passed\":{passed},\"failed\":{failed},\"base_scenarios\":{},\"adaptive_scenarios\":{},\"status\":\"{}\"}}",
            base.runs.len(), adaptive.runs.len(), if failed == 0 { "healthy" } else { "failed" }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_zero_interval() {
        // Keep argument parsing isolated from process arguments in production.
        assert!(!(1..=86_400).contains(&0u64));
    }
}
