//! Headless virtual-lab runner used by developers and CI. No phone or live market feed required.
use pumppilot_engine::lab::run_suite;
use pumppilot_engine::adaptive_lab::run_suite as run_adaptive_suite;
use pumppilot_engine::strategy_lab::run_suite as run_strategy_suite;
use pumppilot_engine::paper_execution::{run_lab_smoke, run_portfolio_lab_smoke, run_realistic_quote_paper_outcome_smoke};
use std::env;
use std::process::ExitCode;
use std::time::Instant;

fn main() -> ExitCode {
    let repeat = match parse_repeat() {
        Ok(value) => value,
        Err(message) => { eprintln!("argument error: {message}"); return ExitCode::from(2); }
    };
    let started = Instant::now();
    let mut total_passed = 0usize;
    let mut total_failed = 0usize;
    for iteration in 1..=repeat {
        let report = run_suite();
        let adaptive = run_adaptive_suite();
        let strategy = run_strategy_suite();
        let paper_execution_ok = run_lab_smoke();
        let portfolio_risk_ok = run_portfolio_lab_smoke();
        let realistic_quote_ok = run_realistic_quote_paper_outcome_smoke();
        let passed = report.passed + adaptive.passed + strategy.passed
            + usize::from(paper_execution_ok) + usize::from(portfolio_risk_ok)
            + usize::from(realistic_quote_ok);
        let failed = report.failed + adaptive.failed + strategy.failed
            + usize::from(!paper_execution_ok) + usize::from(!portfolio_risk_ok)
            + usize::from(!realistic_quote_ok);
        total_passed += passed;
        total_failed += failed;
        println!("iteration={iteration}/{repeat} passed={passed} failed={failed} (rugpull={} adaptive={} strategy={})", report.passed, adaptive.passed, strategy.passed);
        for run in report.runs {
            println!(
                "scenario={} expected_block={} actual_block={} result={} severity={:?} risk={} coverage={} flags={:?}",
                run.scenario.name(), run.expected_block, run.assessment.block_new_entries,
                if run.expectation_met { "PASS" } else { "FAIL" },
                run.assessment.severity, run.assessment.risk_index,
                run.assessment.data_coverage_pct, run.assessment.flags
            );
        }
        println!("scenario=paper_execution_open_close_smoke result={}", if paper_execution_ok { "PASS" } else { "FAIL" });
        println!("scenario=portfolio_capital_and_concurrency result={}", if portfolio_risk_ok { "PASS" } else { "FAIL" });
        println!(
            "scenario=realistic_negative_round_trip_paper_outcome result={} closed_outcome_reached_edge_history_and_learner={}",
            if realistic_quote_ok { "PASS" } else { "FAIL" },
            realistic_quote_ok,
        );
        for run in strategy.runs {
            println!(
                "scenario={} result={} score={} stages={}/{} pattern={:?} paper_size_sol={} reasons={:?}",
                run.scenario.name(), if run.expectation_met { "PASS" } else { "FAIL" },
                run.decision.score, run.decision.stages_passed, run.decision.stages_total,
                run.decision.pattern, run.decision.estimated_position_sol, run.decision.reasons
            );
        }
        for run in adaptive.runs {
            println!(
                "scenario={} result={} decisions={} final_regime={:?} actions={:?}",
                run.scenario.name(), if run.expectation_met { "PASS" } else { "FAIL" },
                run.decisions.len(), run.decisions.last().map(|d| d.regime),
                run.decisions.last().map(|d| d.actions.clone())
            );
        }
    }
    let elapsed = started.elapsed();
    println!(
        "VIRTUAL_LAB_SUMMARY repeat={repeat} passed={total_passed} failed={total_failed} elapsed_ms={}",
        elapsed.as_millis()
    );
    if total_failed == 0 { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}

fn parse_repeat() -> Result<usize, String> {
    let mut args = env::args().skip(1);
    let mut repeat = 1usize;
    while let Some(arg) = args.next() {
        if arg == "--repeat" {
            let value = args.next().ok_or("--repeat requires a positive integer")?;
            repeat = value.parse::<usize>().map_err(|_| "--repeat must be a positive integer")?;
            if !(1..=10_000).contains(&repeat) { return Err("--repeat must be between 1 and 10000".into()); }
        } else {
            return Err(format!("unknown argument: {arg}"));
        }
    }
    Ok(repeat)
}
