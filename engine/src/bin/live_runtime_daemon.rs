//! Shipped control plane for the live runtime. Boots in paper mode.
//! `--arm` refuses: this process does not load OOS evidence or signer secrets
//! and cannot reach mainnet. `--disarm` latches the kill switch.
use pumppilot_engine::live_runtime::{parse_command, run_control, ControlCommand, LiveConfig};
use std::env;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let command = match parse_command(&args) {
        Ok(ControlCommand::Help) => {
            eprintln!("pumppilot-live-runtime stays paper. --disarm latches the kill switch. --arm refuses while no strategy has passed the OOS gates.");
            return ExitCode::SUCCESS;
        }
        Ok(command) => command,
        Err(reason) => {
            eprintln!("{reason}");
            return ExitCode::from(2);
        }
    };
    let pairs: Vec<(String, String)> = env::vars().collect();
    let refs: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    let report = run_control(LiveConfig::parse(&refs), command);
    println!("{}", report.stdout);
    ExitCode::from(report.exit_code)
}
