//! Prequential synthetic experiment for adaptive net-edge filtering.
//! The market regime is latent; the learner receives a delayed regime signal.
//! This is a stress harness, not market data or evidence of profitability.
use pumppilot_engine::edge_optimizer::{ClosedTradeOutcome, EdgeAction, NetEdgeLearner, SetupKey};
use std::env;
use std::process::ExitCode;

const REGIME_SIGNAL_LAG: u64 = 20;

#[derive(Default, Clone)]
struct Stats {
    trades: u64, wins: u64, losses: u64, pnl: f64, gross_profit: f64,
    gross_loss: f64, cumulative: f64, peak: f64, max_dd: f64, notional: f64,
}
impl Stats {
    fn add(&mut self, pnl: f64, notional: f64) {
        self.trades += 1;
        if pnl >= 0.0 { self.wins += 1; self.gross_profit += pnl; }
        else { self.losses += 1; self.gross_loss += -pnl; }
        self.pnl += pnl; self.cumulative += pnl; self.peak = self.peak.max(self.cumulative);
        self.max_dd = self.max_dd.max(self.peak - self.cumulative); self.notional += notional;
    }
    fn json(&self) -> String {
        let pf = if self.gross_loss > 0.0 { format!("{:.8}", self.gross_profit/self.gross_loss) } else { "null".into() };
        format!(
            "{{\"trades\":{},\"wins\":{},\"losses\":{},\"win_rate_pct\":{:.6},\"net_pnl_sol\":{:.12},\"expectancy_sol\":{:.12},\"profit_factor\":{},\"max_drawdown_sol\":{:.12},\"return_on_notional_pct\":{:.8}}}",
            self.trades,self.wins,self.losses,
            if self.trades>0 {self.wins as f64*100.0/self.trades as f64}else{0.0},
            self.pnl,if self.trades>0 {self.pnl/self.trades as f64}else{0.0},
            pf,self.max_dd,if self.notional>0.0 {self.pnl/self.notional*100.0}else{0.0}
        )
    }
}

fn lcg(value:u64)->u64 { value.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407) }

fn run(transactions:u64)->Result<(),String>{
    let mut learner=NetEdgeLearner::default();
    let mut baseline=Stats::default();
    let mut adaptive=Stats::default();
    let mut baseline_oos=Stats::default();
    let mut adaptive_oos=Stats::default();
    let mut blocked=0u64; let mut reduced=0u64; let mut validated=0u64;
    let mut calibration_trades=0u64;
    let mut first_oos=0u64;
    let phase_len=(transactions/2).max(1);
    for n in 1..=transactions {
        let setup=if n%2==0 {1u16}else{2u16};
        // The latent market changes at phase_len. The strategy does not receive
        // this oracle label: its observable regime classifier changes 20 trades later.
        let latent_regime=if n<=phase_len {1u8}else{2u8};
        let regime=if n<=phase_len.saturating_add(REGIME_SIGNAL_LAG) {1u8}else{2u8};
        let key=SetupKey{regime,setup};
        let noise=(lcg(n)%101) as i64-50;
        let setup_is_winner=(latent_regime==1 && setup==1)||(latent_regime==2 && setup==2);
        let gross_move_bps=(if setup_is_winner {200i64}else{-100i64})+noise;
        let entry_size=0.01f64;
        let entry_slip=0.002f64; let exit_slip=0.002f64;
        let fee=0.001f64;
        let entry_effective=1.0*(1.0+entry_slip);
        let token_qty=entry_size/entry_effective;
        let entry_fee=entry_size*fee;
        let exit_quote=1.0*(1.0+gross_move_bps as f64/10_000.0);
        let exit_effective=exit_quote*(1.0-exit_slip);
        let proceeds=token_qty*exit_effective;
        let exit_fee=proceeds*fee;
        let pnl=proceeds-exit_fee-(entry_size+entry_fee);
        let net_return=pnl/(entry_size+entry_fee);
        if !pnl.is_finite() || !net_return.is_finite() { return Err("non_finite_synthetic_result".into()); }

        let assessment=learner.assess(key);
        let multiplier=match assessment.action {
            EdgeAction::Block=>{blocked+=1;0.0},
            EdgeAction::ReduceResearchOnly=>{reduced+=1;assessment.risk_multiplier},
            EdgeAction::AllowValidated=>{validated+=1;1.0},
        };
        baseline.add(pnl,entry_size);
        if multiplier>0.0 { adaptive.add(pnl*multiplier,entry_size*multiplier); }

        // OOS starts only after 30 historical outcomes for this observed regime/setup.
        let is_oos=assessment.sample_count>=30;
        if is_oos {
            if first_oos==0 { first_oos=n; }
            baseline_oos.add(pnl,entry_size);
            if multiplier>0.0 { adaptive_oos.add(pnl*multiplier,entry_size*multiplier); }
        } else { calibration_trades+=1; }

        learner.record_closed(ClosedTradeOutcome{
            key,position_id:format!("adaptive-soak-{n}"),
            net_return_fraction:net_return,closed_at_ms:n,manifest_digest:"a".repeat(64),cohort_source:pumppilot_engine::bootstrap::CohortSource::Normal,
        }).map_err(str::to_string)?;
    }
    println!(
        "{{\"service\":\"pumppilot-adaptive-soak\",\"mode\":\"synthetic_delayed_regime_signal_not_market_data\",\"transactions\":{},\"regime_signal_lag_transactions\":{},\"calibration_trades\":{},\"oos_start_sequence\":{},\"oos_baseline\":{},\"oos_adaptive\":{},\"all_trades_baseline\":{},\"all_trades_adaptive\":{},\"blocked_candidates\":{},\"reduced_risk_candidates\":{},\"validated_candidates\":{},\"improvement_oos_pnl_sol\":{:.12},\"improvement_oos_expectancy_sol\":{:.12},\"market_data_backed\":false,\"production_learning_validated\":false,\"profitability_gate_adaptive_oos\":\"diagnostic_only_not_promotable\"}}",
        transactions,REGIME_SIGNAL_LAG,calibration_trades,first_oos,
        baseline_oos.json(),adaptive_oos.json(),baseline.json(),adaptive.json(),
        blocked,reduced,validated,adaptive_oos.pnl-baseline_oos.pnl,
        (if adaptive_oos.trades>0 {adaptive_oos.pnl/adaptive_oos.trades as f64}else{0.0})
          -(if baseline_oos.trades>0 {baseline_oos.pnl/baseline_oos.trades as f64}else{0.0}),
    );
    Ok(())
}
fn main()->ExitCode{
    let mut n=10_000u64; let mut args=env::args().skip(1);
    while let Some(a)=args.next(){ if a=="--transactions" {
        n=match args.next().and_then(|v|v.parse().ok()){Some(v) if (1..=1_000_000).contains(&v)=>v,_=>{eprintln!("invalid --transactions");return ExitCode::from(2)}};
    } else {eprintln!("unknown argument: {a}");return ExitCode::from(2)}}
    match run(n){Ok(())=>ExitCode::SUCCESS,Err(e)=>{eprintln!("adaptive_soak_error={e}");ExitCode::FAILURE}}
}
