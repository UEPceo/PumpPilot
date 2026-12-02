# Multi-strategy quantitative portfolio

## Purpose and safety boundary

This document defines the first shared portfolio gate and allocator. It is a research/paper component only. It does not create, sign, or broadcast Solana transactions, and it does not mark any strategy as live. The five strategy names are registered in the allocator, but a registry entry is not evidence that its signal generator, historical dataset, execution route, or OOS validation exists.

The collector currently supports a narrow Pump.fun momentum research path over persisted indicative DEX snapshots and corroborated on-chain observations. The other strategy families require their own causal datasets and independent replay adapters before they can submit observations to the allocator.

## Strategy portfolio and regime policy

| Strategy | Universe / horizon | Initial research weight ceiling | Minimum OOS gate | Permitted regime |
|---|---|---:|---|---|
| Selective Pump / Launch | Pump.fun and graduations; seconds–minutes | 15% | 300 closed OOS trades, stressed LCB95 > 0, PF ≥ 1.40, max DD ≤ 15% | Expansion |
| Smart Money / Wallet Alpha | Wallet cohorts across Solana; minutes–hours | 25% | Strategy gate plus wallet cohort gate: ≥50 closed wallet trades, ConsistentlyProfitable, PF ≥ 1.40, positive stressed LCB95 and ≥60% 30/90d consistency | Expansion / Range |
| Liquidity Range / Concentrated | Liquid Orca/Raydium/Meteora pools; hours–days | 30% | 300 closed OOS trades, stressed LCB95 > 0, PF ≥ 1.30, max DD ≤ 15%; net fees must exceed estimated impermanent loss before an LP adapter can be eligible | Range |
| Momentum / HTF Breakout | Liquid SOL/major pairs; 15m–4h | 25% | 300 closed OOS trades, stressed LCB95 > 0, PF ≥ 1.30, max DD ≤ 15% | Expansion |
| Mean Reversion / Range | Liquid pairs only; minutes–hours | 15% | 300 closed OOS trades, stressed LCB95 > 0, PF ≥ 1.30, max DD ≤ 15% | Range |

Capitulation and extreme HighVolatility disable new strategy allocations. Existing position supervision must reduce risk or exit according to its independent quote-backed controls. Unknown or missing regime data is not permission to trade.

## Shared statistical gate

All inputs are closed out-of-sample trades with chronological boundaries. Gross returns and all-in cost fractions are supplied separately. All-in costs must include swap fees, priority fees, compute budget, slippage and any Jito tip actually paid. The gate subtracts 1.5 times those observed costs before calculating expectancy, LCB95 and profit factor.

The implementation uses the same Newey-West/Bartlett HAC standard error and finite-sample Student-t 95% lower bound as the Rust Edge Optimizer, including fail-closed handling for constant samples and serial correlation. This is an initial deterministic gate, not a substitute for block-bootstrap confidence intervals by day/token cohort. Before live consideration, use clustered bootstrap confidence intervals, walk-forward folds, a locked final OOS holdout and sensitivity tests for latency, size and stressed costs. Do not count overlapping or duplicate fills as independent observations.

The allocator also requires an explicit AllowValidated assessment from the existing Rust NetEdgeLearner for the same strategy/regime bucket. Its Newey-West/HAC confidence estimate, five-loss cooldown and invalid-observation checks are an additional gate; the portfolio allocator cannot override a Rust Block or ReduceResearchOnly result. Any strategy with degraded/critical health, an invalid or incomplete cost series, a regime mismatch, drawdown above its assigned-capital limit, or more than five consecutive losses receives zero allocation. A rolling 50-trade LCB95 is evaluated once at least 20 trades exist; a non-positive value auto-pauses the strategy.

## Capital allocation and global risk

The allocator uses 0.25 fractional Kelly by default and permits 0.25–0.50. It scales by estimated return variance, discounts strategies by their absolute pairwise return correlation, caps individual weights, and leaves unallocated capital in cash. Unknown correlation is treated conservatively as fully correlated. The current allocator expects aligned OOS return arrays for meaningful correlation estimates.

The global risk guard freezes new risk when daily loss reaches 2%, health score falls below 70, or a proposed trade risks more than 1% of total equity. A production risk service must also persist the daily-loss latch across process restarts and enforce the freeze server-side; this Python helper alone is not that service.

## Implementation status

Implemented in collector/portfolio_allocation.py:
- Five strategy policies and regime eligibility.
- Mandatory approval from the existing Rust Edge Optimizer before any strategy can receive non-zero weight.
- OOS trade-count, stressed-cost, LCB95, profit-factor, drawdown and consecutive-loss gates.
- Rolling LCB95 auto-pause.
- Smart-money wallet cohort gate with 30/90-day consistency checks.
- Fractional-Kelly / variance sizing, correlation penalty, per-strategy caps and cash reserve.
- Daily-loss and health-score circuit-breaker helper.

Not yet implemented or proven:
- Independent signal generators and causal datasets for all five strategies.
- Full LP fee-versus-impermanent-loss simulator.
- Production wallet clustering / coordinated-rug detection and event-backed 30/90-day cohort scorer.
- Shared Rust portfolio allocator and durable server-side risk latch. The Python allocation boundary now requires the Rust learner's AllowValidated result, but the daemon has not yet wired that result into a persistent multi-strategy portfolio cycle.
- VPS LIVE execution engine, unified Jupiter routing and direct venue adapters for Raydium, Orca Whirlpools, Meteora, PumpSwap, HumidiFi and BisonFi.
- Dynamic priority-fee / compute-budget policy and selective Jito submission based on measured incremental edge.
- Live signing, transaction broadcast and fill reconciliation.

No strategy is live-authorized by this change. Live remains disabled until each strategy independently passes the full statistical gate on real, executable, cost-stressed OOS evidence and the server-side risk controls are independently verified.
