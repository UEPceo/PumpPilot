# PumpPilot — Intelligence integration audit

Date: 2026-12-02
Branch: `strategy-edge-research-plan`
Scope: static source and schema inspection. No production database, RPC credentials, live market stream, local test run or CI run was available in this audit.

## Executive finding

PumpPilot has substantial individual components, but the repository does not yet demonstrate one end-to-end autonomous candidate-to-learning loop. The most important current gap is orchestration, not a shortage of indicators or model classes.

The persistent paper supervisor currently restores the paper book and learner history, then monitors already-open positions. It does not construct `StrategyInput`, call `AdaptiveNetEdgeRuntime::evaluate_entry`, persist a new candidate decision, or create a paper entry from the collector's live candidate stream. The runtime refreshes closed outcomes, but the daemon does not pass the restored edge learner into an entry decision path. The supervisor also computes chart-indicator summaries but calls `evaluate_position_market`, not `evaluate_position_indicators`; the indicator learner's per-feature position assessment is therefore not invoked in this loop.

These are explicit integration gaps. Do not describe the current daemon as a self-learning autonomous entry engine.

## Connectivity matrix

| Component | Present capability | Observed connection | Status |
|---|---|---|---|
| Provider ingestion and integrity | Raw Solana/provider evidence, health and agreement controls | Collector ingestion and market observer persist source observations | Connected for collection; live credentials/runtime not verified |
| DEX market context | Price, liquidity, rolling volume/transaction snapshots | Collector observer -> PostgreSQL snapshots -> internal API -> paper supervisor | Connected for open-position context; not an executable quote |
| OHLCV | GeckoTerminal 1m candles with freshness/gap checks | Collector -> authenticated API -> paper supervisor | Connected for open positions; not fast enough to characterize earliest launch microstructure |
| On-chain swap decoding | Instruction provenance and partial token-side balance reconciliation | Decoder and reconciliation modules/tests | Partial; quote-side amounts and full event attribution remain unresolved |
| Organic-demand features | Buyer/seller counts, creator-sale and provider-agreement fields | Internal market-context API -> supervisor observation | Connected for open-position risk; candidate entry construction is not shown |\n| Capital-flow analytics | Quote-denominated buy/sell/net flow, unique wallets, concentration and wallet rotation | Dual-provider decoded swaps -> flow ledger -> HMAC internal APIs | Collector/API implemented; not yet consumed by Rust entry strategy |
| Token/launch risk | Rugpull, holder concentration and launch behaviour evaluators | Rust strategy evaluation types accept these inputs | Library capability; no live candidate-to-StrategyInput orchestration verified |
| Wallet graph | Time-aware wallet/token edges and evidence provenance | Collector persists wallet-to-token swap edges; Rust graph module is available | Direct funding-transfer graph and durable cluster inference still incomplete |
| Launch features | Creator prior launches and metadata-host normalization | Rust helper module | No production caller verified |
| Entry strategy | Ordered integrity/risk/demand/price/exitability/account checks | `evaluate_entry(StrategyInput)` in Rust | Implemented as library; no current daemon entry call found |
| Net-edge learner | Closed-trade net-return buckets and statistical screening | Restored/refreshed by supervisor | Data is loaded; not connected to an active candidate-entry call in the supervisor |
| Indicator learner | 16-feature online model trained on closed outcomes | Restored with edge history; runtime exposes entry and position methods | Model API exists; current supervisor does not call those methods |
| Adaptive position control | Market deterioration and persisted directives | Supervisor -> position controller -> durable directive ledger | Connected for existing positions |
| Counterfactual labels | 5m/15m/60m price-path outcomes | Market observer -> shadow-outcome tables | Connected for analysis only; not realized PnL and not learner training |
| Research replay | Snapshot candidate generation, execution-cost approximation, walk-forward folds | Offline Python research module | Separate research path; not yet the production decision path |
| Quantum/quantum-inspired methods | No implementation | None | Not present; not a current priority |

## Statistical-engine correction in this phase

The net-edge learner previously used an iid normal approximation for closed-trade returns. Launch tokens and overlapping positions can produce clustered outcomes, so treating each trade as independent can understate uncertainty.

A new dependency-free Rust statistics module now provides a Bartlett-kernel Newey-West/HAC estimate of the mean's standard error and a finite-sample Student-t approximation for its lower confidence endpoint. The net-edge learner uses this estimator for its screening gate. This is still a screening statistic: sample sizes are small, trade selection is adaptive, regime shifts occur, and repeated strategy selection creates multiple-testing bias. Walk-forward and untouched holdout evidence remain mandatory.

## Mathematical and statistical capabilities required next

1. **Data validity layer:** explicit units, quote denomination, event-time ordering, slot continuity, source provenance, missingness and executable-liquidity flags. Never infer quote amounts or candles from price snapshots.
2. **Descriptive statistics:** robust location/scale, quantiles, median absolute deviation, skew/tail summaries, turnover and concentration.
3. **Time-series statistics:** volatility clustering, autocorrelation, regime persistence, change-point/drift detection and event-time aggregation.
4. **Inference:** HAC uncertainty, bootstrap confidence intervals on chronologically blocked samples, calibration checks and multiple-testing correction.
5. **Decision theory:** net expectancy, expected shortfall/CVaR, drawdown, ruin probability under explicit assumptions, cost/depth-aware sizing and no-trade thresholds.
6. **Online learning:** prequential prediction logs, delayed labels, model/version snapshots, drift alarms, bounded updates and automatic rollback to a frozen baseline.
7. **Portfolio layer:** correlated exposure, liquidity capacity, concentration by creator/cluster and shared market-regime stress.
8. **Research discipline:** chronological train/validation/holdout, walk-forward folds, a frozen benchmark, identical opportunity cohorts and execution assumptions for every candidate model.

## Integration contract for the next implementation phase

The eventual candidate loop must be explicit and auditable:

`raw providers -> canonical events -> integrity gate -> token/creator/wallet risk -> demand features -> regime/features -> strategy family -> statistical edge gate -> quote/depth/cost gate -> portfolio risk -> paper order/fills -> reconciliation -> immutable decision/outcome -> delayed learner update`

Every stage must return one of: `pass`, `reject`, `watch`, or `unknown`, with evidence, timestamp, source/version and reason. `unknown` must not silently become `pass`.

A candidate decision must persist:
- stable observation ID, mint/pair, event slot/time and provider provenance;
- exact feature vector and schema/model versions;
- all stage outcomes and reasons;
- strategy family and setup/regime keys;
- executable entry/exit quote evidence, depth, impact and fees, or an explicit `not_executable`;
- proposed risk, stop/exit policy and portfolio state;
- eventual fills, reconciliation status and realized net return.

Learning must consume only reconciled closed-trade outcomes for realized-performance models. Shadow labels remain separate and may only be used by separately named counterfactual models. Each prediction must be logged before the outcome is known.

## Quantum computing assessment

Quantum computing is not a shortcut to predictive edge. For this problem, classical methods are faster, cheaper and easier to validate. Quantum-inspired algorithms may later be tested for constrained portfolio selection or combinatorial scheduling, but only against a strong classical baseline on the same frozen datasets. No quantum component should sit in the trading decision path until a reproducible out-of-sample improvement is demonstrated after fees, slippage and compute latency.

## Safety and acceptance

- Paper-only. No wallet signing or live orders.
- No CI workflows triggered in this phase.
- The HAC implementation has been committed but not compiled or executed locally in this session.
- Do not promote a strategy based on win rate alone.
- No strategy promotion unless the full opportunity denominator, unresolved-data rate, cost model, chronological folds, untouched holdout and uncertainty estimates are available.
- If a provider, quote, depth or event-reconciliation input is missing, mark the candidate `unknown/not_executable` and do not fabricate a fill.

## On-chain capital-flow follow-up

See `docs/ONCHAIN_CAPITAL_FLOW_INTELLIGENCE.md`. This phase adds persistent classified swap-flow events, dual-provider-gated quote-flow APIs and per-wallet cross-token rotation. The current source amount is still an owner-level transaction quote delta, eligible only for a single same-actor same-token swap in the transaction; it is not a pool-vault fill reconciliation. Direct System Program SOL and SPL Token/Token-2022 transfer decoding is now implemented for compiled transfer and transferChecked instructions. Per-provider evidence is persisted and funding links are materialized only after exact two-provider agreement. The bounded wallet funding-path API exposes only confirmed direct-transfer edges and explicitly does not infer beneficial ownership. The market context now exports net quote-flow ratio and top-wallet flow share for one dominant quote-mint/decimals pair; Rust paper supervision consumes these alongside buyer/seller breadth. `strategy_runtime.rs` also exposes `evaluate_entry_with_onchain_flow` and a conservative quorum/freshness gate, but the dedicated candidate feed/worker does not yet call this adapter. This is paper/research infrastructure, not a live trade signal.

## Verified capital-flow decision path (static source inspection)

`collector/worker.py` classifies and persists decoded buy/sell events and now decodes compiled System Program SOL plus SPL Token/Token-2022 transfer and transferChecked instructions. `collector_transfer_observations` stores provider-specific transfer evidence; funding links are materialized only after exact agreement on instruction identity, source/destination, asset, raw amount and decimals from both providers. `GET /v1/wallet/funding-paths` supports bounded incoming and outgoing cycle-safe traversal over those confirmed links. `collector/api.py::internal_market_context` reads only dual-provider `single_swap_quote_reconciled` rows and exports buyer/seller breadth, buyer momentum, same-quote-pair net-flow ratio and top-wallet flow share. `PaperLedgerClient::market_context` parses the extended schema; `paper_runtime_daemon.rs` passes it into `RegimeObservation`; `AdaptiveController::evaluate` uses negative quote flow with price weakness as an additional distribution condition and retains hysteresis. `strategy_runtime.rs` exposes `evaluate_entry_with_onchain_flow`, which downgrades stale/non-quorum evidence to Watch, rejects strongly negative flow with seller dominance, and limits highly concentrated positive flow to research sizing. The dedicated candidate source/worker does not yet invoke this adapter. No local tests or CI were run.


## Candidate flow gate and profit scoring (static source inspection)

The persisted paper entry path in engine/src/paper_execution.rs now fetches the authenticated market context before evaluating a new paper position and invokes evaluate_entry_with_onchain_flow. It stores the complete flow snapshot in the immutable strategy observation and paper decision evidence. Stale/non-quorum flow becomes Watch; creator sales and distribution evidence can reject; highly concentrated positive flow is restricted to research sizing.

On final close, collector/paper_ledger.py derives a versioned 0–100 score from reconciled net PnL divided by original entry notional, and inserts it transactionally into paper_trade_scores. The score is exposed through edge-history API; Rust validates the persisted score against the net return and computes mean score diagnostics when rebuilding the learner. The HAC net-return lower confidence bound remains the primary edge gate.

Migration 025 is required after 024. The score and new gate have not been tested locally or in CI. The autonomous candidate discovery scheduler and complete verified StrategyInput builder are still not implemented; no claim of end-to-end autonomous candidate generation is made.
