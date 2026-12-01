# PumpPilot roadmap and implementation status

Updated: 1 December 2026. Research-first delivery; Android is the control surface, not the always-on runtime.

## Current branch delivery — autonomous lab and CI
- [x] Headless Rust virtual-lab suite, executable without Android, wallet, network or RPC.
- [x] 14 deterministic scenarios: healthy baseline plus creator dump, liquidity removal, coordinated selling, feed gap, unavailable exit, missing critical data, mint authority, non-transferable token, holder concentration, stale sell quote, excessive exit impact, insufficient exit depth and invalid numeric data.
- [x] Reusable suite report with pass/fail counts and a non-zero process exit code on failed expectations.
- [x] CLI supports repeated deterministic runs for regression/stability checks.
- [x] CI runs the lab three times in parallel with Rust and Android jobs and uploads the report as an artifact.
- [x] CI cancels obsolete runs per PR/ref, sets job timeouts, and publishes the debug APK as an artifact.
- [ ] Verify the new branch's full GitHub Actions run; do not infer success from workflow configuration.

## Priority 0 — reliability foundations (block all meaningful paper trading)
1. **Collector and feed correctness**
   - Select and provision two independent Solana data sources; record provider terms, rate limits and data guarantees.
   - Implement persistent worker process with heartbeat, reconnect/backoff, graceful shutdown, slot tracking, backfill and fork/gap reconciliation.
   - Normalize provider events, retain raw payload before decode, and preserve provider/slot/signature/event index/observed and received times/decoder version.
   - Pin verified Pump.fun, PumpSwap and migration program IDs, IDLs/discriminators and account layouts. Retain unknown events for later decode.
   - Add fixtures from real mainnet transactions, independently cross-check decoded values and track decode coverage.
2. **Wallet graph**
   - Feed verified decoded trades, transfers, creator actions and funding flows into the evidence graph.
   - Persist nodes, edges and provenance in PostgreSQL; add replay-safe migrations and retention.
   - Build authenticated graph query API, bounded real-time fanout, historical neighborhood queries, filters and wallet detail.
   - Add conservative cluster inference from multiple independent signals and measure false positives. Candidate cluster is not proven ownership.
3. **Rug-pull and exitability**
   - Populate every production risk field from verified chain/account/market data; never use synthetic values in production decisions.
   - Reconstruct bonding-curve reserves and migrated pool liquidity; distinguish actual exit depth from displayed liquidity/market cap.
   - Integrate sell-side quote and transaction simulation for intended size; track freshness, impact, minimum output and route failures.
   - Keep fail-closed on missing controls, stale/disagreeing feeds, slot gaps, unknown token extensions and unavailable exits.
4. **Virtual lab shared runtime**
   - Connect app sessions to authenticated WSS relay with short-lived scoped tokens, explicit consent, sequence acknowledgements and idempotent storage.
   - Bind paper replay and feed observations to the same Rust engine; export reproducible fixtures and reports.
   - Never send private keys, seed phrases, signing payloads or provider credentials to lab telemetry.

## Priority 1 — research and strategy validation
- Backfill time-diverse launches including failed/dead tokens, decoder misses and censored outcomes.
- Deterministic replay with duplicate, reordered, missing-slot and rollback events.
- Closed-wallet PnL accounting including fees, priority fees, slippage, failed transactions and estimated MEV costs.
- Outcome labels at 30s, 1m, 5m, 15m, 1h, 24h and after graduation.
- Walk-forward calibration of rugpull thresholds; report precision, recall and false-negative cost.
- Backtest against no-trade/simple baselines with realistic latency, fill probability, costs and failed exits.
- Paper execution with partial fills, route outage, stale quotes, fee spikes, stop and kill-switch tests.
- Require positive out-of-sample net expectancy, confidence intervals, controlled drawdown and regime stability before even considering tiny live tests.

## Priority 2 — operational hardening and Android UX
- Property/fuzz, integration, load, soak and chaos tests; malformed payloads, unknown discriminators, slot rollback and reconnect storms.
- p50/p95/p99 for provider lag, decode, graph update, risk decision, quote and end-to-end notification; queue depth and memory.
- Operator controls: global kill switch, no-new-entry, pause by provider/token, immutable audit log and alerting.
- Backend auth, least privilege, secret rotation, SBOM/dependency scan, backup/restore and retention.
- Android: graph filters, time window, wallet drill-down, risk evidence, data coverage/freshness, collector health, replay controls and notification preferences.

## Release gates
1. No live trading while provider data, decoder correctness, sell route, persistent storage or security are unverified.
2. Unknown critical data, stale feed, provider disagreement, slot gap or unknown token controls block new entries.
3. Exit review is not an order; an order is not a fill. Only confirmed chain execution and reconciled balance changes count as fills.
4. No profitability claim without locked out-of-sample tests and paper results net of all costs.
5. The mobile app is not required for CI, deterministic lab, replay or backtesting.
