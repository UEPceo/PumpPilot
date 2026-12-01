# Implementation status and remaining work

Updated: 1 December 2026. This is the working checklist for the PumpPilot research-first build.

## Completed in wallet graph / virtual lab branch
- [x] Evidence-backed wallet graph core: wallet/token/creator/pool nodes; created/bought/sold/funded/cluster-candidate/trades/migration edges.
- [x] Event-level provenance, confidence, time bounds, amount aggregation and signature/event deduplication.
- [x] Deterministic virtual rug-pull scenarios calling the same assessor as screening.
- [x] Android Radar / Mapa / Laboratorio navigation and simplified screens.
- [x] SQL schema and authenticated WSS telemetry contract specification for future shared lab sessions.

## Completed in the current rug-pull defence branch
- [x] Deterministic rug-pull screening engine with fail-closed handling of missing critical data.
- [x] Token control checks: mint/freeze authorities, permanent delegate, transfer hook, default-frozen/non-transferable controls and transfer fees.
- [x] Creator and related-wallet distribution/sell monitoring.
- [x] Holder concentration checks at top 1 / 5 / 10 levels.
- [x] Liquidity decline, short-window price collapse, organic buyer weakness and wash-trading signals.
- [x] Fresh sell-quote, price-impact and exit-depth checks. A quote is evidence, not a guarantee of execution.
- [x] Latched emergency-review state for an open position; it cannot silently clear after one good snapshot.
- [x] Redundant feed-health gate requiring multiple fresh providers and bounded slot skew.
- [x] PostgreSQL schema for raw events, provider health, launches, timed checkpoints, slot coverage and closed-wallet trades.
- [x] Unit tests for the new deterministic engine and feed-health gate.
- [x] Treat non-finite drawdown, exit-impact and exit-depth measurements as invalid critical data (a CI test exposed and fixed this edge case).

## Remaining work — required before meaningful paper trading

### P0 — Wallet graph and shared laboratory
- [ ] Connect decoded Solana trades/transfers/creator events to graph ingestion.
- [ ] Implement authenticated graph query API and real-time graph event fanout.
- [ ] Implement graph filtering, neighborhood expansion, time slider and wallet detail screens.
- [ ] Add robust cluster inference with independent evidence, calibrated confidence and false-positive review.
- [ ] Migrate graph/lab SQL schema into PostgreSQL with retention and access controls.
- [ ] Implement lab session-token issuance, authenticated WSS relay, sequence acknowledgements, dedupe and telemetry storage.
- [ ] Bind app lab scenarios to actual Rust engine via backend; add paper replay and result export.
- [x] Add manual JSON session report sharing from Android Lab through the system share sheet.
- [ ] Add authenticated, consented session relay/export for external analysis. ChatGPT cannot directly attach to Android background runtime.

### P0 — Live data collection and correctness
- [ ] Select and provision at least two independent Solana data sources (for example Yellowstone/Geyser plus a separate RPC or stream provider); document provider terms, rate limits and data guarantees.
- [ ] Implement persistent worker process with reconnect/backoff, heartbeat, slot tracking, backfill and graceful shutdown. Do not run it as a short-lived serverless function.
- [ ] Implement provider adapters and normalize transaction/log/account events into the collector envelope.
- [ ] Pin and verify current Pump.fun program IDs, IDLs/discriminators, bonding-curve account layouts and PumpSwap/Raydium migration paths. Unknown discriminators must be retained, not silently discarded.
- [ ] Integrate and migrate `collector/schema.sql` into a real PostgreSQL database; add retention, partitioning, indexes, backups and replay-safe migrations.
- [ ] Persist raw payloads before decoding; preserve provider, slot, signature, transaction/event index, observed/received timestamps and decoder version.
- [ ] Reconcile feed slot coverage; detect forks/rollback, gaps, duplicates, out-of-order events and provider disagreement.
- [ ] Build decoder fixtures from real mainnet transactions and verify every decoded field against account state and an independent source.

### P0 — Rug-pull coverage and exitability
- [ ] Populate every rug-pull input from verified on-chain sources; no hand-filled or synthetic values in production.
- [ ] Build creator/related-wallet graph from funding flows and transaction timing, with confidence and provenance; do not assume common ownership from one transfer.
- [ ] Decode token program and Token-2022 extensions, metadata mutability and authority state correctly.
- [ ] Reconstruct bonding-curve reserves and migrated pool liquidity; distinguish withdrawable liquidity from displayed market cap/volume.
- [ ] Integrate real sell-side quote/simulation for the intended amount and route; measure quote age, price impact, minimum output and route failures.
- [ ] Add independent exit checks and monitor creator/cluster sells, reserve changes and sell failures continuously.
- [ ] Add execution-aware emergency policy, but keep live selling disabled until separately approved and audited. An emergency-exit request is not proof of a fill.

### P1 — Historical research and strategy validation
- [ ] Backfill a broad, time-diverse sample including failed/dead launches, missing decodes and tokens that disappear.
- [ ] Run deterministic event replay over raw events and reproduce checkpoints from source timestamps; reject stale backfill checkpoints.
- [ ] Build realized wallet PnL ledger including fees, priority fees, slippage, failed transactions and estimated MEV costs.
- [ ] Label launch outcomes at 30s, 1m, 5m, 15m, 1h, 24h and after graduation; record censored/incomplete outcomes explicitly.
- [ ] Calibrate rug-pull thresholds with walk-forward validation and out-of-sample periods; report precision/recall and false-negative cost, not just accuracy.
- [ ] Backtest against no-trade and simple baselines with realistic latency, fill probability, slippage, fees and failed exits.
- [ ] Add paper execution with partial fills, stale quotes, route outages, priority-fee spikes and stop/kill-switch scenarios.
- [ ] Require positive net expectancy with confidence intervals, controlled drawdown and stability across regimes before considering tiny live tests.

### P1 — Reliability, security and operations
- [ ] Add integration, replay, property, fuzz, load and chaos tests; include malformed logs, unknown discriminators, slot rollback and duplicate/out-of-order streams.
- [ ] Add metrics for source lag, slot gaps, decode coverage, provider disagreement, quote age, exit simulation failures and p50/p95/p99 processing latency.
- [ ] Add alerts and operator controls: global kill switch, no-new-entry switch, pause by token/provider and immutable audit trail.
- [ ] Secure provider credentials server-side; never embed RPC/API secrets or wallet private keys in the Android app.
- [ ] Threat-model backend, database, supply-chain and deployment; test least privilege, secret rotation and backup restoration.

### P2 — Android product integration
- [ ] Connect Android app to authenticated backend API and push/event channel; do not keep the collector alive inside Android.
- [ ] Show rug-pull severity, evidence, data coverage, source freshness and explicit block reasons.
- [ ] Show position guard state and emergency-exit review separately from actual order/fill status.
- [ ] Add provider/collector health, historical research dashboards and replay controls.
- [ ] Add user-configurable notifications without allowing UI settings to bypass hard safety blocks.

## Release gates
1. No live trading while provider data, decoder correctness, sell-route checks or persistent storage are unverified.
2. Missing critical data, stale feeds, provider disagreement, slot gaps or unknown token controls must block new entries.
3. An alert or emergency-exit request must never be reported as a successful sale; only confirmed chain execution and reconciled balance changes count as a fill.
4. No profitability claim without a locked out-of-sample test and paper results net of all costs.
