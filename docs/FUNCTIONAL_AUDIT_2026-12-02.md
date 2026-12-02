# PumpPilot functional audit — 2026-12-02

## Executive status

The repository has a deterministic Rust strategy and paper-execution core, a Solana collector/backfill path, DEX Screener market-context snapshots, a PostgreSQL paper ledger and a headless CI laboratory. The capital-aware portfolio guard and on-chain replay filter are proposed in PR #37.

**Current classification: paper/research infrastructure, not an autonomous live trading bot.** No signer, wallet custody, live transaction submission, executable sell quote or live order manager exists. The live market observation and replay path requires deployment credentials and an operator-run preflight. No real-market PnL result is available yet.

## Audit matrix

| Area | Evidence in repository | Result | Remaining gap |
|---|---|---|---|
| Solana provider ingestion | Two configured RPC providers, WebSocket subscriptions, heartbeat/slot integrity, dedupe and reconciliation | Implemented with tests | Mainnet provider preflight not run in this environment |
| Historical event backfill | Resumable bounded Pump/PumpSwap signature scans and raw-first persistence | Implemented with tests | Provider retention/indexing limits; not proof of full genesis history or fork reconciliation |
| Instruction decoding | Pinned Pump/PumpSwap IDL registry and decoded event persistence | Implemented with tests | Decoder coverage must be measured against live transaction variants |
| Independent event evidence | Per-event two-provider source records and agreement coverage | Implemented with tests | Missing/mismatched events remain excluded |
| Market context | DEX Screener snapshots of price, displayed liquidity and rolling aggregates | Implemented | One external market-context source; displayed liquidity is not executable depth; snapshots begin when observer starts |
| On-chain demand features | Unique buyers/sellers, 30s/5m windows, creator selling and provider agreement | Implemented in replay filter | Not a complete holder/authority/cluster/quote-volume model |
| Rust seven-stage entry evaluator | Integrity, token/rugpull, demand, price structure, exitability/cost, strategy health and account risk | Implemented and covered by deterministic scenarios | No live collector-to-StrategyInput entry orchestration; replay does not yet invoke the full Rust evaluator |
| Adaptive open-position control | Per-position market context, hysteresis and durable freeze/reduction/review directives | Implemented in paper supervisor | No size-specific quote; no automatic exit execution |
| Paper ledger | Idempotent fills, partial entries/exits, fee/slippage, realized PnL, recovery and reconciliation | Implemented with Rust and PostgreSQL tests | Runtime wiring and restart/chaos tests still need deployment validation |
| Portfolio capital controls | Five open positions, one per mint, 10% single position, 60% aggregate exposure, 30% reserve | Added in PR #37 | CI and deployment validation pending; defaults must match between Rust config and account row |
| Real-market replay | Chronological DEX snapshots, on-chain gate, fee/slippage model, concurrent positions, trace hashes | Added in PRs #35–#37 | Not run against a deployed production/staging database yet |
| Android UI | Native Kotlin/Compose foundation and CI build | CI-covered | UI is not a real-time execution engine; auth token issuer/feed integration remains gated |
| Live execution | No signer, no transaction path | Not implemented by design | Must remain disabled until paper evidence is sufficient and a separate security review is approved |

## Portfolio policy proposed in PR #37

The Rust PaperBook and PostgreSQL account ledger both default to:
- 10 SOL fictitious starting equity.
- At most five simultaneous open positions.
- At most one open position per token mint.
- Position cost including entry fee capped at 10% of equity.
- Aggregate open cost basis capped at 60% of equity.
- At least 30% of equity held uncommitted as reserve.

PostgreSQL serializes account entries and exits by locking the account row. This prevents distinct concurrent entry requests from reading the same available capital and both exceeding the limit. The replay applies corresponding controls in USD with a fictitious $10,000 account.

The controls use realized net PnL and remaining cost basis. The PaperBook does not yet have an authoritative executable mark-to-market feed; unrealized gains are not credited to equity. The limits cap committed cost basis, but they do not guarantee a maximum realized loss in a discontinuous market.

## On-chain gate now applied to replay candidates

At each candidate's historical entry timestamp, the replay requires:
1. At least two unique buyers in the preceding 30 seconds.
2. More unique buyers than unique sellers in that window.
3. 100% two-provider corroboration for canonical decoded events in the preceding five minutes.
4. Known creator identity and no creator sale in the preceding 60 seconds.

Missing event history, missing provider evidence or unknown creator identity is recorded as insufficient evidence and excludes the candidate. A bounded history query refuses to load more than 500,000 decoded events.

This is a research filter only. The Rust evaluator still requires creator/related-wallet concentration, token authorities, wash-trade classification, holder distribution, OHLCV price structure, size-specific sell quote, executable depth and calibrated net edge. Those values are not invented from the current DEX snapshot/event feed.

## Laboratory evidence

The CI headless laboratory runs deterministic rug-pull, adaptive-regime and strategy scenarios, paper open/close smoke tests, and now a portfolio-capacity scenario. Collector tests cover replay chronology, data gaps, costs, on-chain event windows, provider quorum and creator-sale handling. PostgreSQL integration tests cover ledger persistence, idempotency, recovery and account-level risk enforcement.

The 10k/50k/100k synthetic paper soak is a ledger/accounting stress test, not market evidence. Its previously recorded PnL was negative across all three tiers; that reflects the deterministic synthetic fixture and cost assumptions, not real Pump.fun outcomes. It is not a basis for estimating live profitability.

## Real-market execution plan and blockers

1. Configure the two RPC providers, database, internal API secrets and paper account in the deployment environment. Never paste secrets into chat or commit them.
2. Run migrations and the read-only preflight. Require both providers, database schema and decoder registry to pass.
3. Start collector, API and market observer. Persist real market snapshots and decoded event provenance.
4. Run chronological replay with the on-chain gate. Preserve the dataset digest and hash-chained per-trade JSONL traces.
5. Report each 10k/50k/100k tier independently. If there are not enough eligible non-overlapping round trips, report the actual count and stop with insufficient history; do not pad or synthesize trades.
6. Before strategy claims, integrate the replay evidence with the full Rust evaluator and obtain a fresh size-specific sell quote / executable-depth source. Then run walk-forward out-of-sample tests, dead-token and provider-failure cases, fee/slippage stress and a no-trade baseline.
7. Keep live signing and transaction submission disabled.

A 100,000 completed-round-trip replay is a scale target, not a promise that the observed market history will contain that many valid opportunities. The current observer samples discovered mints after it is started; it does not reconstruct missing pre-observer history.

## CI snapshots

- PR #35 real-market replay: workflow run 46868066837 — Rust, headless lab, collector, PostgreSQL and Android jobs passed.
- PR #36 on-chain event features: workflow run 46868663072 — all five CI jobs passed.
- PR #37 portfolio and integrated replay changes: workflow run 46871943196 — all five jobs passed (Rust engine, headless lab, collector, PostgreSQL and Android). This validates code/tests at the run's head SHA 65917f564c2fa5a7abd98c668f831002749776c7; subsequent documentation-only changes do not alter executable code.
- PRs remain draft and unmerged.
