# LIVE end-to-end and adaptive-learning audit — 2026-12-03

## Verdict

**LIVE end-to-end is NOT implemented and must remain disabled.** The current repository contains an observe-only live adapter, an unsigned transaction preflight/simulation path, and an isolated Devnet signing primitive. These pieces are not connected into one order lifecycle. There is no verified mainnet transaction builder → signer → broadcast → finality → fill reconciliation → learner feedback chain.

**Dynamic learning exists only in the PAPER supervisor, with strict limits.** It restores and refreshes the learner from closed, reconciled PAPER outcomes. The candidate observer can build typed StrategyInput, evaluate candidates with the restored learner, and persist immutable decision observations. It explicitly does not create an order, paper fill, or position. The learning loop therefore cannot be described as a live trading/realized-live-PnL learning loop.

## Verified implementation boundaries

| Stage | Current implementation | LIVE status |
|---|---|---|
| Solana ingestion | Android dual-provider read-only feed and collector dual-RPC ingestion | Observation only |
| Typed StrategyInput | Versioned collector envelope → Rust typed decoder/builder; PR #123 merged | Partial evidence; missing fields remain blocking |
| Candidate decision | PAPER supervisor invokes builder and restored learner for complete candidate envelopes; persists audit decision | PAPER observation only; no order |
| Adaptive learning | PAPER runtime refreshes learner from closed, reconciled ledger outcomes; market/indicator controllers manage existing PAPER positions | PAPER only; no live outcome source |
| Exact-notional route | Jupiter order preflight can assemble an unsigned transaction and calculate missing-fee blockers | Preflight only |
| Simulation | Dual-RPC simulation of unsigned transaction | Preflight only; not permission to trade |
| Signing | Isolated Turnkey Devnet-only signer, explicit opt-in, no broadcast | Not connected to order lifecycle; mainnet rejected |
| Broadcast/finality | No integrated submission/confirmation lifecycle | Missing |
| Fill reconciliation | No finalized LIVE transaction reconciliation into positions/fills | Missing |
| LIVE learner feedback | No reconciled LIVE close-outcome feed | Missing |

## Current blocking conditions

1. Android `LocalRuntimeService` starts only `SolanaReadOnlyFeed`. It does not automatically invoke the full StrategyInput builder or a full local paper/live execution lifecycle.
2. `PumpTransactionDecoder` identifies supported instruction/account relationships; its own contract explicitly does not calculate balances, prices, fills, or strategy signals. Android therefore lacks the normalized evidence needed for a complete StrategyInput.
3. The Android JNI surface exposes only the base `TokenSnapshot` assessment, not the full eight-part StrategyInput/StrategyOutput contract.
4. The collector/Rust live adapter is observe-only and asserts `signature_created=false` and `network_broadcast=false`.
5. The order preflight can assemble and dual-simulate an unsigned transaction, but is not connected to signer, broadcast, confirmation, or reconciliation.
6. Turnkey signing is an isolated Devnet primitive. It is not connected to an order endpoint and must not be interpreted as mainnet execution readiness.
7. The PAPER candidate observer persists decisions but does not create paper orders/fills. The PAPER supervisor's adaptive learner consumes only closed, reconciled PAPER outcomes; it cannot learn from unrealized predictions, shadow labels, or synthetic lab outcomes.

## Evidence from the latest completed CI

Workflow: https://github.com/UEPceo/PumpPilot/actions/runs/47185750590

- Collector decoder/worker tests: passed (257 tests).
- PostgreSQL API/relay integration: passed.
- Rust engine tests: passed.
- Headless virtual lab: passed as an execution-integrity test.
- Android unit tests and debug APK assembly: passed.
- Typed StrategyInput PR #123 was merged after the workflow completed green.

The 100,000-transaction synthetic PAPER soak reported net PnL **−5.886174965091 SOL**, profit factor **0.66951607**, and profitability gate **FAIL**. The adaptive 10k/50k/100k comparison used `synthetic_delayed_regime_signal_not_market_data`; its positive result is synthetic-only and is not evidence of market edge. Artifact: https://github.com/UEPceo/PumpPilot/actions/runs/47185750590/artifacts/15763464241

## Required acceptance sequence

1. Build a canonical Android evidence model from independently reconciled provider observations, with mint direction, token program/decimals, owner balances, quote-side deltas, authority/holder/creator evidence, candles, provenance, slot continuity, and freshness. Missing fields remain unknown.
2. Expose the same full typed StrategyInput builder to Android via a versioned JNI/FFI contract. Add shared Rust/Android fixtures and parity tests.
3. Connect the local coordinator to the builder and persist every decision with its exact evidence, blockers, schema/model version and source timestamps. No entry while any hard gate is unknown.
4. Complete PAPER-only local order lifecycle with size-specific entry/exit prices, fees, slippage, priority costs, positions, close rules, idempotent fills and crash/restart reconciliation.
5. Train online models only from chronologically ordered, fully closed and reconciled PAPER fills. Log prequential predictions before outcomes; deduplicate position IDs; enforce bounded updates, drift alarms, frozen baseline, walk-forward and untouched holdout. Never promote synthetic or shadow outcomes into realized labels.
6. Complete a disposable-wallet Devnet lifecycle with explicit approval, exact transaction simulation, signing, broadcast, finalized confirmation and chain-derived fill reconciliation. Test failure/retry/restart/idempotency and signer/RPC disagreement.
7. Keep mainnet execution disabled until independent security review, complete execution-cost and account-risk evidence, a positive stressed out-of-sample edge, and explicit user arming. A successful Devnet cycle alone does not establish profitability.

## Safety state

- Android observer: read-only.
- StrategyInput: partial/diagnostic unless all required components and provenance pass.
- PAPER candidate observer: decision audit only; no entries created by this observer.
- Turnkey signer: isolated Devnet-only primitive; no broadcast.
- Mainnet LIVE: **OFF / NOT READY**.

## Neon runtime snapshot (2026-12-03 19:36 UTC)

- 2/5 enabled feeds had a healthy heartbeat: Helius and Solana Public RPC. OnFinality and Vibestation were disconnected; PublicNode's heartbeat was stale.
- 9 active candidates; 0 StrategyInput-ready; 0 entry-authorized; 0 strategy observations in the last 30 minutes.
- 7 route quotes were fresh (<120 seconds), and all 7 had network-fee data. 0/7 had complete token transfer fees, 0/7 had simulation evidence, and 0/7 were execution-ready. All 7 had non-positive round-trip route return.

This is improved market ingestion versus the previous zero-fresh-quote snapshot, but it does not satisfy the execution, risk, or learning gates.
