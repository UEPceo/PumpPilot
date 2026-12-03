# LIVE runtime readiness — 2026-12-03

## Current state

The Rust LIVE control plane is now registered in the current main lineage as a separate daemon and builds on the same adaptive controller, net-edge learner, portfolio allocator, position sizing and feed-health primitives as the PAPER engine. The default configuration is PAPER. The control daemon reports status and supports a latched disarm command.

This is a disarmed execution scaffold, not an operational mainnet trader:

- NETWORK_BROADCAST_IMPLEMENTED=false and CHAIN_SIGNATURE_IMPLEMENTED=false.
- The Jupiter router in the Rust runtime is a dry-run validator only. It never builds a Solana transaction or sends it.
- --arm intentionally refuses because the shipped daemon does not load persisted OOS evidence, a live collector snapshot or a signer.
- The Turnkey integration in the collector is a redacted connectivity/key-match preflight only. It does not sign.
- The live learning window is currently in-memory in the Rust runtime. A persistent, restart-safe clock and reconciliation gate are still required.
- The existing Jupiter route observer is quote-only. It records buy and reverse-sell route indications but marks execution readiness false because Token-2022 transfer fees, transaction simulation, landing and actual fill reconciliation are incomplete.
- The account risk snapshot is for the fictitious PAPER account. It is not a real wallet balance or mark-to-market portfolio snapshot.

## What this change delivers

- Ports the fail-closed Rust live control plane onto the current main branch lineage.
- Registers live_runtime and ships a live_runtime_daemon control binary.
- Keeps checked-in runtime defaults at PAPER.
- Carries the existing OOS gates, redundant feed health, provider agreement, adaptive regime freeze, learner gate, risk caps, idempotency, audit redaction and kill-switch logic into the current engine build.
- Adds the quote-only Jupiter route observer and makes its evidence available to StrategyInput with a 120-second freshness boundary.
- Renumbers the Jupiter migration to 036_jupiter_route_quotes.sql because 035_paper_exit_attribution.sql is already used by the merged exit-attribution change.

## Required before any real LIVE execution

1. A persisted OOS evidence loader sourced from chronological, reconciled, realized fills, not synthetic lab traces or manually supplied JSON.
2. A collector-to-Rust runtime adapter that continuously supplies the same validated StrategyInput, on-chain graph, feed quorum, OHLCV and account-risk snapshot used by PAPER, with provenance and freshness checked on every decision.
3. Real wallet balance and open-position mark-to-market reconciliation against two independent RPC observations.
4. A reviewed Turnkey transaction-signing adapter bound to a dedicated execution wallet, with public-key verification and no seed/private key stored in the app or repository.
5. A transaction builder and simulation path for the exact route, including Token-2022 transfer fees, priority fees, rent/ATA creation, compute budget, slippage and expiry.
6. A broadcast/confirmation/retry/reconciliation state machine with durable idempotency, nonce/slot handling, partial-fill handling and restart recovery.
7. Persistent learning-window start/end, kill-switch latch, daily-loss state and order state in the durable ledger.
8. End-to-end tests against devnet or a dedicated test wallet, then operator-approved tiny-size mainnet canary only after all prior gates pass.

Until those items are complete, the runtime must remain PAPER/observe-only. No flag, environment variable or synthetic test may override the missing capabilities.