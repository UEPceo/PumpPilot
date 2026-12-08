# First-open market calibration and on-chain graph

## First-open lifecycle

When a paired Android client first obtains its authenticated session, it calls `POST /v1/runtime/first-open`. The endpoint creates a single durable calibration record if one does not already exist. Repeated calls are idempotent and do not reset the clock.

The brain console reads the same status from strategy telemetry and displays the remaining minimum time and unsatisfied evidence gates. Defaults are deliberately conservative:

- Minimum elapsed learning time: 24 hours.
- Decoded on-chain events observed since first open: 5,000.
- Wallet-graph edges observed since first open: 500.
- Confirmed Pump bonding-curve quote snapshots: 500.
- Market snapshots: 100.
- Two configured Solana feeds must both have fresh heartbeats and no integrity latch.

The timer is only one condition. When it reaches zero, the validated-account gate remains locked until every evidence threshold and feed-health check passes. A missing calibration record means validated entries remain locked. Research-mode PAPER accounts may continue making strictly simulated entries during calibration so the system can collect cost-aware paper outcomes; they still pass the same Rust strategy, evidence, account-risk, position-cap and idempotent-ledger checks. The internal paper-entry endpoint returns HTTP 409 with `learning_calibration_locked` for validated accounts until calibration is complete. Any future LIVE arming endpoint must enforce the same calibration status in addition to its independent LIVE gates. Paper exits and reconciliation are never blocked by this new-entry gate.

Calibration completion is persisted. A process restart or repeated app launch cannot silently reset the timer or reopen a completed gate. No LIVE signer or transaction broadcast is enabled by this feature.

## On-chain graph and liquidity

Decoded wallet/token instructions continue to create evidence-backed graph nodes, edges and transaction references. Confidence is instruction-evidence strength, not beneficial ownership or a probability.

For a confirmed Pump bonding curve, the quote collector now also creates:
- A token node and a pool node representing the derived bonding-curve PDA.
- A `trades_in` structural edge between token and curve, with zero transaction-event count (it is a derived market-structure link, not a fabricated transaction).
- Reserve and gross size-specific quote snapshots in `pumpfun_curve_quotes`.

The graph-neighborhood API attaches the latest curve reserve/quote observation to the structural pool edge. The Android on-chain map renders these pool links separately from transaction-evidence edges and labels their SOL reserve and provider quorum.

The internal market-context API exposes aggregate graph coverage/freshness. Rust parses these fields, attaches them to `StrategyInput.onchain_graph` at the persisted adaptive-entry boundary, includes them in the decision evidence, and keeps new entries at WATCH when the graph is absent, has no evidence-backed events, or is older than 120 seconds.

## StrategyInput boundary

The typed Rust `StrategyInput` now requires `OnchainGraphEvidence`; the persisted adaptive-entry path replaces it with the freshly fetched graph snapshot immediately before evaluation. A regression test verifies missing or stale graph evidence cannot pass entry review.

This is not yet a complete automatic candidate-to-StrategyInput builder. Candidate discovery still marks `rust_strategy_input_adapter` as missing until verified mint/Token-2022 controls, holder distribution, creator/related-wallet history, complete costed buy/sell quotes, OHLCV and account-risk evidence can be assembled from real sources. Gross Pump curve estimates remain `execution_ready=false` and are never treated as net executable prices. The paper-entry API's calibration gate is an additional server-side safeguard, not a substitute for completing that adapter.
