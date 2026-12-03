# Neon brain evidence contract and resource budget

## Source of truth

Neon is PumpPilot's durable evidence store. The Android app must never connect to PostgreSQL with an owner connection string, Neon API key, RPC secret, Turnkey API key, seed phrase, or private key. The app reads only authenticated, bounded API responses.

The collector writes normalized evidence into the existing tables:

| Evidence family | Neon tables | Consumer |
|---|---|---|
| Raw Solana notifications and confirmed transactions | `collector_raw_notifications`, `collector_decoded_events`, `collector_decoded_event_sources` | Decoder, StrategyInput provenance and replay |
| Market state and candles | `collector_market_snapshots`, `collector_ohlcv_candles`, `collector_ohlcv_poll_state` | Market features, trend/regime and walk-forward research |
| Pump bonding curve | `pumpfun_read_observations`, `pumpfun_curve_quotes` | Curve state and size-specific quote evidence |
| Swap-route cost evidence | `collector_jupiter_route_quotes` | Cost model only; quote-only is not an executable fill |
| Wallet and capital-flow graph | `wallet_graph_nodes`, `wallet_graph_edges`, `wallet_graph_evidence`, `collector_capital_flow_events`, `collector_transfer_observations`, `collector_wallet_funding_links` | On-chain graph, capital rotation and dual-provider attribution |
| Token risk | `collector_mint_authority_observations`, `collector_holder_sample_observations`, `token_launches`, `launch_checkpoints` | Mint/freeze authority, sampled concentration and launch-risk gates |
| Learning and outcomes | `paper_strategy_observations`, `paper_edge_outcomes`, `paper_trade_scores`, `paper_strategy_shadow_outcomes`, `runtime_learning_calibration` | Adaptive learner and strategy-quality gates |
| Paper lifecycle and audit | `paper_accounts`, `paper_positions`, `paper_fills.exit_reason/exit_context`, `paper_decisions` | Paper-only accounting and restart recovery |

Every decision must retain its source, provider identity, signature/slot where available, observation and receipt timestamps, decoder/schema version, freshness and quorum. Missing evidence remains missing; it must not be synthesized or silently promoted to a positive signal.

## What PumpPilot consumes

- `GET /v1/strategy/telemetry` returns the strategy-health state, learning calibration, candidate queue, recent decisions, provider health and a bounded 24-hour evidence inventory.
- `GET /internal/v1/market/{mint}/strategy-input-evidence` remains the authenticated HMAC contract for the Rust StrategyInput adapter. Rust must continue to fail closed when any required evidence is absent, stale, inconsistent or lacks quorum.
- `GET /v1/graph/stream` and the bounded graph endpoints serve the on-chain map. The Android client must not download whole evidence tables.
- `GET /v1/wallet/overview` returns the Turnkey bot public address and a SOL balance only when two configured RPC providers agree. It performs no database writes.
- The adaptive learner may consume only reconciled, provenance-bearing observations and confirmed Paper outcomes. Shadow labels and simulated outcomes remain separate from realized trade evidence.

## Known evidence gaps at the latest audit

The database already contains raw notifications, decoded events, market snapshots, OHLCV, graph edges/evidence, capital-flow observations and transfer observations. The latest row-count audit found no mint-authority samples, holder samples, Jupiter route quotes, Pump curve quotes or Paper outcomes/trade scores. These remain explicit blockers; a non-zero table count elsewhere does not make a candidate executable. The collector previously attempted curve/Jupiter quotes only from `token_launches`, but that table is empty while 84 mints were already observed in decoded Pump trades. The quote loops now also discover recent Pump mints from confirmed decoded buy/sell events. A bounded risk-observation loop backfills mint authority and holder samples for those observed mints. The API reports all these missing sources so the brain can explain why a candidate is blocked.

The existing collector-to-Rust adapter is a preflight evidence contract, not an order path. The current PAPER observer also does not create fills or autonomously open/close positions. LIVE signing and withdrawal remain disabled.

## Neon Free resource policy

- No collector run is triggered by every Git push.
- The scheduled collector runs four bounded windows per day (3 minutes each); a manual run can request 1-8 minutes. This is observation sampling, not continuous 24/7 capture.
- HTTP concurrency is capped at one; the market observer polls every 30 seconds; token discovery refreshes every 3 minutes; curve quotes and candidate discovery refresh every 60 seconds; Pump.fun portfolio and Jupiter quote observations refresh every 5 minutes; OHLCV pair refresh is rate-limited.
- Collector runs exit gracefully. Neon automatically scales compute to zero after inactivity; the app must not hold an idle database connection open.
- Android telemetry refreshes only while the brain panel is open and no more often than every five minutes. Wallet balance is fetched only when the Wallet tab is opened or the user explicitly refreshes it.
- API reads are bounded. The app never writes telemetry or chat history directly into Neon.
- No automatic destructive retention job is enabled. Before adding one, measure table sizes and define an explicit retention policy that preserves normalized learning evidence and Paper outcomes. Large raw payloads can be compacted only after a validated replay/retention design.

The Neon Free plan currently documents 100 CU-hours and 1 GB Postgres storage per project, with scale-to-zero after five minutes idle. See [Neon Free plan quotas](https://neon.com/docs/introduction/plans) and [scale to zero](https://neon.com/docs/introduction/scale-to-zero). Usage must be checked in Neon before increasing observation frequency.

## Wallet custody boundary

The bot wallet is the dedicated Turnkey wallet, separate from the user's personal wallet. Neon stores only public wallet identity and public transaction evidence. It must never store a recovery phrase, raw private key, wallet authorization token or Turnkey API private key.

The UI displays the verified Turnkey public address only after preflight confirms the configured key/account, and shows SOL balance only after dual-RPC agreement. Funding is explicitly not recommended or enabled until the audited withdrawal path is implemented and tested; otherwise funds could be stranded in the bot wallet.

Withdrawal UI is present but disabled. The repository currently has no audited withdrawal transaction builder, signing endpoint, instruction allowlist, simulation, idempotent broadcast or dual-provider settlement reconciliation. Do not enable withdrawal or LIVE trading until those components and the user-approved limits are implemented and tested.
