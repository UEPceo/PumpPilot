# Roadmap

## Phase 0 — repo baseline
- App shell and dashboard scaffold.
- Risk/security principles documented.

## Phase 1 — discovery only
- Pump.fun new-token event ingestion using supported public data/API/RPC.
- Event deduplication, event timestamp vs receive timestamp, reconnect/backoff, rate-limit handling.
- Display mint, creator, curve state, metadata, source latency and feed health.
- No transaction signing or trade placement.

## Phase 2 — screening & risk model
- Liquidity/curve progress, holder concentration, creator history where data is reliable, sellability simulation, metadata checks, suspicious authority flags.
- Explainable scores and configurable hard rejection rules; reject unknown data rather than treating it as safe.

## Phase 3 — paper trading
- Position sizing, simulated fills, slippage, fees, failed fills, exits and portfolio tracking.
- Replay recorded data; evaluate out-of-sample, include survivorship bias and latency.
- Stop trading after daily loss cap; no compounding until verified.

## Phase 4 — wallet UX
- Connect external wallet; display addresses and balances; show transaction details.
- Transfers only after user review and wallet-native signing. Never ask for seed/private key.

## Phase 5 — gated execution (not in this scaffold)
- Separate audited execution service; simulation and dry-run by default.
- Manual enablement, small test allocation, spending caps, slippage ceiling, token allow/deny lists, cooldowns, kill switch, independent sell/exit checks.
- Transaction simulation and clear approval; no unattended unrestricted capital.

## Performance targets
- Measure event receive, decision, RPC request/response, submission, confirmation and end-to-end latency distributions (p50/p95/p99).
- A microsecond end-to-end claim is unrealistic over internet/RPC/blockchain. Optimize feed and local decision stages while measuring actual execution path.
