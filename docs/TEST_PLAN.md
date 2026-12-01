# PumpPilot test plan

## Automated tests currently configured
- Rust engine unit tests for stale/missing data, authorities, liquidity, concentration, creator risk, sizing, technical indicators, rug-pull signals, feed health, event replay and wallet graph provenance/deduplication.
- Headless virtual lab CLI: `cargo run --locked --bin virtual_lab -- --repeat 3`. It runs 14 deterministic scenarios against the same `assess_rugpull` function used by screening, prints each expected/actual decision and exits non-zero if any expectation fails.
- CI runs Rust tests, virtual lab and Android unit tests/APK assembly as independent jobs. The virtual lab does not need a connected phone, wallet, RPC or market feed.
- Android unit tests ensure insecure ws:// and the reserved unconfigured WSS endpoint are refused.

## Virtual-lab scenarios
1. Healthy complete snapshot: should pass screening.
2. Creator rapid supply sale: should block.
3. Severe liquidity removal: should block.
4. Related-wallet coordinated selling: should block.
5. Provider slot/feed gap: should block.
6. No sell route: should block.
7. Missing critical ownership data: should block.
8. Active mint authority: should block.
9. Non-transferable token: should block.
10. Extreme holder concentration: should block.
11. Stale sell quote: should block.
12. Excessive exit impact: should block.
13. Insufficient executable exit depth: should block.
14. Invalid numeric market data: should block.

## Next suites
1. Real transaction fixtures from independently verified mainnet sources.
2. Replay: duplicates, order changes, slot gaps, forks/rollbacks and reconnect.
3. Property/fuzz: decoders, schemas, NaN/Inf, negatives and extreme payload sizes.
4. PostgreSQL integration and migration/restore testing.
5. Wallet graph relationship precision/recall against reviewed labelled cases.
6. Historical paper replay with fees, slippage, latency, partial fills and failed exits.
7. Load/soak/chaos: provider outages, DNS, rate limits, clock skew, memory pressure and queue backpressure.
8. Security: TLS/auth, replay, rate limits, redaction, dependency scanning and secret leakage.
9. Android lifecycle/network/rotation and notification integration.
10. Benchmark p50/p95/p99 by processing stage.

A synthetic pass proves only that the expected deterministic guard behavior occurred for that fixture. It does not validate live data ingestion, predict rugpulls, demonstrate strategy profitability or guarantee an exit.
