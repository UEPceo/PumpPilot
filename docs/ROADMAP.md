# Roadmap

## A — Native foundation
- Kotlin/Compose Android shell.
- Rust risk and signal primitives with unit tests.
- Paper-only, no signing.

## B — Persistent data plane
- Long-running collector with provider adapters (PumpPortal or Solana Geyser/gRPC after API/terms verification).
- Event schema, timestamping, dedupe, heartbeat, reconnect/backoff, slot-gap detection, bounded queues and replay.
- Authenticated WSS fanout; credentials remain server-side.

## C — Expert screening and paper trading
- On-chain authority, liquidity, holders, creator history, sellability and metadata checks.
- Explainable hard rejects, indicators/pattern context, risk-based sizing, fees/slippage/MEV and paper journal.
- Walk-forward validation including dead tokens and failed exits.

## D — Production reliability
- Redundant sources/RPC, persistence, push alerts, monitoring, p50/p95/p99, load/chaos/security tests.
- No live trading until independent audit and explicit external-wallet signing design.
