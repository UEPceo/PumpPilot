# Architecture (planned)

```text
Pump.fun event sources / Solana RPC
          |
  Stream collector (timestamp, dedupe, reconnect)
          |
  Normalizer + metadata enrichment
          |
  Risk filters (hard gates) -> Candidate scoring (explainable)
          |
  Strategy policy + portfolio/risk manager
          |
  Paper executor (initial default) -> Trade journal / dashboard

Wallet UI: wallet adapter -> user-controlled wallet -> signed transactions
```

Keep collection, analysis, strategy, risk, and execution as separate modules. Execution must refuse if emergency-stop is active, data is stale, risk budget is exhausted, or simulation fails. Each decision should persist the input snapshot and reason codes for audit/replay.
