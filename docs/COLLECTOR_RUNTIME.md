# Collector runtime core

## Purpose
The Rust `CollectorCore` is a deterministic, bounded hot-path component for a future persistent Solana collector process. It is intentionally independent of Android, network clients and database drivers.

## Implemented
- Provider registration and heartbeat state.
- Minimum independent-feed count, heartbeat freshness and bounded slot-skew health gate.
- Normalized event ingestion only from registered, connected providers.
- Clock-order validation and bounded in-memory dedupe by (signature,event_index).
- Cross-provider duplicate observations retain the earliest received copy while still pending.
- Bounded pending queue with explicit backpressure; events are not silently dropped when full.
- Canonical chain-order draining by slot, transaction index, event index and signature.
- Explicit slot-gap recording from a slot-aware adapter. Missing trade events alone are not treated as missing slots because empty Solana slots are legitimate.
- Provider slot regression and slot gaps keep health unhealthy until independently verified reconciliation is recorded.
- Bounded hot-path dedupe cache.

## Mandatory integration contract
1. The provider adapter must persist raw provider payloads before decoding or downstream use.
2. It must create `EventEnvelope` values only after validating signature, provider identity, slot, transaction index, event index and source timestamps.
3. It must call `mark_slot_gap` only when the upstream source provides authoritative slot-coverage evidence.
4. After a fork, rollback or slot regression, health remains blocked until a verified backfill/reconciliation checkpoint is complete.
5. The adapter must enforce durable uniqueness in PostgreSQL. The Rust dedupe cache is intentionally bounded and is not a substitute for database constraints.
6. A downstream strategy may consume drained events only while `RuntimeHealth.healthy` is true and the persistent raw event write has succeeded.

## Not implemented
- No websocket/RPC/Geyser client, provider credentials or network reconnection loop.
- No PostgreSQL driver or migration runner; `collector/schema.sql` remains a schema artifact.
- No Pump.fun/PumpSwap account decoder or program-ID verification.
- No claim of live ingestion, continuous uptime or production collector readiness.

This core is a foundation for a dedicated persistent worker, not a deployable live collector by itself.


## Persistent dual-provider worker (PR #8)
The worker lives in `collector/worker.py` and runs independently of Android. It requires exactly two provider configurations, each with a WSS subscription endpoint and HTTPS JSON-RPC endpoint. Provider A/B hostnames and IDs must differ. Each websocket subscribes separately to each program ID because Solana `logsSubscribe` supports one `mentions` address per subscription.

For each matching notification the worker:
1. Updates the provider heartbeat/checkpoint.
2. Inserts the full raw notification into `collector_raw_notifications` and commits it before any HTTP lookup.
3. Fetches the confirmed transaction using that same provider's HTTPS endpoint.
4. Resolves outer and CPI instructions in execution order against the pinned official Pump/PumpSwap IDL instruction/account registry.
5. Rejects failed transactions, unknown discriminators, incomplete account layouts and instructions without supported trade/create semantics.
6. Inserts decoded observations and wallet graph edges/evidence idempotently.

The Pump `create` creator is decoded from the Borsh instruction argument, not assumed to be the transaction fee payer. Trade amounts are not inferred from instruction presence; graph evidence currently records wallet/token relation and provenance only. Raw payloads remain available for future decoder versions.

### Deployment
Apply migrations automatically at container startup, then start the persistent worker:
```bash
cp .env.collector.example .env
# Fill DATABASE_URL and two independent provider endpoint pairs.
docker compose -f docker-compose.collector.yml up --build -d
docker compose -f docker-compose.collector.yml logs -f collector
```
The database must be PostgreSQL 15+. The container runs as non-root, read-only, with all Linux capabilities dropped. Do not expose the database publicly. Use a dedicated persistent host/container service, not a short-lived serverless function.

### Limits and safety
- Provider credentials are never stored in the repository or Android APK.
- This is a confirmed-commitment research observer, not a trading executor.
- Solana logs subscriptions do not provide authoritative complete slot coverage. Do not infer missing slots from absence of program logs; a separate block/slot reconciliation adapter is still required.
- The worker currently uses confirmed transactions and does not implement fork rollback/replay checkpointing or full token balance delta accounting.
- Unknown instructions are retained as raw payloads but do not enter the graph.
- No buy/sell amount, closed-wallet PnL, liquidity or exitability is claimed from instruction accounts alone.
