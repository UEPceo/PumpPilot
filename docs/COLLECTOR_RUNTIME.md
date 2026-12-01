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
