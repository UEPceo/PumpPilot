# Persistent Solana collector

## Architecture
The provider-neutral Rust `CollectorCore` remains the deterministic in-memory integrity primitive. PR #8 adds a separate long-running Python process in `collector/worker.py`. Android is not involved in ingestion.

The worker requires exactly two independent providers, each with a WSS endpoint and HTTPS JSON-RPC endpoint. Provider IDs and WSS/HTTPS hostnames must be distinct. Optional bearer tokens are read from environment variables only. The worker subscribes to Pump and PumpSwap separately using one `logsSubscribe` mention per program, plus `slotSubscribe` for provider liveness. A slot notification is a heartbeat only; it is not proof of complete block coverage. A bounded decode queue applies backpressure instead of silently dropping notifications.

## Raw-first processing
For each logs notification:
1. Update provider heartbeat and high-water slot.
2. Persist the complete raw notification in `collector_raw_notifications`.
3. Fetch the confirmed transaction through the same provider's HTTPS endpoint.
4. Decode outer and CPI instructions in execution order against the pinned IDL snapshots.
5. Persist supported create/buy/sell observations and wallet graph evidence idempotently.

Raw notifications are committed before transaction lookup. Transactions that are not yet indexed are marked `transaction_unavailable` and retried by the background reprocessor up to 20 times, preventing an unavailable old signature from starving newer events. Failed transactions, unknown discriminators, incomplete account layouts and non-supported instructions do not enter the graph. Original payloads remain stored for replay.

## IDL and decoding scope
Pinned IDL source: `pump-fun/pump-public-docs`, commit `e244b35ba70864c029411e81ed1bbd4dee4d2926`. The two checked-in registries include current instruction discriminators, account order and argument layouts for the Pump and PumpSwap programs.

Supported instruction semantics:
- Pump `create`: the creator is decoded from the Borsh `creator` argument; it is not assumed to be the transaction fee payer.
- Pump/PumpSwap `buy`, `buy_v2`, `buy_exact_quote_in_v2`: wallet buys token.
- Pump/PumpSwap `sell`, `sell_v2`: wallet sells token.

The worker does not infer quote amounts, token deltas, closed PnL, liquidity, or exitability from instruction presence. Those require verified balance-delta/account-state and sell-quote integrations. Unknown instructions are retained as raw notifications.

## Database migrations and deployment
PostgreSQL 15+. The container runs ordered SQL migrations before starting the worker:
```bash
cp .env.collector.example .env
# Configure DATABASE_URL and two independent provider endpoint pairs.
docker compose -f docker-compose.collector.yml up --build -d
docker compose -f docker-compose.collector.yml logs -f collector
```
Migration files are in `collector/migrations/`. `collector/migrate.py` records each applied filename in `schema_migrations`. The container runs as non-root, read-only, with all Linux capabilities dropped.

## Integrity controls
- A provider slot moving backwards relative to its persisted high-water checkpoint latches `integrity_blocked` and writes one unresolved alert per provider.
- A subsequent heartbeat does not clear the latch.
- A disconnected provider remains disconnected even if a previous reconciliation was recorded.
- An operator may run `docker compose -f docker-compose.collector.yml run --rm collector python -m collector.reconcile_provider --provider-id ... --verified-slot ... --evidence-reference ...` only after independently backfilling and verifying through at least the previous high-water slot and confirming the provider has caught up. The command records the evidence reference and clears the latch; it does not fabricate backfill data.
- The worker does not infer missing slots from absence of program logs. Solana slots may be skipped. Authoritative block coverage and fork rollback reconciliation remain a separate adapter.

## Current limitations and release gates
- No provider credentials are included; two provider accounts and endpoint pairs must be provisioned by the operator.
- No live data connection has been exercised in this repository CI. Tests are deterministic and offline.
- The worker uses confirmed commitment, not processed commitment, and is an observer only.
- It does not yet backfill authoritative block coverage, reconcile forks automatically, calculate token balance deltas, price fees, obtain sell quotes or execute paper orders.
- The authenticated Android graph query/fanout API and lab session relay are not implemented.
- No transaction signing, wallet custody or live trading exists.
