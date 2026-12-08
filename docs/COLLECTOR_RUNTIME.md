# Persistent Solana collector

## Architecture
The provider-neutral Rust `CollectorCore` remains the deterministic in-memory integrity primitive. PR #8 adds a separate long-running Python process in `collector/worker.py`. Android is not involved in ingestion.

The worker requires exactly three independently configured providers (A, B and C), each with a WSS endpoint and HTTPS JSON-RPC endpoint. Provider IDs and WSS/HTTPS hostnames must be distinct. Event decoding and downstream account evidence require a matching 2-of-3 quorum; one provider may be unavailable without stopping observation, but one source alone never authorizes corroborated evidence. Optional bearer tokens are read from environment variables only. The worker subscribes to Pump and PumpSwap separately using one `logsSubscribe` mention per program, plus `slotSubscribe` for provider liveness. A slot notification is a heartbeat only; it is not proof of complete block coverage. A bounded decode queue applies backpressure instead of silently dropping notifications.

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

The worker extracts owner-level raw token balance deltas from pre/post token balances for supported buy/sell events. Wrapped SOL and USDC net transaction deltas are recorded only when unambiguous; native lamport changes and total transaction fees remain separate. These are transaction-level wallet net deltas, not guaranteed per-instruction swap amounts. Missing owners, malformed amounts, ambiguous quote assets and direction mismatches are retained with explicit non-complete status. No closed PnL, priority-fee breakdown, MEV cost, liquidity or exitability is inferred. Unknown instructions are retained as raw notifications.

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
- The authenticated graph query/stream API and consented lab session relay are implemented; Android client integration is tracked separately.
- No transaction signing, wallet custody or live trading exists.


## Authenticated graph API and lab relay (PR #9)
A separate long-running aiohttp API service exposes read-only graph queries and consented lab telemetry. It runs from the same collector image but as a separate container process.

### Pairing and token lifecycle
1. Generate a one-time pairing code from an operator-controlled environment:
   `docker compose -f docker-compose.collector.yml run --rm collector python -m collector.pairing_admin issue --scopes graph:read,lab:read,lab:write --ttl-minutes 10`
2. Enter that code into the trusted device pairing flow. The code is single-use, stored only as a SHA-256 hash and expires in at most 30 minutes.
3. The API returns a 15-minute HMAC-SHA256 access token and a rotating refresh token with a 30-day absolute expiry. Only the refresh-token hash is stored.
4. Refresh rotates the refresh token. Revoke invalidates the device session; access requests check revocation in PostgreSQL.
5. The signing key is server-only in `PUMPPILOT_JWT_SECRET` and must be generated with at least 32 random bytes. Never put it in Android or source control.

### API routes
- `GET /health`: database liveness.
- `POST /v1/device/pair`, `POST /v1/device/refresh`, `POST /v1/device/revoke`.
- `GET /v1/graph/cursor`: current decoded-event cursor for stream bootstrap.
- `GET /v1/graph/neighborhood?entity_id=<base58>&limit=50`: one-hop read-only graph plus evidence provenance and a race-safe `stream_cursor`.
- `GET /v1/graph/stream?after_id=<cursor>`: authenticated WSS stream of newly persisted graph edges, polled from the decoded-event table and replay-safe by monotonic event ID.
- `POST /v1/lab/sessions`: creates a session only when `consented_to_share=true`.
- `POST /v1/lab/sessions/{id}/end`: explicitly terminates an owned session.
- `GET /v1/lab/sessions/{id}/ws`: authenticated WSS event intake with sequence acknowledgements and idempotent retry.
- `GET /v1/lab/sessions/{id}/events`: paginated session history.

Lab event payloads are size-limited, have an allowlist of event types, require timezone-aware timestamps and contiguous sequence numbers, and reject credential-like field names. The server closes the session when the WSS connection disconnects and revalidates the device token at least every 30 seconds, including while the socket is idle; a new run receives a new session ID. Revoking a device stops local lab sharing and invalidates the server session. The API never accepts private keys, seed phrases, access tokens or refresh tokens as telemetry.

### Network deployment
The compose API port is bound to `127.0.0.1:8080`; place a TLS-terminating reverse proxy in front of it for remote Android clients and WSS. Do not expose the plain HTTP port publicly. Apply migrations with the PostgreSQL advisory lock so worker and API startup cannot race.

### Integration boundary
PR #10 wires the Android app to one-time pairing, Android Keystore-backed refresh-token storage, graph neighborhood snapshots, authenticated WSS graph streaming and explicitly consented lab telemetry. The app has not yet been tested against a deployed production endpoint; configure HTTPS/WSS, PostgreSQL and provider credentials in staging before connecting. ChatGPT cannot autonomously attach to a user's phone or maintain an unattended WSS session; session exports or an explicitly connected integration remain necessary for analysis in ChatGPT.


### Graph stream cursor correctness
PostgreSQL sequence values are allocated before transaction commit, so a plain `MAX(id)` cursor can skip a lower uncommitted row if a higher ID commits first. The collector therefore takes transaction-scoped advisory lock `731984206` before inserting decoded events. This makes event ID allocation and commit order consistent for this single-writer path, allowing the API to replay safely from a cursor. The trade-off is serialized decoded-event persistence; before increasing ingestion throughput, replace this with a commit-ordered outbox/logical-decoding design and preserve the cursor guarantee.


### Idle-session revocation
The lab WSS receiver must not rely on client messages to revalidate credentials: an idle socket is also reauthenticated on a 30-second timeout. A revoked/expired session receives an error and is closed. Disconnect cleanup marks the consented lab session ended, including process-loss and network-loss cases. The Android revoke action explicitly ends any active lab session and closes its socket before revoking the device refresh token.


### Wallet balance ledger API semantics
The ledger endpoint is an evidence view, not a performance report. Token and quote amounts are owner-level net transaction deltas from pre/post balances and can include unrelated transfers or other instructions in the same transaction. Native SOL deltas can include rent and unrelated transfers. Transaction fee fields do not decompose priority fees. Missing/ambiguous values stay null. Do not derive instruction-level execution price, cost basis, realized/unrealized PnL, win rate or strategy edge from these rows without instruction-level attribution, transfer/rent accounting, and independently validated fixtures.


## Staging preflight (read-only)

After provisioning two independent provider accounts, applying migrations, and starting the collector/API stack, run:

`docker compose -f docker-compose.collector.yml run --rm collector python -m collector.preflight`

The command checks both HTTPS RPC endpoints (`getVersion`, confirmed `getSlot`), opens each WSS endpoint and requires acknowledgements for the pinned Pump/PumpSwap log subscriptions and slot subscription, then verifies that PostgreSQL has every migration and exactly the configured provider identities with no integrity latch. It fails closed if either provider is unavailable or the database does not match configuration. It prints provider IDs, hostnames, Solana versions and slots; it never prints credentials.

This is a connectivity/schema preflight, not a proof of complete market data. It does not validate historical backfill, fork reconciliation, price/liquidity reconstruction, a fresh size-specific sell quote, paper fills or controller-to-position execution. CI uses mocked provider/database boundaries and does not connect to mainnet. Real staging readiness requires operator-supplied secrets and an actual successful preflight run.


## Market flow observation API

Authenticated devices with the `market:read` scope can request:

`GET /v1/market/flow?mint=<base58-mint>&window_minutes=5`

The endpoint aggregates decoded buy/sell events from the exact owner-level balance-delta ledger over a 1–60 minute window. It reports buy/sell event counts, distinct actor counts, quote-mint raw-unit flow (only complete, direction-consistent USDC/wSOL token balance deltas), incomplete event counts, latest observation/receipt timestamps, and independent provider heartbeat state.

It deliberately does **not** manufacture a price, market cap, liquidity, executable sell quote, realized PnL, or provider quorum. Native SOL wallet changes are excluded from quote flow because rent and unrelated transfers can contaminate them. The current balance ledger deduplicates by transaction signature/instruction/program and retains one provider attribution; therefore two healthy transport feeds do not establish event consensus; only matching decoded events count. The endpoint exposes that limitation explicitly. A market snapshot is not safe for position sizing or automated exits until price/liquidity reconstruction and a fresh size-specific sell quote are implemented and independently validated.

Issue device pairing codes with `market:read` explicitly selected, or use the updated default scope set. Never include provider credentials in mobile requests.


## Independent provider event evidence

Migration `009_independent_event_sources.sql` stores a provider-specific decoded observation for each transaction signature, instruction index and program. Canonical decoded events remain deduplicated for graph and wallet-ledger consumers, while a second provider's matching or conflicting observation is retained separately.

The market-flow API reports the maximum observed, matching and mismatched provider counts for the events in each quote-mint group. A matching observation requires the same signature/instruction/program key plus slot, relation, actor wallet and mint. A mismatch remains visible; it is not silently reconciled away. This is evidence of agreement on decoded event identity, not proof of complete feed coverage, fork finality, instruction-level amounts, price, reserves or executable exit liquidity.


## Internal paper runtime boundary

The API exposes server-to-server paper-ledger routes, disabled unless the API process receives a separate 32-byte-minimum PUMPPILOT_INTERNAL_PAPER_SECRET:

- POST /internal/v1/paper/entry — persists a Rust-authorized paper decision, evidence, position snapshot and entry fill atomically.
- POST /internal/v1/paper/exit — persists a partial/full exit and updated position snapshot atomically.
- GET /internal/v1/paper/accounts/{account_id}/snapshot — reads the committed position/fill ledger and runs fail-closed restart reconciliation.

Each request signs the exact HTTP method, path, timestamp, nonce and SHA-256 body digest using HMAC-SHA256. Timestamps outside a 30-second window, malformed signatures and replayed nonces are rejected. Migration 011 stores one-time nonces with a short expiry. This secret is separate from the mobile JWT secret and must be generated independently, stored only in server/runtime secret stores, and never sent to Android or included in telemetry.

The routes do not accept mobile bearer tokens. The API currently provides the authenticated persistence boundary; a Rust HTTP client and collector startup integration are separate follow-up work. Do not treat this as an active paper runtime until the Rust engine calls these routes, startup recovery is mandatory, and periodic reconciliation is running. Keep the API's internal routes blocked at any public reverse proxy even though HMAC is required.


### Rust paper engine client

The Rust engine now includes a dependency-free HMAC-SHA256 HTTP client for the three internal paper endpoints. It supports only plain HTTP to a private service-network hostname such as http://api:8080; it must never be pointed at a public address. The HMAC secret is supplied at runtime and is not embedded in source or Android.

PaperBook exposes copy-on-write open_persisted/close_persisted methods. They build a candidate in-memory state, persist the corresponding fill and position snapshot, and publish the candidate only after the API acknowledges the database commit. A lost response can be retried with the same idempotency key. The Rust HMAC implementation is checked against a fixed cross-language vector matching the Python API verifier.

The client is not yet started by the collector Compose stack, and startup snapshot deserialization/restoration is not yet wired into a long-running Rust paper process. The HTTP calls are synchronous and intended for paper orchestration, not a latency-sensitive live execution path. Do not enable continuous paper operation until startup recovery, account-state restoration, adaptive-control persistence and a process supervisor are integrated.
