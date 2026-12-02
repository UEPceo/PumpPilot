# Rust paper-book recovery bootstrap

## Scope

This change adds the Rust-side, fail-closed bootstrap primitive for a recovered paper account. The collector recovery query now includes every persisted order idempotency key alongside the account flags and positions, after the PostgreSQL fill history has reconciled.

The collector response maps to `PaperRecoverySnapshot`:
- `account_mode`, `paused`, and `entries_frozen` map directly from the account record.
- Each reconciled position maps to `RecoveredPaperPosition`; the caller must map `status == "closed"` to `closed`.
- `seen_idempotency_keys` maps from persisted `paper_order_requests`.

## Safety properties

- Invalid account mode, malformed/non-finite position values, inconsistent open/closed quantity, duplicate position IDs, and invalid/duplicate idempotency keys reject the entire bootstrap.
- A paused account restores with both new entries frozen and strategy paused. An entries-frozen account restores with new entries frozen.
- Existing idempotency keys are blocked inside the restored Rust book. They must be resolved by replaying the durable PostgreSQL ledger response; they must never be treated as fresh orders.
- Negative realized PnL is retained.
- No RPC, wallet, signer, transaction submission, or live execution is added.

## Startup and periodic reconciliation

The authenticated Rust ledger client now decodes the collector's reconciled JSON snapshot through a bounded strict parser. Startup uses `PaperBook::restore_persisted`; it returns no usable book if the API is unreachable, the source/reconciliation marker is wrong, a required field is absent, a number is non-finite, or the snapshot is malformed.

The periodic `PaperBook::reconcile_persisted` path fetches a fresh snapshot and compares every position, account pause/freeze state and idempotency key. Transport errors, invalid snapshots or any divergence freeze new entries and pause the strategy. It does not silently overwrite the local or durable state, and it does not fabricate exits.

The caller/supervisor must invoke startup restoration before starting its paper loop and schedule periodic reconciliation. A production Compose supervisor and a process-kill/restart test across the full Rust + collector + PostgreSQL runtime remain required. Until those are delivered and validated, do not claim continuous autonomous paper execution.


## Durable adaptive learner history

Adaptive entries now attach `adaptive_edge.regime` and `adaptive_edge.setup` to immutable decision evidence. When a position closes, the collector derives its net return from the reconciled realized PnL divided by the sum of buy fills plus entry fees, then inserts one row into `paper_edge_outcomes` (unique by position ID). The collector does not accept a client-supplied return label. The outcome is created in the same PostgreSQL transaction as the final sell fill.

The authenticated `GET /internal/v1/paper/accounts/{account_id}/edge-history?offset=0&limit=500` endpoint returns bounded pages from the immutable outcomes table using a monotonic outcome cursor. The Rust client validates source/reconciliation markers, pagination consistency, setup/regime ranges, finite net returns, timestamps and duplicate position IDs. Startup first performs full position/fill reconciliation, then rebuilds a replacement learner from every page before readiness. Subsequent cycles reconcile the complete position/fill snapshot and fetch only newly committed outcomes.

## Persistent supervisor

An opt-in `paper-runtime` Compose profile now runs `paper_runtime_daemon`. It requires:
- `PUMPPILOT_INTERNAL_PAPER_SECRET` (at least 32 bytes, private service network only)
- `PAPER_ACCOUNT_ID` (pre-provisioned paper account UUID)
- `PAPER_RECONCILE_INTERVAL_SECONDS` (5–300; default 15)

Start with:
`docker compose -f docker-compose.collector.yml --profile paper-runtime up -d --build paper-runtime`

Inspect:
`docker compose -f docker-compose.collector.yml --profile paper-runtime logs -f paper-runtime`

Startup restores positions and learner history before emitting ready. Every cycle reconciles the in-memory book against PostgreSQL and incrementally fetches only newly committed closed-trade outcomes. Any transport, reconciliation or history failure freezes the local book and writes a durable account pause/freeze plus an audit row in `paper_integrity_events`. The latch survives process restart and must be cleared only by a separate explicit operator recovery procedure.

**Execution boundary:** the supervisor now reads timestamped DEX Screener market context through the authenticated internal API and applies a separate hysteresis controller per open position. It persists account freeze/pause and per-position reduction/exit-review directives before changing local state. DEX Screener is a single context source, not a second RPC quorum or executable depth source. `sell_quote_fresh` remains false: the supervisor never executes a sell, never opens a new position, and cannot claim continuous autonomous trading. New paper entries must use `PaperBook::open_adaptive` or `open_adaptive_persisted`; raw open methods are crate-private, while the separate synthetic benchmark path only accepts clearly labeled synthetic fixtures.
