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

**Execution boundary (PAPER only):** on each healthy cycle, `paper_runtime_daemon` reconciles the persisted book and learner history, then runs `process_candidate_preselection`. That worker fetches the candidate queue, the versioned StrategyInput evidence envelope, market context, and a size-specific Jupiter round-trip quote. It evaluates the typed builder, on-chain flow gate and restored learner; missing/stale evidence forces WATCH. The current Jupiter adapter is quote-only and indicative. It is now explicitly ineligible to create a PAPER position: `paper_simulation_eligible` remains false and the reason `validated_paper_execution_model_unavailable` is recorded. Consequently, the candidate worker can persist decisions but cannot open positions until a separately validated transaction-build, simulation and fill model is implemented. No chain fill, live execution quote, signing or broadcast is performed. The periodic open-position supervisor separately reads timestamped DEX Screener context and persists account freeze/pause and per-position reduction/exit-review directives. DEX Screener is a single context source, not a second RPC quorum or executable depth source. `sell_quote_fresh` remains false for the position-management path; autonomous sell execution is not implemented. Do not claim a fully closed autonomous PAPER lifecycle until quote-backed exit simulation, process-level Rust restart recovery, and end-to-end chaos tests pass.


## Verified round-trip evidence — 4 December 2026

The current repository has several distinct proof layers; they must not be conflated:

- Rust CI validates the StrategyInput builder and collector adapter. Missing strategy-cohort evidence is preserved as `closed_trade_strategy_cohort` and forces `WATCH` with zero position size.
- PostgreSQL API integration tests cover authenticated PAPER entry, idempotent retry, snapshot reconciliation, exit, closure and trade scoring.
- Ledger integration tests cover partial exits, a fresh PostgreSQL pool after simulated collector restart, recovery of remaining quantities/cost basis/realized PnL and seen idempotency keys, subsequent closure, and fail-closed rejection of snapshot drift.
- Adaptive-ledger tests cover deriving closed-trade outcomes from reconciled fills and storing them once by position ID. A runtime round-trip regression additionally asserts that the authenticated edge-history endpoint returns the closed position's regime/setup and ledger-derived net return.

These tests prove collector/API/ledger behavior and individual Rust boundaries. They do **not** yet prove that a running Rust daemon was killed and restarted against the same staging PostgreSQL instance while a real candidate passed every data gate, nor that an exit was quote-backed and simulated by that daemon. No staging execution or real independent provider credentials are asserted by CI. The remaining proof is an opt-in staging run using two independently provisioned providers, recorded raw evidence, a bounded quote size, forced daemon termination/restart, and reconciliation of the same position and idempotency keys. Keep the PAPER account paused/frozen on any mismatch.
