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

## Remaining integration work

This is a tested bootstrap primitive and recovery payload contract, not yet a running Rust↔Python transport or production runtime wiring. The collector still needs an authenticated internal request boundary, Rust startup must call recovery before enabling paper processing, and periodic reconciliation must freeze new entries on any divergence. A process-kill/restart integration test across the actual runtime remains required. Until those steps are complete, do not claim continuous autonomous paper execution.
