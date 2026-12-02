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
