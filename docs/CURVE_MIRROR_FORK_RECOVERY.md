# CurveMirror fork invalidation, rebuild and freshness contract

CurveMirror is a bounded, in-memory research mirror. Its state is never an execution quote, fill, or authorization input. A latest-per-mint snapshot cannot reconstruct a mint's previous state after its newest event is invalidated; therefore invalidating an event at or after rollback slot N removes that mint's state entirely. It must not be used until restored from a verified checkpoint and kept synchronized by a gap-free confirmed feed.

## Engine primitives

- `invalidate_from_slot(N)`: removes every latest-per-mint state whose latest event is at or after N and updates the eviction index. States strictly before N remain.
- `rebuild_from_verified_prefix(events)`: consumes an already globally ordered journal prefix in one linear pass, ordered strictly by `(slot, transaction_index, event_index)`. It does not sort or silently deduplicate: duplicate global positions return `ReplayConflict`, descending positions return `OutOfOrder`, missing transaction indexes fail closed, and any invalid input clears partial state. Work is capped at 200,000 events and the mirror at 50,000 mints.
- `indicative_round_trip_at_slot(..., current_slot, max_slot_age)`: refuses a quote when the mirror state is ahead of the observed feed slot or older than the caller's slot-age bound. The daemon uses a 32-slot bound for its indicative diagnostic.
- `apply_batch_transactional(events)`: applies a confirmed ordered page using an undo log bounded by touched mints, rather than cloning the full 50k-state mirror. If the PostgreSQL journal write fails, the daemon calls `rollback_batch`; on success it drops the undo token. Batch validation failures roll back internally.
- Indicative quote fields always retain `execution_ready=false`. The quote excludes Block0 tax, Token-2022 transfer fees, network/priority costs, Jito and rent, and is not a transaction simulation or fill guarantee.

## Durable recovery boundary

The PostgreSQL journal, latest-per-mint snapshot, cursor, snapshot generation and safe-prefix metadata are governed by the durable checkpoint protocol in `docs/CURVE_MIRROR_DURABLE_CHECKPOINTS.md` and `docs/GLOBAL_FINALIZED_SLOT_SCANNER.md`.

A checkpoint is usable only when the safe prefix has been established by dual-provider finalized block evidence, terminal A/B decode coverage, parent/hash lineage, exact journal reconciliation and snapshot recomputation. Legacy invalidated snapshots are not automatically trusted. The explicit empty-epoch bootstrap is forward-only and applies only to a pristine research runtime; it does not reconstruct historical state. The runtime feed flag remains an explicit operator-controlled opt-in and defaults off.

## Competitive use boundary

The daemon currently attaches CurveMirror state and indicative round-trip diagnostics as provenance only. It does not use this mirror as an entry gate, executable quote, sizing authority, PAPER fill or LIVE authorization. A future strategy use requires replay against exact on-chain reserves, measured quote error versus venue execution quotes, point-in-time signal validation and leakage-safe OOS evidence. More candidates or a faster local benchmark are not proof of alpha.

No event is a fill. No mirror state can weaken risk, sellability, fee-completeness or freshness gates.


Batch 26 adds shadow measurement only (`aggregate_curve_mirror_shadow`
in the latency diagnostics): status/age distribution and signed/abs
error in bps versus the dual-RPC curve quote on comparable rows.
Shadow metrics are not authorization, not a gate and not alpha
evidence; the mirror still excludes Block0, Token-2022 transfer
fees and network costs, so the error mixes definitions.
