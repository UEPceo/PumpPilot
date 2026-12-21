# CurveMirror fork invalidation and rebuild contract

CurveMirror is a bounded, in-memory research mirror. Its state is never an execution quote, fill, or authorization input. A latest-per-mint snapshot cannot reconstruct a mint's previous state after its newest event is invalidated; therefore invalidating an event at or after rollback slot N removes that mint's state entirely. It must not be used until rebuilt from a verified journal prefix.

The engine now exposes three fail-closed primitives:

- `invalidate_from_slot(N)`: removes every latest-per-mint state whose latest event is at or after N and updates the eviction index. States strictly before N remain.
- `rebuild_from_verified_prefix(events)`: sorts events deterministically by (slot, transaction_index, event_index), replays idempotently, and clears all state if any event fails validation. Work is capped at 200,000 events and the mirror itself remains capped at 50,000 mints.
- Duplicate journal keys with the same signature but conflicting reserve/fee state are rejected as `ReplayConflict`; they are not silently treated as a harmless duplicate.

This is an engine-level recovery primitive, not yet the complete durable checkpoint protocol. The existing PostgreSQL latest-per-mint snapshot and journal cursor are not modified by this change. A follow-up must persist checkpoint version, journal cursor, safe-prefix cursor, provider quorum/slot-coverage state, snapshot generation and invalidation reason; wire rollback/provider-disagreement/late-hydration signals into transactional invalidation; and make the daemon reject invalidated or unverified snapshots before replaying the verified prefix. Until that integration is merged and tested, the durable snapshot must not be described as fork-aware.

No event is a fill. No mirror state can change StrategyInput, gates, quotes, sizing, PAPER fills or LIVE authorization.
