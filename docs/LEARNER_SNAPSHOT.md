# Durable learner snapshot (D6)

The daemon no longer has to replay the whole closed-trade history on
every restart. The runtime learner state is persisted as one versioned
JSON document and loaded on startup, with a keyset catch-up for closes
committed after the snapshot.

## Document (version 1)

Produced by `AdaptiveNetEdgeRuntime::snapshot_json()` (`engine/src/strategy_runtime.rs`):

```json
{
  "version": 1,
  "last_edge_outcome_id": 41,
  "net_edge": {
    "version": 1,
    "total_recorded": 2,
    "last_closed_at_ms": 2000,
    "seen_position_ids": ["p-1", "p-2"],
    "buckets": [
      {"regime": 2, "setup": 17, "consecutive_losses": 0,
       "last_closed_at_ms": 2000, "outcomes": [[1000, 0.02], [2000, 0.01]]}
    ]
  },
  "indicator": {
    "version": 1,
    "last_closed_at_ms": 2000,
    "buckets": [
      {"regime": 2, "setup": 17, "weights": [0.01, "...", 0.001],
       "samples": 2, "residual_mse": 0.001, "last_closed_at_ms": 2000,
       "seen_position_ids": ["p-1", "p-2"]}
    ]
  }
}
```

- `net_edge` is the `NetEdgeLearner` state: windowed outcomes per
  bucket (max 200), the dedup set (`seen_position_ids`, sorted, so the
  document is deterministic), `total_recorded` and the derived
  counters (`consecutive_losses`, `last_closed_at_ms`).
- `indicator` is the `AdaptiveIndicatorLearner` state: the 17 linear
  weights per bucket, sample counts, residual MSE, last close and the
  per-bucket dedup set.
- `last_edge_outcome_id` is the keyset resume cursor: the last
  `outcome_id` consumed from the reconciled edge-history ledger.
- Per-position hysteresis (`AdaptiveController`) is NOT part of this
  document; it is restored through the existing `controller-state`
  endpoints, as before.

The engine has no serializer dependency: the document is built by
hand and parsed with the strict JSON parser in
`engine/src/paper_snapshot.rs` (`parse_json_value_large`, 10 MiB
budget, matching the server cap).

## Storage and endpoints (migration 069)

- Table `paper_learner_snapshots`: one row per paper account
  (`account_id` PK), `version`, `snapshot` JSONB,
  `last_edge_outcome_id`, `recorded_count`, `updated_at`.
- `GET /internal/v1/paper/accounts/{account_id}/learner-snapshot`
  returns `{"version": 1, "snapshot_json": "<document>",
  "last_edge_outcome_id": ..., "recorded_count": ..., "updated_at": ...}`.
  A missing row is a 404 (`learner_snapshot_not_found`), never an
  empty snapshot.
- `POST /internal/v1/paper/learner-snapshot` with
  `{"account_id": ..., "snapshot_json": "<document>"}` validates the
  document fail-closed (`collector/learner_snapshot.py`) and upserts
  the row. A later snapshot overwrites it.

Both routes use the internal PAPER HMAC secret, like the other
internal paper routes. The server re-validates every derived counter
(streaks, last-close timestamps, `seen == total_recorded`, weight
clamps), so a corrupt or hand-edited document is rejected with 400
and can never silently change what the learner believes.

## Startup and refresh flow

1. `restore_learner_history_with_snapshot` (bootstrap) tries the
   snapshot first. It cross-checks the envelope cursor and
   `recorded_count` against the document; any mismatch falls back to
   the full keyset replay.
2. After a snapshot load, the keyset refresh catches up from the
   snapshot cursor, so closes committed after the snapshot — including
   between pages, or between the save and this load — are picked up,
   never re-fetched and never lost. A failed catch-up falls back to
   the full replay; only if the replay fails too does startup fail,
   exactly as before.
3. The daemon persists a fresh snapshot after a replay-based restore
   and after any refresh that added outcomes. Saves are best-effort:
   a failed save is logged (`paper_runtime_learner_snapshot_persist_degraded`)
   and never freezes entries or stops the daemon, because the replay
   remains available.

## Equivalence guarantee

Restoring a snapshot is exactly equivalent to replaying the whole
history through `record_closed`: same `assess` per bucket, same
`recorded_count`, same indicator `assess` for any feature vector.
Covered by `snapshot_restores_exactly_the_replayed_learner_state`
and `snapshot_catch_up_after_concurrent_close_matches_full_replay`
in `engine/src/strategy_runtime.rs`. The client transport is covered
by stub-server tests in `engine/src/paper_ledger_client.rs`, the
server validation by `collector/tests/test_learner_snapshot.py` and
the endpoints by `test_learner_snapshot_round_trips_and_rejects_invalid_documents`
in `collector/tests/test_api_integration.py`.

## Limits

- Snapshot documents are capped at 10 MiB on both sides (server
  validation, Rust client `MAX_LEARNER_SNAPSHOT_BYTES`). The client
  keeps its 64 KiB / 1 MiB bounds for every other internal call; only
  the snapshot calls use the larger budget, because the dedup set
  legitimately grows with closed-trade history.
- The snapshot only ever round-trips state the runtime built from
  reconciled closed trades. It invents no edge, fill, outcome or
  calibration, and it never touches LIVE state, the kill switch,
  arming or calibration mode.


## Runtime learner training-clock diagnostics

The candidate diagnostic reports `training_data` for `net_edge` and
`adaptive_indicator`. Each entry contains the in-memory sample count,
the newest reconciled close timestamp (`last_closed_at_ms`), and its
age relative to the runtime wall clock (`age_ms`).

The status is deliberately descriptive, not an authorization or freshness
gate:

- `empty`: no training samples are represented.
- `observed`: samples and a non-future close timestamp are available.
- `timestamp_unavailable`: samples exist but no close timestamp is available.
- `future_timestamp`: the latest close timestamp is ahead of the runtime clock;
  age is null rather than negative.

No freshness threshold is applied. `observed` does not mean fresh or validated.
This timestamp describes the newest training outcome, **not** snapshot
persistence time, restore time, collector observation time, or runtime
refresh time. Those clocks remain separate and are not inferred from one
another. Learner diagnostics remain read-only and do not alter assessment,
sizing, entry decisions, or PAPER/LIVE authorization.
