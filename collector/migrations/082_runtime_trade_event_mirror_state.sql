-- The count lets the writer prune only when a new mint exceeds the bounded working set.
ALTER TABLE collector_runtime_trade_event_cursors
  ADD COLUMN IF NOT EXISTS mirror_state_count BIGINT NOT NULL DEFAULT 0
  CHECK (mirror_state_count >= 0);

-- Latest confirmed event per mint, maintained atomically with the append-only journal.
-- The daemon restores this bounded state table instead of replaying the full event history.
CREATE TABLE IF NOT EXISTS collector_runtime_trade_event_mirror_state (
  runtime_id TEXT NOT NULL REFERENCES collector_runtime_trade_event_cursors(runtime_id) ON DELETE CASCADE,
  mint TEXT NOT NULL,
  slot BIGINT NOT NULL CHECK (slot >= 0),
  transaction_index BIGINT NOT NULL CHECK (transaction_index >= 0),
  event_index INTEGER NOT NULL CHECK (event_index >= 0),
  event_payload JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(runtime_id,mint)
);

CREATE INDEX IF NOT EXISTS collector_runtime_trade_event_mirror_state_eviction_idx
  ON collector_runtime_trade_event_mirror_state
    (runtime_id,slot DESC,transaction_index DESC,event_index DESC,mint DESC);
