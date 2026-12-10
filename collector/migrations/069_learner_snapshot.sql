-- Durable learner snapshot (D6). One versioned row per paper account
-- holding the whole runtime learner state (net-edge buckets, indicator
-- model weights, dedup sets, counters, keyset resume cursor) so a
-- daemon restart loads the snapshot instead of replaying the entire
-- closed-trade history. The server re-validates the document schema
-- on every save (collector/learner_snapshot.py); the table stores it
-- opaque as JSONB. Nothing here touches LIVE, the kill switch, arming
-- or calibration mode.
CREATE TABLE IF NOT EXISTS paper_learner_snapshots (
  account_id UUID PRIMARY KEY REFERENCES paper_accounts(account_id) ON DELETE CASCADE,
  version SMALLINT NOT NULL DEFAULT 1 CHECK (version = 1),
  snapshot JSONB NOT NULL CHECK (jsonb_typeof(snapshot) = 'object'),
  last_edge_outcome_id BIGINT CHECK (last_edge_outcome_id IS NULL OR last_edge_outcome_id >= 0),
  recorded_count INTEGER NOT NULL DEFAULT 0 CHECK (recorded_count >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
