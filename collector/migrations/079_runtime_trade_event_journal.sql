-- Durable, replayable confirmed TradeEvent journal for the Rust PAPER runtime.
-- Cursor advancement and event append are committed in the same transaction.
CREATE TABLE IF NOT EXISTS collector_runtime_trade_event_cursors (
  runtime_id TEXT PRIMARY KEY,
  last_slot BIGINT NOT NULL DEFAULT 0 CHECK (last_slot >= 0),
  last_transaction_index BIGINT NOT NULL DEFAULT 0 CHECK (last_transaction_index >= 0),
  last_event_index INTEGER NOT NULL DEFAULT 0 CHECK (last_event_index >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS collector_runtime_trade_event_journal (
  runtime_id TEXT NOT NULL REFERENCES collector_runtime_trade_event_cursors(runtime_id) ON DELETE CASCADE,
  slot BIGINT NOT NULL CHECK (slot >= 0),
  transaction_index BIGINT NOT NULL CHECK (transaction_index >= 0),
  event_index INTEGER NOT NULL CHECK (event_index >= 0),
  signature TEXT NOT NULL,
  event_payload JSONB NOT NULL,
  persisted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(runtime_id,slot,transaction_index,event_index)
);

CREATE INDEX IF NOT EXISTS collector_runtime_trade_event_journal_replay_idx
  ON collector_runtime_trade_event_journal(runtime_id,slot,transaction_index,event_index);
