-- Durable per-position ExitEngine state. The entry price is sourced from the first
-- persisted BUY fill; peak and first-TP state are updated with optimistic CAS.
-- No liquidity floor is enabled until an absolute, source-verified liquidity value exists.
CREATE TABLE IF NOT EXISTS paper_exit_engine_state (
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  position_id TEXT NOT NULL REFERENCES paper_positions(position_id),
  entry_price NUMERIC(38,18) NOT NULL CHECK (entry_price > 0),
  peak_price NUMERIC(38,18) NOT NULL CHECK (peak_price >= entry_price),
  first_take_profit_taken BOOLEAN NOT NULL DEFAULT FALSE,
  observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
  version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (account_id, position_id)
);
CREATE INDEX IF NOT EXISTS paper_exit_engine_state_updated_idx
  ON paper_exit_engine_state(account_id, updated_at DESC);
