-- Durable, independent retry state for PumpSwap market-snapshot candidates.
-- Kept separate from Pump bonding-curve polling because graduated mints are
-- not guaranteed to have complete token_launches rows.
CREATE TABLE IF NOT EXISTS pumpswap_quote_poll_state (
  mint TEXT PRIMARY KEY,
  last_attempt_at TIMESTAMPTZ NOT NULL,
  next_attempt_at TIMESTAMPTZ NOT NULL,
  consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
  last_result TEXT NOT NULL CHECK (length(last_result) BETWEEN 1 AND 96),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS pumpswap_quote_poll_state_due_idx
  ON pumpswap_quote_poll_state(next_attempt_at ASC);
