-- Durable per-mint quote polling state. Prevents the quote observer from
-- repeatedly hitting the newest launch batch and rate-limiting both RPCs.
CREATE TABLE IF NOT EXISTS pump_quote_poll_state (
  mint TEXT PRIMARY KEY CHECK (length(mint) BETWEEN 32 AND 64),
  last_attempt_at TIMESTAMPTZ NOT NULL,
  next_attempt_at TIMESTAMPTZ NOT NULL,
  consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
  last_result TEXT NOT NULL CHECK (length(last_result) BETWEEN 1 AND 96),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS pump_quote_poll_due_idx
  ON pump_quote_poll_state(next_attempt_at,last_attempt_at);
