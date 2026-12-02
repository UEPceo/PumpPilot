-- Retry raw notifications whose provider has not indexed the transaction yet.
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS decode_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS last_decode_attempt_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS collector_raw_retry_idx
  ON collector_raw_notifications(decode_status,last_decode_attempt_at,received_at)
  WHERE decode_status IN ('pending','transaction_unavailable');
