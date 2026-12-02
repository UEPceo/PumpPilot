ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS retry_exhausted BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX IF NOT EXISTS collector_raw_retry_active_idx
  ON collector_raw_notifications(last_decode_attempt_at,received_at)
  WHERE retry_exhausted=FALSE AND decode_status IN ('pending','transaction_unavailable');
