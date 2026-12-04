ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS retry_exhaustion_reason TEXT
  CHECK (retry_exhaustion_reason IS NULL OR length(retry_exhaustion_reason) BETWEEN 1 AND 96);
