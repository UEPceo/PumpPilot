-- Supports the bounded, provider-fair retry scheduler without deleting raw evidence.
-- This migration is executed outside a transaction by collector.migrate because
-- CREATE INDEX CONCURRENTLY must not run inside a transaction block.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_collector_raw_retry_fair
  ON collector_raw_notifications
    (provider_id, last_decode_attempt_at, received_at DESC, id)
  WHERE retry_exhausted = FALSE AND decode_attempts < 20;
