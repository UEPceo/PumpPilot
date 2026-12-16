-- Retention delete:expired selects WHERE decode_status='expired'
-- AND last_decode_attempt_at < cutoff ORDER BY last_decode_attempt_at.
-- Migration 083 indexes (decode_status, received_at) and the retry indexes
-- (002/005/052) are partial to pending/transaction_unavailable, so the
-- expired batch had no index: on 2026-12-16 it timed out past 60 s every
-- retention cycle on the VPS. Partial index keeps it small: only expired
-- rows waiting out their 6 h window are indexed.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_collector_raw_expired_attempt
  ON collector_raw_notifications (last_decode_attempt_at)
  WHERE decode_status = 'expired';
