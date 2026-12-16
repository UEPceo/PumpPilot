-- Drop redundant indexes on collector_raw_notifications (2026-12-16 IO
-- incident). The table takes ~4,700 inserts/min and every index is
-- maintained on every insert; it carried 11 indexes. These three serve no
-- live query shape:
--
-- * collector_raw_pending_idx (decode_status, received_at) WHERE status IN
--   ('pending','transaction_unavailable','decode_error') is a partial subset
--   of idx_collector_raw_status_received (migration 083, same columns, no
--   partial predicate).
-- * collector_raw_retry_idx (002) and collector_raw_retry_active_idx (005)
--   predate idx_collector_raw_retry_fair (052), whose partial predicate
--   (retry_exhausted = FALSE AND decode_attempts < 20) and column order
--   (provider_id, last_decode_attempt_at, received_at DESC, id) match the
--   retry claim query exactly.
--
-- Kept: PK, UNIQUE(provider_id, signature, program_id) (ingest dedupe, slot
-- coverage), collector_raw_signature_idx (peer marking, prehydrated
-- transaction reuse), collector_raw_slot_idx (slot diagnostics),
-- idx_collector_raw_retry_fair (retry claim), idx_collector_raw_received_at
-- (recent-ingestion probes), idx_collector_raw_status_received (retention /
-- expiry / backlog per status), idx_collector_raw_expired_attempt (expired
-- delete).
--
-- Executed outside a transaction by collector.migrate (registered in
-- CONCURRENT_DROP_INDEX_MIGRATIONS, dropped one by one and verified absent);
-- do not wrap this file in a transaction. The statements below are the same
-- drops for operators applying them by hand.
DROP INDEX CONCURRENTLY IF EXISTS collector_raw_pending_idx;
DROP INDEX CONCURRENTLY IF EXISTS collector_raw_retry_idx;
DROP INDEX CONCURRENTLY IF EXISTS collector_raw_retry_active_idx;
