-- Retention and expiry batches filter collector_raw_notifications by
-- decode_status and age, oldest first. The only status-leading index was the
-- partial pending index from migration 001, which generic plans cannot prove
-- applicable for parameterized status predicates, and terminal statuses had
-- no status-leading index at all: batches scanned oldest-first filtering
-- status across tens of millions of rows (2026-12-16 disk incident).
-- Built concurrently by collector.migrate; do not wrap this file in a
-- transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_collector_raw_status_received
  ON collector_raw_notifications (decode_status, received_at);
