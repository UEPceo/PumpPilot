-- Recent-ingestion and diagnostic probes filter collector_raw_notifications by
-- received_at. The retry indexes lead with decode status, so a 10-minute
-- received_at predicate sequentially scanned the multi-gigabyte raw table.
-- Built concurrently by collector.migrate; do not wrap this file in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_collector_raw_received_at
  ON collector_raw_notifications (received_at DESC);
