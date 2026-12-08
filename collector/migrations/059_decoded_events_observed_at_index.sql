-- Learning-calibration and market-context counts filter decoded events by
-- observed_at. Existing indexes lead with mint, wallet, slot, or received_at.
-- Built concurrently by collector.migrate; do not wrap this file in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_collector_decoded_events_observed_at
  ON collector_decoded_events (observed_at DESC);
