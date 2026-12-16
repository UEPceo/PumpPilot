-- Learning-calibration counts take the newest market snapshots inside the
-- calibration window, capped at requirement+1. Existing observed_at indexes
-- lead with token_mint or pair_address, so the count scanned a multi-GB
-- table. Built concurrently by collector.migrate; do not wrap this file in
-- a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_market_snapshots_observed
  ON collector_market_snapshots (observed_at DESC);
