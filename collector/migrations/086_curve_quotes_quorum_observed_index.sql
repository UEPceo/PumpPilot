-- Learning-calibration counts take the newest provider_quorum curve quotes
-- inside the calibration window, capped at requirement+1. The only
-- observed_at index led with mint, so the count scanned the table.
-- Built concurrently by collector.migrate; do not wrap this file in a
-- transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_curve_quotes_quorum_observed
  ON pumpfun_curve_quotes (observed_at DESC)
  WHERE provider_quorum IS TRUE;
