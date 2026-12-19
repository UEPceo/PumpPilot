-- Shadow labeler window scan (2026-12-19). Built concurrently by
-- collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_strategy_obs_observed_ms
  ON paper_strategy_observations (observed_at_ms);
