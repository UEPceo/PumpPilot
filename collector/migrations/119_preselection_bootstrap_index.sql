-- Preselection dedup load relief (2026-12-19). Built concurrently
-- by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_strategy_obs_bootstrap_snapshot
  ON paper_strategy_observations ((evidence->>'bootstrap_snapshot_id'))
  WHERE evidence ? 'bootstrap_snapshot_id';
