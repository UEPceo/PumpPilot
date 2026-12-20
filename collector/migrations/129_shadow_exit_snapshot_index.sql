-- See 128: FK-check index for snapshot retention deletes.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_shadow_outcomes_exit_snapshot
  ON paper_strategy_shadow_outcomes (exit_snapshot_id)
  WHERE exit_snapshot_id IS NOT NULL;
