-- Latest checkpoint per mint (strategy-input evidence) filtered by mint and
-- ordered by captured_at; the only index was on captured_at alone, forcing
-- a scan of checkpoint history per candidate mint.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_launch_checkpoints_mint_captured
  ON launch_checkpoints (mint, captured_at DESC);
