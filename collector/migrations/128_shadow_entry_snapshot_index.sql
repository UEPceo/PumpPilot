-- Derived retention (2026-12-20): deleting collector_market_snapshots
-- rows runs an FK check against paper_strategy_shadow_outcomes per row;
-- without this index that check seq-scanned 2.2 M shadow rows per row
-- and every retention cycle timed out before pruning anything.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_shadow_outcomes_entry_snapshot
  ON paper_strategy_shadow_outcomes (entry_snapshot_id)
  WHERE entry_snapshot_id IS NOT NULL;
