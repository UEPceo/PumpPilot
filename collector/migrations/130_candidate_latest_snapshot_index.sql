-- See 128: FK-check index for snapshot retention deletes from the
-- candidate queue side.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_candidate_queue_latest_snapshot
  ON paper_candidate_queue (latest_market_snapshot_id)
  WHERE latest_market_snapshot_id IS NOT NULL;
