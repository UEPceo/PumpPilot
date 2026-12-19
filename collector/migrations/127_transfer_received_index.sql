-- Derived retention deletes transfer observations oldest-first by
-- received_at (when we saw them; observed_at is on-chain event time
-- and can be years old for hydrated history).
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transfer_observations_received
  ON collector_transfer_observations (received_at);
