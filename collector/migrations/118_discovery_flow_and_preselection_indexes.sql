-- Discovery load relief (2026-12-19): flow driven by recent events
-- per mint without scanning history. Built concurrently by
-- collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_events_mint_flow_time
  ON collector_decoded_events (mint, (COALESCE(observed_at, received_at)) DESC)
  INCLUDE (signature, event_index, program_id, slot, actor_wallet, relation);
