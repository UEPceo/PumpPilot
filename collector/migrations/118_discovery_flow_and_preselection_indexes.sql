-- Discovery/preselection load relief (2026-12-19): discovery timed
-- out every cycle under DB load; flow must be driven by recent
-- events per mint and preselection dedup by bootstrap snapshot id
-- without scanning history. Built concurrently by collector.migrate;
-- do not wrap this file in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_events_mint_flow_time
  ON collector_decoded_events (mint, (COALESCE(observed_at, received_at)) DESC)
  INCLUDE (signature, event_index, program_id, slot, actor_wallet, relation);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_strategy_obs_bootstrap_snapshot
  ON paper_strategy_observations ((evidence->>'bootstrap_snapshot_id'))
  WHERE evidence ? 'bootstrap_snapshot_id';
