-- Batch 6 retention second wave (2026-12-23): age indexes for the
-- derived-retention delete batches in collector/derived_retention.py.
-- Built CONCURRENTLY one by one via CONCURRENT_MULTI_INDEX_MIGRATIONS
-- in collector/migrate.py (a multi-statement string would wrap them
-- in an implicit transaction, where CONCURRENTLY is illegal).
-- Already indexed, deliberately not rebuilt: launch_checkpoints
-- (captured_at, checkpoints_capture_idx) and
-- collector_jito_tip_floor_observations (observed_at primary key).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_holder_sample_observed
  ON collector_holder_sample_observations (observed_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_mint_authority_observed
  ON collector_mint_authority_observations (observed_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_venue_vault_observed
  ON collector_venue_vault_observations (observed_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pumpfun_read_fetched
  ON pumpfun_read_observations (fetched_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_capital_flow_events_received
  ON collector_capital_flow_events (received_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_capital_flow_windows_end
  ON collector_capital_flow_windows (window_end);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_mint_slot_coverage_last_seen
  ON collector_mint_slot_coverage (last_seen_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_candidate_queue_expired_updated
  ON paper_candidate_queue (updated_at)
  WHERE candidate_state = 'expired';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trade_event_journal_persisted
  ON collector_runtime_trade_event_journal (persisted_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pump_trade_events_received
  ON collector_pump_trade_events (received_at);
