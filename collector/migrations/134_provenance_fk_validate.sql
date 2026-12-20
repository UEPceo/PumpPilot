-- Validate the NOT VALID provenance FKs from 133. VALIDATE takes only
-- SHARE UPDATE EXCLUSIVE, so ingestion and labeling keep writing while
-- the existing rows are checked. Long-running: listed in
-- collector.migrate LONG_RUNNING_MIGRATIONS.
ALTER TABLE paper_strategy_shadow_outcomes
  VALIDATE CONSTRAINT paper_strategy_shadow_outcomes_entry_snapshot_id_fkey;
ALTER TABLE paper_strategy_shadow_outcomes
  VALIDATE CONSTRAINT paper_strategy_shadow_outcomes_exit_snapshot_id_fkey;
ALTER TABLE paper_strategy_shadow_outcomes
  VALIDATE CONSTRAINT paper_strategy_shadow_outcomes_entry_candle_fkey;
ALTER TABLE paper_strategy_shadow_outcomes
  VALIDATE CONSTRAINT paper_strategy_shadow_outcomes_exit_candle_fkey;
ALTER TABLE paper_candidate_queue
  VALIDATE CONSTRAINT paper_candidate_queue_latest_market_snapshot_id_fkey;
