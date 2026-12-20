-- Derived retention windows (snapshots 48 h, candles 14 d) are shorter
-- than the shadow/candidate rows that point at them, so plain FKs made
-- pruning fail with violations once the FK checks were indexed
-- (2026-12-20). These are nullable provenance pointers: the label
-- values live on the shadow row itself, and a pointer to a pruned
-- snapshot or candle carries no evidence. ON DELETE SET NULL lets
-- each table keep its own window. Added NOT VALID so the exclusive
-- lock is brief; 134 validates without blocking writes.
ALTER TABLE paper_strategy_shadow_outcomes
  DROP CONSTRAINT paper_strategy_shadow_outcomes_entry_snapshot_id_fkey,
  ADD CONSTRAINT paper_strategy_shadow_outcomes_entry_snapshot_id_fkey
    FOREIGN KEY (entry_snapshot_id)
    REFERENCES collector_market_snapshots (snapshot_id)
    ON DELETE SET NULL NOT VALID,
  DROP CONSTRAINT paper_strategy_shadow_outcomes_exit_snapshot_id_fkey,
  ADD CONSTRAINT paper_strategy_shadow_outcomes_exit_snapshot_id_fkey
    FOREIGN KEY (exit_snapshot_id)
    REFERENCES collector_market_snapshots (snapshot_id)
    ON DELETE SET NULL NOT VALID,
  DROP CONSTRAINT paper_strategy_shadow_outcomes_entry_candle_fkey,
  ADD CONSTRAINT paper_strategy_shadow_outcomes_entry_candle_fkey
    FOREIGN KEY (pair_address, candle_timeframe_seconds, entry_candle_opened_at)
    REFERENCES collector_ohlcv_candles
      (pair_address, timeframe_seconds, candle_opened_at)
    ON DELETE SET NULL NOT VALID,
  DROP CONSTRAINT paper_strategy_shadow_outcomes_exit_candle_fkey,
  ADD CONSTRAINT paper_strategy_shadow_outcomes_exit_candle_fkey
    FOREIGN KEY (pair_address, candle_timeframe_seconds, exit_candle_opened_at)
    REFERENCES collector_ohlcv_candles
      (pair_address, timeframe_seconds, candle_opened_at)
    ON DELETE SET NULL NOT VALID;
ALTER TABLE paper_candidate_queue
  DROP CONSTRAINT paper_candidate_queue_latest_market_snapshot_id_fkey,
  ADD CONSTRAINT paper_candidate_queue_latest_market_snapshot_id_fkey
    FOREIGN KEY (latest_market_snapshot_id)
    REFERENCES collector_market_snapshots (snapshot_id)
    ON DELETE SET NULL NOT VALID;
