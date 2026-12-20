-- See 128: FK-check index for OHLCV candle retention deletes.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_shadow_outcomes_entry_candle
  ON paper_strategy_shadow_outcomes
     (pair_address, candle_timeframe_seconds, entry_candle_opened_at)
  WHERE entry_candle_opened_at IS NOT NULL;
