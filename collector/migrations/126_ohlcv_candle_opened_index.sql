-- Derived retention deletes OHLCV candles oldest-first by
-- candle_opened_at; existing indexes lead with pair/mint.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ohlcv_candles_candle_opened
  ON collector_ohlcv_candles (candle_opened_at);
