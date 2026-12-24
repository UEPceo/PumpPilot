-- Batch 20 (2026-12-24): sticky-pair fallback reads the last
-- polled pair with candles by mint; without this index that was
-- a seq scan on collector_ohlcv_poll_state per envelope/claim.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ohlcv_poll_state_mint_polled
  ON collector_ohlcv_poll_state (token_mint, last_polled_at DESC NULLS LAST)
  WHERE candle_count > 0;
