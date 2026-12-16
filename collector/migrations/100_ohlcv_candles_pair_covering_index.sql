-- The evidence candles read wants the newest 120 closed 60 s candles of one
-- pair. The mint_time index (token_mint, timeframe_seconds, candle_opened_at
-- DESC) interleaves every pair of the mint and heap-fetches each candidate
-- row for the OHLCV columns; the PK (pair_address, timeframe_seconds,
-- candle_opened_at) bounds the rows but still heap-fetches all 120, payload
-- TOAST included, on a 3.1M-row / 2.5 GB table under IO contention
-- (2026-12-16). This covering index makes the bounded probe index-only.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ohlcv_candles_pair_covering
  ON collector_ohlcv_candles (pair_address, timeframe_seconds, candle_opened_at DESC)
  INCLUDE (token_mint, open_usd, high_usd, low_usd, close_usd, volume_usd,
           fetched_at, provider);
