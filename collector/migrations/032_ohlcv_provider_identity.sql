-- Preserve explicit provider identity while allowing future independent OHLCV adapters.
-- Provider IDs are internal labels, not claims that two sources are independent.
ALTER TABLE collector_ohlcv_candles
  DROP CONSTRAINT IF EXISTS collector_ohlcv_candles_provider_check;
ALTER TABLE collector_ohlcv_candles
  ADD CONSTRAINT collector_ohlcv_candles_provider_check
  CHECK (provider ~ '^[a-z0-9][a-z0-9._-]{0,63}$');
