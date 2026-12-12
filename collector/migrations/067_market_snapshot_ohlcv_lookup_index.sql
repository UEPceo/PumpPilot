-- Supports the repeated per-mint latest-pair lookup in the OHLCV scheduler.
-- The partial covering index matches the hot predicate and window ordering.
-- Build concurrently because market snapshots are a continuously written table.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_market_snapshots_ohlcv_lookup
  ON collector_market_snapshots (token_mint, pair_address, observed_at DESC)
  INCLUDE (liquidity_usd, price_usd)
  WHERE target_is_base = TRUE AND price_usd > 0 AND liquidity_usd > 0;
