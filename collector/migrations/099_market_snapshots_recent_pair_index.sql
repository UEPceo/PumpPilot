-- Best-pair selection for the evidence candles section reads only the last
-- 30 minutes of snapshots for one mint, but the existing indexes force a
-- scan of the mint's whole snapshot history: 067 is (token_mint, pair_address,
-- observed_at DESC), so DISTINCT ON (pair_address) walks every row of the
-- mint (no skip scan in PG16), and token_time has no covering columns, so
-- each row heap-fetches. On the VPS (2026-12-16) candles dominated the
-- evidence envelope at 4,440 ms of 4,509 ms total, and most mints blew the
-- 15 s client budget under contention. This partial covering index matches
-- the hot predicate exactly and lets the 30-minute range scan run index-only.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_market_snapshots_recent_pair
  ON collector_market_snapshots (token_mint, observed_at DESC)
  INCLUDE (pair_address, liquidity_usd)
  WHERE target_is_base = TRUE AND price_usd > 0 AND liquidity_usd > 0;
