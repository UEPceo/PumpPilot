-- 2026-12-19 PG saturation audit: both indexes had 0 scans since
-- Postgres start while being maintained on every insert.
-- collector_ohlcv_candles_pair_time_idx duplicates the PK prefix and
-- the covering index 100; paper_strategy_observations_account_time_idx
-- is superseded by observed-ms/bootstrap indexes (119/120).
-- Dropped concurrently by collector.migrate; do not wrap in a transaction.
DROP INDEX CONCURRENTLY IF EXISTS collector_ohlcv_candles_pair_time_idx;
DROP INDEX CONCURRENTLY IF EXISTS paper_strategy_observations_account_time_idx;
