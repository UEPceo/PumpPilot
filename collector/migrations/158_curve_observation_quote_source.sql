-- Batch 57: quote-poll curve observations.
-- The batch-55 trade-derived observation always carries real
-- TradeEvent aggregates (buys/sells/event counts and a signature).
-- The batch-57 second source derives an observation from the
-- curve-quote producer's latest dual-quorum poll of the bonding
-- curve account: it sustains reserves/price/liquidity honestly but
-- knows nothing about trade counts, so those fields must be able
-- to stay NULL (unknown) instead of a fabricated 0, and there is
-- no trade signature to record. Dropping the NOT NULL constraints
-- keeps one row per mint with typed provenance (source /
-- state_as_of say which derivation produced the row).
ALTER TABLE collector_curve_market_observations
  ALTER COLUMN buys_5m DROP NOT NULL,
  ALTER COLUMN sells_5m DROP NOT NULL,
  ALTER COLUMN event_count_1h DROP NOT NULL,
  ALTER COLUMN last_signature DROP NOT NULL;
