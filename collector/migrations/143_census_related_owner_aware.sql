-- Owner-aware holder census (2026-12-22): accounted supply alone
-- must never lower the related-supply bound, because related
-- wallets outside the top-20 hide inside the census total. Each
-- census witness now also sums the creator-related set it
-- enumerated and records that set's digest; only a digest-matched
-- dual census may replace the top-20 residual bound.
ALTER TABLE collector_holder_sample_observations
  ADD COLUMN IF NOT EXISTS census_related_raw NUMERIC
    CHECK (census_related_raw IS NULL OR census_related_raw >= 0),
  ADD COLUMN IF NOT EXISTS census_related_digest TEXT
    CHECK (census_related_digest IS NULL
           OR length(census_related_digest) = 64);
