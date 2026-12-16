-- Latest holder-sample observation per configured provider for one mint;
-- same shape and reason as migration 090.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_holder_sample_mint_provider_latest
  ON collector_holder_sample_observations (mint, provider_id, observed_at DESC);
