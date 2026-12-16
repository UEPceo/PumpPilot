-- Latest authority observation per configured provider for one mint:
-- (mint, observed_at) forced scanning/sorting every observation of the mint
-- to keep two rows. (mint, provider_id, observed_at DESC) serves each
-- provider's latest row with a bounded lateral probe.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_mint_authority_mint_provider_latest
  ON collector_mint_authority_observations (mint, provider_id, observed_at DESC);
