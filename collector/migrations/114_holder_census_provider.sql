-- Census witness provenance: Alchemy free tier answers
-- getProgramAccounts with 429 (verified 2026-12-18), so the census
-- second witness may be solana-public (provider B, free, method
-- budget 40/10s; census is ~1 call per hot cycle). Record which
-- provider actually produced each census row.
ALTER TABLE collector_holder_sample_observations
  ADD COLUMN IF NOT EXISTS census_provider_id TEXT;
