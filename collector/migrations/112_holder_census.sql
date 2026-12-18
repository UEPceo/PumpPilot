-- Dual-provider holder census for the hot set only (operator decision
-- 2026-12-18): when the top-20 sample accounts for <=75% of supply the
-- related-wallet residual bound blocks by arithmetic alone, so both
-- holder providers enumerate the mint's token accounts
-- (getProgramAccounts, memcmp on mint) and the accounted supply is
-- recorded per provider. Agreement/freshness are judged in the API;
-- anything unproven keeps the top-20 bound, fail-closed.
ALTER TABLE collector_holder_sample_observations
  ADD COLUMN IF NOT EXISTS census_accounted_raw NUMERIC,
  ADD COLUMN IF NOT EXISTS census_account_count INTEGER,
  ADD COLUMN IF NOT EXISTS census_slot BIGINT,
  ADD COLUMN IF NOT EXISTS census_observed_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS census_status TEXT,
  ADD COLUMN IF NOT EXISTS census_reason TEXT;
