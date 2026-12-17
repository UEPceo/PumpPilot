-- Persistent monthly budget meter for the external dual holder
-- providers (Alchemy C + Helius D, operator decision 2026-12-17).
-- One row per UTC day, provider and method; units are Alchemy CU for
-- provider C and Helius credits for provider D. The charge is recorded
-- before the calls, so attempted usage is what the monthly caps in
-- collector/holder_samples.py enforce across restarts. Provider
-- dashboards remain the authoritative meters. No secrets here.
CREATE TABLE IF NOT EXISTS collector_holder_provider_usage (
  usage_day DATE NOT NULL,
  provider_id TEXT NOT NULL,
  method TEXT NOT NULL,
  units_spent BIGINT NOT NULL DEFAULT 0,
  call_count BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (usage_day, provider_id, method),
  CONSTRAINT collector_holder_provider_usage_method
    CHECK (method IN ('getTokenLargestAccounts', 'getMultipleAccounts')),
  CONSTRAINT collector_holder_provider_usage_units_non_negative
    CHECK (units_spent >= 0),
  CONSTRAINT collector_holder_provider_usage_call_count_non_negative
    CHECK (call_count >= 0)
);

-- Alchemy holder samples also charge the shared provider-C CU meter
-- (collector/tiebreaker_cu_usage.py) so holder spend cannot hide from
-- the tiebreaker budget; widen its method check accordingly.
ALTER TABLE collector_tiebreaker_cu_usage
  DROP CONSTRAINT IF EXISTS collector_tiebreaker_cu_usage_method;
ALTER TABLE collector_tiebreaker_cu_usage
  ADD CONSTRAINT collector_tiebreaker_cu_usage_method
  CHECK (method IN ('getTransaction', 'getSlot',
                    'getTokenLargestAccounts', 'getMultipleAccounts'));
