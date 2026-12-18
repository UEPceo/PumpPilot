-- Slot-coverage fallback witness charges getBlock in the holders usage
-- meter (and, for Alchemy, the shared tiebreaker CU meter); widen both
-- method checks or the charge raises CheckViolationError and the
-- fallback never fires (observed in production 2026-12-18).
ALTER TABLE collector_holder_provider_usage
  DROP CONSTRAINT IF EXISTS collector_holder_provider_usage_method;
ALTER TABLE collector_holder_provider_usage
  ADD CONSTRAINT collector_holder_provider_usage_method
  CHECK (method IN ('getTokenLargestAccounts', 'getMultipleAccounts',
                    'getProgramAccounts', 'getBlock'));
ALTER TABLE collector_tiebreaker_cu_usage
  DROP CONSTRAINT IF EXISTS collector_tiebreaker_cu_usage_method;
ALTER TABLE collector_tiebreaker_cu_usage
  ADD CONSTRAINT collector_tiebreaker_cu_usage_method
  CHECK (method IN ('getTransaction', 'getSlot',
                    'getTokenLargestAccounts', 'getMultipleAccounts',
                    'getProgramAccounts', 'getBlock'));
