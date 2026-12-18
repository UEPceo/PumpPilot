-- Census charge (migration 112) records getProgramAccounts in the
-- holder usage meter; widen both method checks or the charge raises
-- CheckViolationError and token-risk refresh dies for dispersed mints.
ALTER TABLE collector_holder_provider_usage
  DROP CONSTRAINT IF EXISTS collector_holder_provider_usage_method;
ALTER TABLE collector_holder_provider_usage
  ADD CONSTRAINT collector_holder_provider_usage_method
  CHECK (method IN ('getTokenLargestAccounts', 'getMultipleAccounts',
                    'getProgramAccounts'));
ALTER TABLE collector_tiebreaker_cu_usage
  DROP CONSTRAINT IF EXISTS collector_tiebreaker_cu_usage_method;
ALTER TABLE collector_tiebreaker_cu_usage
  ADD CONSTRAINT collector_tiebreaker_cu_usage_method
  CHECK (method IN ('getTransaction', 'getSlot',
                    'getTokenLargestAccounts', 'getMultipleAccounts',
                    'getProgramAccounts'));
