-- Preserve the latest provider-reported slot separately from the monotonic high-water mark.
ALTER TABLE collector_provider_checkpoints
  ADD COLUMN IF NOT EXISTS last_observed_slot BIGINT;
