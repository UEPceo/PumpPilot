-- Per-notification monotonic durations for signature-level Collector tracing.
-- Durations are measured inside one Collector process; timestamps are UTC wall time
-- and are never subtracted from another host's monotonic clock.
-- Nullable metadata-only columns avoid a table scan on the high-volume raw table.
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS yellowstone_raw_persist_batch_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_raw_persist_batch_size INTEGER,
  ADD COLUMN IF NOT EXISTS yellowstone_slot_offset BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_queue_dispatch_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_queue_wait_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_semaphore_wait_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_pre_hydration_setup_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_hydration_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_persist_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_started_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_completed_at TIMESTAMPTZ;
