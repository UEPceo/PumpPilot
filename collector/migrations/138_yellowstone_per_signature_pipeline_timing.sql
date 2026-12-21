-- Per-notification monotonic durations for signature-level Collector tracing.
-- Durations are measured inside one Collector process; timestamps are UTC wall time
-- and are never subtracted from another host's monotonic clock.
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS yellowstone_raw_persist_batch_us BIGINT
    CHECK (yellowstone_raw_persist_batch_us IS NULL OR yellowstone_raw_persist_batch_us >= 0),
  ADD COLUMN IF NOT EXISTS yellowstone_raw_persist_batch_size INTEGER
    CHECK (yellowstone_raw_persist_batch_size IS NULL OR yellowstone_raw_persist_batch_size > 0),
  ADD COLUMN IF NOT EXISTS yellowstone_queue_dispatch_us BIGINT
    CHECK (yellowstone_queue_dispatch_us IS NULL OR yellowstone_queue_dispatch_us >= 0),
  ADD COLUMN IF NOT EXISTS yellowstone_queue_wait_us BIGINT
    CHECK (yellowstone_queue_wait_us IS NULL OR yellowstone_queue_wait_us >= 0),
  ADD COLUMN IF NOT EXISTS yellowstone_decode_semaphore_wait_us BIGINT
    CHECK (yellowstone_decode_semaphore_wait_us IS NULL OR yellowstone_decode_semaphore_wait_us >= 0),
  ADD COLUMN IF NOT EXISTS yellowstone_hydration_us BIGINT
    CHECK (yellowstone_hydration_us IS NULL OR yellowstone_hydration_us >= 0),
  ADD COLUMN IF NOT EXISTS yellowstone_decode_persist_us BIGINT
    CHECK (yellowstone_decode_persist_us IS NULL OR yellowstone_decode_persist_us >= 0),
  ADD COLUMN IF NOT EXISTS yellowstone_decode_started_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_completed_at TIMESTAMPTZ;
