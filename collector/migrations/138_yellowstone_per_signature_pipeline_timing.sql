-- Per-notification monotonic durations for signature-level Collector tracing.
-- Durations are process-local unless boot ID and time namespace prove a shared
-- Linux CLOCK_MONOTONIC domain; UTC wall timestamps are never cross-subtracted.
-- Nullable metadata-only columns avoid a table scan on the high-volume raw table.
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS yellowstone_raw_persist_batch_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_raw_persist_batch_size INTEGER,
  ADD COLUMN IF NOT EXISTS yellowstone_slot_offset BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_stream_received_monotonic_ns BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_host_boot_id TEXT,
  ADD COLUMN IF NOT EXISTS yellowstone_time_namespace_id TEXT,
  ADD COLUMN IF NOT EXISTS yellowstone_queue_dispatch_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_queue_wait_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_semaphore_wait_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_pre_hydration_setup_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_hydration_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_persist_us BIGINT,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_started_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS yellowstone_decode_completed_at TIMESTAMPTZ;
