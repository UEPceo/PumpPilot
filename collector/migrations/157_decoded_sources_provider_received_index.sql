-- Telemetry agreement/feed-health aggregates filter decoded event
-- sources by provider and a 5-minute received_at window. Without a
-- (provider_id, received_at) index that was a seq scan over the whole
-- sources table on every telemetry poll (13.5 s measured in production
-- on 2026-12-25), exceeding the API command timeout and returning 504,
-- which left the Android PAPER balance unsynchronised.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_sources_provider_received
  ON collector_decoded_event_sources (provider_id, received_at DESC);
