-- Learning-calibration counts scan collector_decoded_events newest-first
-- inside the calibration window and need the event key for the dual-provider
-- probes. Migration 059 indexed observed_at alone, so the scan fetched the
-- heap for every candidate event. This covering replacement shape lets the
-- capped count run index-only; the 059 index stays for other readers.
-- Built concurrently by collector.migrate; do not wrap this file in a
-- transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_events_observed_covering
  ON collector_decoded_events (observed_at DESC)
  INCLUDE (signature, event_index, program_id, slot, mint, actor_wallet,
           relation, instruction_name);
