-- Strategy-input evidence probes collector_decoded_events by
-- (signature, event_index) once per wallet-graph evidence row; no index
-- served that lookup, so the graph component scanned decoded history per
-- evidence row and the per-mint envelope blew its 15 s budget
-- (2026-12-16: candidate prefetch 77 s for 20 mints, no entry authorized).
-- Covering shape lets the dual-provider join run index-only with 084.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_events_signature_event
  ON collector_decoded_events (signature, event_index)
  INCLUDE (program_id, slot, mint, actor_wallet, relation, instruction_name);
