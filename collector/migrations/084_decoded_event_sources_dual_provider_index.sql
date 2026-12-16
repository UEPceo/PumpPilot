-- Learning-calibration counts probe collector_decoded_event_sources once per
-- configured provider for each decoded event, matching the full event key
-- (signature, event_index, program_id, slot) plus, for graph edges, mint,
-- actor_wallet, relation and instruction_name. The signature index from
-- migration 009 stops at program_id, so every probe fetched the heap for
-- slot/provider and the count could not finish inside its 3 s budget
-- (2026-12-16: first count alone 19.3 s, ready could never become true).
-- This covering index serves both probes index-only.
-- Built concurrently by collector.migrate; do not wrap this file in a
-- transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_event_sources_dual_provider
  ON collector_decoded_event_sources
     (signature, event_index, program_id, slot, provider_id)
  INCLUDE (mint, actor_wallet, relation, instruction_name);
