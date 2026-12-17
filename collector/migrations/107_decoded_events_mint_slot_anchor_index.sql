-- Launch-repair anchor probe (2026-12-17): the repair loop's
-- candidate query laterally fetches each mint's earliest decoded
-- event (ORDER BY slot ASC, event_index ASC LIMIT 1). The existing
-- mint index is (mint, observed_at DESC), so the probe scanned and
-- sorted every event of the mint; under production IO pressure that
-- query shares the pool's 10 s command timeout with the paging work
-- and can starve the cycle. This index makes the anchor an
-- index-only first-row read. Built concurrently by collector.migrate;
-- do not wrap this file in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_events_mint_slot_anchor
  ON collector_decoded_events (mint, slot, event_index)
  INCLUDE (signature);
