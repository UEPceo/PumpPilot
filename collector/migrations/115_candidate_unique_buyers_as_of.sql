-- Freshness stamp for paper_candidate_queue.unique_buyers_5m
-- (2026-12-18): the count froze when a mint left the discovery
-- lookback, and the hot router evicted live leases on a stale zero.
-- Candidate discovery now refreshes every awaiting mint and stamps
-- when the 5-minute buyer count was recomputed; the router only
-- treats a zero as proven-dead while this stamp is fresh. NULL
-- (rows written before this migration) means unknown age and never
-- evicts. Metadata-only ADD COLUMN on a small queue table.
ALTER TABLE paper_candidate_queue
  ADD COLUMN IF NOT EXISTS unique_buyers_as_of TIMESTAMPTZ;
