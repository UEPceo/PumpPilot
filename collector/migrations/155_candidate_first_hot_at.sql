-- Batch 52: immutable first-hot-promotion stamp for the PAPER
-- candidate queue. hot_since_at is a lease stamp: it is refreshed
-- when a lease is renewed and cleared on demotion, so the
-- observation -> first hot promotion latency was not measurable
-- from persisted data (2026-12-27 detection-latency measurement).
-- first_hot_at is stamped once by the hot router at promotion
-- (COALESCE: never overwritten by later promotions or lease
-- renewals, never cleared on demotion) so that stage is measurable
-- from deployment on. Existing rows stay NULL: their first
-- promotion predates the stamp and is not reconstructed.
ALTER TABLE paper_candidate_queue
  ADD COLUMN IF NOT EXISTS first_hot_at TIMESTAMPTZ;
