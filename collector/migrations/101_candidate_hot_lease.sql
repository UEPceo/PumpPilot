-- Hot-set lease for the PAPER candidate queue (2026-12-17 simultaneous
-- freshness audit). The authority/token-risk refresh sustains ~2 mints/min
-- and the adapter needs authority evidence <=120 s old, so only
-- 2/min x 120 s = 4 mints can hold simultaneously fresh evidence.
-- collector.candidate_discovery caps awaiting_engine_input at that hot set
-- and stamps hot_since_at on promotion; members keep their slot for the
-- 5-minute lease instead of being re-ranked by score every discovery
-- cycle. The per-cycle upsert overwrites candidate_state but never this
-- column, which is what makes the lease survive across cycles. NULL means
-- not currently hot (never promoted, demoted, or lease cleared).
ALTER TABLE paper_candidate_queue
  ADD COLUMN IF NOT EXISTS hot_since_at TIMESTAMPTZ;
