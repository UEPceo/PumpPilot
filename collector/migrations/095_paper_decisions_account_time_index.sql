-- Per-account decision history reads (daemon/API) had only the pkey and
-- (mint, observed_at): any account-scoped newest-first read seq-scanned
-- paper_decisions (387k rows / 666 MB on the VPS, 2026-12-16; a trivial
-- ORDER BY created_at DESC LIMIT 1 took 6.1 s under load).
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_paper_decisions_account_observed
  ON paper_decisions (account_id, observed_at DESC);
