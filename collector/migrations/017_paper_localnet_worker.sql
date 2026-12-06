-- Durable, idempotent queue for opt-in localnet PAPER round trips.
-- This queue can only invoke the loopback local validator runner; it is not a LIVE execution queue.
CREATE TABLE IF NOT EXISTS paper_localnet_worker_jobs (
  job_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  decision_id UUID NOT NULL UNIQUE REFERENCES paper_decisions(decision_id),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  mint TEXT NOT NULL,
  round_trip_id TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'queued'
    CHECK (status IN ('queued','running','succeeded','failed')),
  attempt_count SMALLINT NOT NULL DEFAULT 0 CHECK (attempt_count BETWEEN 0 AND 1),
  result JSONB,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS paper_localnet_worker_jobs_queue_idx
  ON paper_localnet_worker_jobs(status, created_at)
  WHERE status='queued';
CREATE UNIQUE INDEX IF NOT EXISTS paper_localnet_worker_jobs_active_mint_idx
  ON paper_localnet_worker_jobs(account_id, mint)
  WHERE status IN ('queued','running');
