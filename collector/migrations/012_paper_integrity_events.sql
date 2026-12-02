CREATE TABLE IF NOT EXISTS paper_integrity_events (
  event_id BIGSERIAL PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  event_type TEXT NOT NULL CHECK (event_type IN ('supervisor_freeze','reconciliation_failure','operator_pause')),
  reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 160),
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS paper_integrity_events_account_time_idx
  ON paper_integrity_events(account_id, occurred_at DESC);
