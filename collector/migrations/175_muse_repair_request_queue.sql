-- Durable, idempotent queue for explicitly confirmed Muse repair requests.
CREATE TABLE IF NOT EXISTS collector_muse_repair_requests (
  request_id UUID PRIMARY KEY,
  session_id UUID NOT NULL REFERENCES collector_device_sessions(session_id) ON DELETE CASCADE,
  event_id TEXT NOT NULL CHECK (length(event_id) BETWEEN 1 AND 80),
  severity TEXT NOT NULL CHECK (severity IN ('critical','warning','info','unknown')),
  report JSONB NOT NULL CHECK (jsonb_typeof(report)='object'),
  status TEXT NOT NULL DEFAULT 'queued'
    CHECK (status IN ('queued','claimed','dispatched','completed','failed','cancelled')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  claimed_at TIMESTAMPTZ,
  dispatched_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  last_error_code TEXT,
  CHECK (octet_length(report::text) <= 8192)
);
CREATE INDEX IF NOT EXISTS collector_muse_repair_requests_queue_idx
  ON collector_muse_repair_requests(status,created_at)
  WHERE status='queued';
CREATE INDEX IF NOT EXISTS collector_muse_repair_requests_session_idx
  ON collector_muse_repair_requests(session_id,created_at DESC);

-- A repeated voice confirmation for the same monitor event must not create
-- another active repair task even if the client generated a new request UUID.
CREATE UNIQUE INDEX IF NOT EXISTS collector_muse_repair_requests_active_event_uidx
  ON collector_muse_repair_requests(event_id)
  WHERE status IN ('queued','claimed','dispatched');
