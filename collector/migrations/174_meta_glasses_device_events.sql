-- Durable operational event outbox for paired devices.
-- Cursor allocation is serialized by a singleton row lock held until commit;
-- PostgreSQL sequences alone do not provide commit-order replay semantics.
CREATE TABLE IF NOT EXISTS collector_device_event_cursor (
  singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  last_cursor BIGINT NOT NULL DEFAULT 0 CHECK (last_cursor >= 0)
);
INSERT INTO collector_device_event_cursor(singleton,last_cursor)
VALUES(TRUE,0) ON CONFLICT(singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS collector_device_events (
  event_id UUID PRIMARY KEY,
  cursor BIGINT NOT NULL UNIQUE CHECK (cursor > 0),
  event_type TEXT NOT NULL CHECK (event_type IN (
    'monitor.alert.opened','monitor.alert.escalated','monitor.alert.recovered'
  )),
  severity TEXT NOT NULL CHECK (severity IN ('critical','warning','info')),
  occurred_at TIMESTAMPTZ NOT NULL,
  source TEXT NOT NULL CHECK (source='monitor'),
  title TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 120),
  summary TEXT NOT NULL CHECK (length(summary) BETWEEN 1 AND 800),
  entity JSONB,
  dedupe_key TEXT NOT NULL CHECK (length(dedupe_key) BETWEEN 1 AND 192),
  requires_ack BOOLEAN NOT NULL,
  expires_at TIMESTAMPTZ,
  alert_id TEXT NOT NULL CHECK (length(alert_id) BETWEEN 1 AND 64),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(dedupe_key,event_type),
  CHECK (expires_at IS NULL OR expires_at > occurred_at),
  CHECK (entity IS NULL OR jsonb_typeof(entity)='object')
);
CREATE TABLE IF NOT EXISTS collector_device_event_acks (
  event_id UUID NOT NULL REFERENCES collector_device_events(event_id) ON DELETE CASCADE,
  session_id UUID NOT NULL REFERENCES collector_device_sessions(session_id) ON DELETE CASCADE,
  acknowledged_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(event_id,session_id)
);
CREATE INDEX IF NOT EXISTS collector_device_event_acks_session_idx
  ON collector_device_event_acks(session_id,event_id);

-- Replay protection for the host monitor's signed event-publish endpoint.
CREATE TABLE IF NOT EXISTS collector_monitor_event_nonces (
  nonce TEXT PRIMARY KEY CHECK (length(nonce) BETWEEN 16 AND 128),
  used_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS collector_monitor_event_nonces_used_idx
  ON collector_monitor_event_nonces(used_at);
