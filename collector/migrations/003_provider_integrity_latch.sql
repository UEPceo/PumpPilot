-- Integrity latches are fail-closed and cannot be cleared by a later heartbeat alone.
ALTER TABLE collector_feeds
  ADD COLUMN IF NOT EXISTS connected BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE collector_feeds
  ADD COLUMN IF NOT EXISTS integrity_blocked BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS collector_integrity_alerts (
  id BIGSERIAL PRIMARY KEY,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  alert_type TEXT NOT NULL CHECK (alert_type IN ('provider_slot_regression','manual_integrity_hold')),
  observed_slot BIGINT NOT NULL,
  expected_min_slot BIGINT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at TIMESTAMPTZ,
  evidence_reference TEXT
);
CREATE INDEX IF NOT EXISTS collector_integrity_unresolved_idx
  ON collector_integrity_alerts(provider_id,created_at)
  WHERE resolved_at IS NULL;
