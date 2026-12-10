-- LIVE kill switch (audit F1). The global kill switch is a single row,
-- engaged by default: nothing can execute on Mainnet until an operator
-- explicitly releases it with a reason, and engaging it immediately stops
-- any further signing or broadcast (the executor re-reads the gate before
-- each step). Arming state itself lives in live_execution_controls
-- (migration 027); the arming audit trail is live_arming_events
-- (migration 065). This migration only adds the kill switch and its own
-- append-only audit trail for engage/release actions. Migration 064 is
-- the calibration risk limits and 065 the arming audit (parallel fronts);
-- 066 is the next free number.
CREATE TABLE IF NOT EXISTS live_kill_switch (
  switch_id INTEGER PRIMARY KEY CHECK (switch_id = 1),
  engaged BOOLEAN NOT NULL DEFAULT TRUE,
  reason TEXT NOT NULL DEFAULT 'default_engaged_fail_closed'
    CHECK (length(reason) BETWEEN 1 AND 280),
  engaged_by TEXT NOT NULL DEFAULT 'system'
    CHECK (length(engaged_by) BETWEEN 1 AND 128),
  engaged_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  released_by TEXT CHECK (released_by IS NULL OR length(released_by) BETWEEN 1 AND 128),
  released_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((engaged AND released_at IS NULL) OR (NOT engaged AND released_at IS NOT NULL))
);

INSERT INTO live_kill_switch(switch_id, engaged, reason, engaged_by)
VALUES (1, TRUE, 'default_engaged_fail_closed', 'system')
ON CONFLICT (switch_id) DO NOTHING;

-- One append-only row per kill-switch engage/release: who, why, when.
-- Engaging also disarms armed accounts; those disarms are recorded in
-- live_arming_events (migration 065), not here, so the arming audit stays
-- the single source for arming state.
CREATE TABLE IF NOT EXISTS live_kill_switch_events (
  event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  action TEXT NOT NULL CHECK (action IN ('engaged', 'released')),
  operator TEXT NOT NULL CHECK (length(operator) BETWEEN 3 AND 80),
  reason TEXT NOT NULL CHECK (length(reason) BETWEEN 8 AND 160
    AND reason NOT LIKE '%' || chr(10) || '%'
    AND reason NOT LIKE '%' || chr(13) || '%'),
  disarmed_accounts INTEGER NOT NULL DEFAULT 0 CHECK (disarmed_accounts >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS live_kill_switch_events_created_idx
  ON live_kill_switch_events(created_at DESC);

CREATE OR REPLACE FUNCTION reject_live_kill_switch_event_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'live_kill_switch_events_is_append_only'; END;
$$;
DROP TRIGGER IF EXISTS live_kill_switch_events_immutable ON live_kill_switch_events;
CREATE TRIGGER live_kill_switch_events_immutable
BEFORE UPDATE OR DELETE ON live_kill_switch_events
FOR EACH ROW EXECUTE FUNCTION reject_live_kill_switch_event_mutation();
