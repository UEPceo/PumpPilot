-- LIVE kill switch (audit F1) and audited arming trail (audit F2).
-- The kill switch is a single global row, engaged by default: nothing can
-- execute on Mainnet until an operator explicitly releases it with a reason.
-- Arming state itself lives in live_execution_controls (migration 027); this
-- migration only adds the kill switch and the append-only audit trail that
-- records every arming, limit, kill-switch and gate decision.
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

CREATE TABLE IF NOT EXISTS live_execution_audit (
  audit_id BIGSERIAL PRIMARY KEY,
  account_id UUID REFERENCES paper_accounts(account_id),
  actor TEXT NOT NULL CHECK (length(actor) BETWEEN 1 AND 128),
  action TEXT NOT NULL CHECK (action IN (
    'limits_set', 'armed', 'disarmed',
    'kill_switch_engaged', 'kill_switch_released',
    'execution_allowed', 'execution_denied'
  )),
  reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 280),
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS live_execution_audit_account_idx
  ON live_execution_audit(account_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS live_execution_audit_action_idx
  ON live_execution_audit(action, recorded_at DESC);

CREATE OR REPLACE FUNCTION reject_live_execution_audit_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'live_execution_audit_is_append_only'; END;
$$;
DROP TRIGGER IF EXISTS live_execution_audit_immutable ON live_execution_audit;
CREATE TRIGGER live_execution_audit_immutable
BEFORE UPDATE OR DELETE ON live_execution_audit
FOR EACH ROW EXECUTE FUNCTION reject_live_execution_audit_mutation();
