-- Audited LIVE arming path (audit 2026-12-09 §6 F2). Arming was previously
-- possible only by manual SQL against live_execution_controls: no operator,
-- reason, capital or limits were recorded, and cluster silently defaulted
-- to 'mainnet-beta'. This migration:
--   * records every arming state change in live_arming_events (append-only);
--   * removes the silent mainnet-beta cluster default: a control row with
--     no explicitly chosen cluster stores NULL, and arming requires one;
--   * records the arming operator, reason and capital on the control row
--     itself, cleared again on disarm.
-- Nothing here arms anything: every existing row stays mode='disabled',
-- and no executor reads mode='armed' yet. Activation remains a separate
-- explicit operator decision. Migration 064 is reserved for the parallel
-- kill-switch work (audit F1).

-- A cluster nobody explicitly chose is not a choice: existing rows all
-- carry 'mainnet-beta' from the migration 027 default / trigger, never
-- from an operator decision.
ALTER TABLE live_execution_controls ALTER COLUMN cluster DROP DEFAULT;
ALTER TABLE live_execution_controls ALTER COLUMN cluster DROP NOT NULL;
UPDATE live_execution_controls SET cluster = NULL WHERE cluster = 'mainnet-beta';

ALTER TABLE live_execution_controls
  ADD COLUMN IF NOT EXISTS armed_by TEXT,
  ADD COLUMN IF NOT EXISTS armed_reason TEXT,
  ADD COLUMN IF NOT EXISTS capital_sol NUMERIC(38,18);

ALTER TABLE live_execution_controls
  ADD CONSTRAINT live_execution_controls_armed_requires_explicit_cluster
  CHECK (mode <> 'armed' OR cluster IS NOT NULL),
  ADD CONSTRAINT live_execution_controls_armed_records_operator
  CHECK (mode <> 'armed' OR (armed_by IS NOT NULL AND armed_reason IS NOT NULL
         AND capital_sol IS NOT NULL AND capital_sol > 0)),
  ADD CONSTRAINT live_execution_controls_disarmed_clears_arming_state
  CHECK (mode = 'armed' OR (armed_by IS NULL AND armed_reason IS NULL
         AND capital_sol IS NULL AND armed_at IS NULL AND NOT armed_by_user));

-- New paper accounts still get an explicit disabled row, but with no
-- cluster chosen for them.
CREATE OR REPLACE FUNCTION ensure_live_execution_control_row()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO live_execution_controls(account_id,mode,cluster,max_trade_sol,max_daily_loss_sol,max_open_positions)
  VALUES(NEW.account_id,'disabled',NULL,0,0,0)
  ON CONFLICT(account_id) DO NOTHING;
  RETURN NEW;
END;
$$;

-- One append-only audit row per arming state change: who, why, when,
-- on which cluster, with which capital and limits. Disarm is recorded
-- here too, so the full arming history is reconstructible from this
-- table alone.
CREATE TABLE IF NOT EXISTS live_arming_events (
  event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  action TEXT NOT NULL CHECK (action IN ('armed','observe_only','disabled')),
  operator TEXT NOT NULL CHECK (length(operator) BETWEEN 3 AND 80),
  reason TEXT NOT NULL CHECK (length(reason) BETWEEN 8 AND 160
    AND reason NOT LIKE '%' || chr(10) || '%'
    AND reason NOT LIKE '%' || chr(13) || '%'),
  cluster TEXT CHECK (cluster IN ('mainnet-beta','devnet')),
  capital_sol NUMERIC(38,18) CHECK (capital_sol IS NULL OR capital_sol > 0),
  max_trade_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (max_trade_sol >= 0),
  max_daily_loss_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (max_daily_loss_sol >= 0),
  max_open_positions INTEGER NOT NULL DEFAULT 0 CHECK (max_open_positions >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((action = 'armed') = (cluster IS NOT NULL AND capital_sol IS NOT NULL)),
  CHECK ((action = 'observe_only') = (cluster IS NOT NULL AND capital_sol IS NULL))
);
CREATE INDEX IF NOT EXISTS live_arming_events_account_idx
  ON live_arming_events(account_id,created_at DESC);

CREATE OR REPLACE FUNCTION reject_live_arming_event_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'live_arming_events is append-only';
END;
$$;

DROP TRIGGER IF EXISTS live_arming_events_append_only ON live_arming_events;
CREATE TRIGGER live_arming_events_append_only
BEFORE UPDATE OR DELETE ON live_arming_events
FOR EACH ROW EXECUTE FUNCTION reject_live_arming_event_mutation();
