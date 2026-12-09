-- One open PAPER position at a time, and an audited recovery path for risk_limit.
--
-- The account risk snapshot has no mark-to-market, so it goes "partial" with
-- any open position and the Rust decoder drops the account component: no
-- second entry can be evaluated while a first position is open. The real
-- maximum is one open position, not five. Align the stored policy with that
-- reality instead of advertising a cap the loop cannot reach. This is
-- strictly more restrictive: entries beyond the first were already blocked
-- by the partial snapshot.
ALTER TABLE paper_accounts ALTER COLUMN max_open_positions SET DEFAULT 1;

UPDATE paper_accounts SET max_open_positions = 1 WHERE max_open_positions <> 1;

-- The operator risk-review tool records its releases here.
ALTER TABLE paper_integrity_events
  DROP CONSTRAINT IF EXISTS paper_integrity_events_event_type_check;

ALTER TABLE paper_integrity_events
  ADD CONSTRAINT paper_integrity_events_event_type_check
  CHECK (event_type IN (
    'supervisor_freeze',
    'reconciliation_failure',
    'operator_pause',
    'stale_input_freeze_released',
    'operator_unpause',
    'operator_risk_review'
  ));
