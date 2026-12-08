-- Distinguish a stale-input entry freeze from a risk or integrity latch.
-- Existing pauses stay integrity so this migration cannot unpause an account.
ALTER TABLE paper_accounts
  ADD COLUMN IF NOT EXISTS entry_freeze_cause TEXT;

ALTER TABLE paper_accounts
  DROP CONSTRAINT IF EXISTS paper_accounts_entry_freeze_cause_check;

ALTER TABLE paper_accounts
  ADD CONSTRAINT paper_accounts_entry_freeze_cause_check
  CHECK (
    entry_freeze_cause IS NULL
    OR entry_freeze_cause IN ('stale_or_missing_inputs', 'risk_limit', 'integrity')
  );

UPDATE paper_accounts
SET entry_freeze_cause = 'integrity'
WHERE paused IS TRUE AND entry_freeze_cause IS NULL;

UPDATE paper_accounts
SET entry_freeze_cause = 'risk_limit'
WHERE paused IS FALSE AND entries_frozen IS TRUE AND entry_freeze_cause IS NULL;

ALTER TABLE paper_integrity_events
  DROP CONSTRAINT IF EXISTS paper_integrity_events_event_type_check;

ALTER TABLE paper_integrity_events
  ADD CONSTRAINT paper_integrity_events_event_type_check
  CHECK (event_type IN (
    'supervisor_freeze',
    'reconciliation_failure',
    'operator_pause',
    'stale_input_freeze_released'
  ));
