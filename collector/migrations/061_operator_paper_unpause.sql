-- Audited operator unpause of a PAPER integrity latch. This does not arm live trading.
ALTER TABLE paper_integrity_events
  DROP CONSTRAINT IF EXISTS paper_integrity_events_event_type_check;

ALTER TABLE paper_integrity_events
  ADD CONSTRAINT paper_integrity_events_event_type_check
  CHECK (event_type IN (
    'supervisor_freeze',
    'reconciliation_failure',
    'operator_pause',
    'stale_input_freeze_released',
    'operator_unpause'
  ));
