-- Extend the append-only local execution journal for the cross-leg
-- stateful trace emitted only after both localnet legs are finalized/reconciled.
ALTER TABLE paper_local_execution_events
  DROP CONSTRAINT IF EXISTS paper_local_execution_events_event_type_check;

ALTER TABLE paper_local_execution_events
  ADD CONSTRAINT paper_local_execution_events_event_type_check
  CHECK (event_type IN (
    'execution_reserved',
    'transaction_signed',
    'simulation_passed',
    'broadcast_attempted',
    'broadcast_accepted',
    'provider_finalized',
    'account_deltas_reconciled',
    'stateful_round_trip_reconciled',
    'execution_failed',
    'recovery_observed'
  ));
