-- Permit the exact Pump buy_exact_quote_in_v2 amount as a distinct,
-- instruction-provenance attribution status. This is not a wallet balance delta.
ALTER TABLE collector_capital_flow_events
  DROP CONSTRAINT IF EXISTS collector_capital_flow_events_attribution_status_check;

ALTER TABLE collector_capital_flow_events
  ADD CONSTRAINT collector_capital_flow_events_attribution_status_check
  CHECK (attribution_status IN (
    'single_swap_quote_reconciled',
    'single_swap_instruction_quote_exact',
    'ambiguous_transaction_quote',
    'missing_quote',
    'unreconciled_token_delta',
    'provider_disagreement',
    'unsupported_quote_asset'
  ));
