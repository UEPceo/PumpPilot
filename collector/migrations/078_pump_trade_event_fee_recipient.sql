-- Preserve the full stable TradeEvent core required by the Rust decoder.
-- Existing observations remain NULL because their missing value cannot be
-- reconstructed from the reduced legacy row; the confirmed feed excludes them.
ALTER TABLE collector_pump_trade_events
  ADD COLUMN IF NOT EXISTS fee_recipient TEXT;

CREATE INDEX IF NOT EXISTS collector_pump_trade_events_fee_recipient_idx
  ON collector_pump_trade_events(fee_recipient)
  WHERE fee_recipient IS NOT NULL;
