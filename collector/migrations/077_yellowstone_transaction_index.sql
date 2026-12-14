-- Persist deterministic transaction order from Yellowstone's
-- SubscribeUpdateTransactionInfo.index. RPC-only observations remain NULL:
-- never infer block position from slot, receipt time or signature ordering.
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS transaction_index BIGINT
  CHECK (transaction_index IS NULL OR transaction_index >= 0);

ALTER TABLE collector_pump_trade_events
  ADD COLUMN IF NOT EXISTS transaction_index BIGINT
  CHECK (transaction_index IS NULL OR transaction_index >= 0);

-- Slot-local replay order: transaction_index is the block position and
-- event_index is the inner TradeEvent ordinal within that transaction.
CREATE INDEX IF NOT EXISTS collector_pump_trade_events_curve_order_idx
  ON collector_pump_trade_events(mint, slot, transaction_index, event_index)
  WHERE transaction_index IS NOT NULL;
