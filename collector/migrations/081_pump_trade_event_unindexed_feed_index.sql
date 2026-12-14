-- Quickly detect recent events whose Yellowstone transaction order is unavailable.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pump_trade_events_unindexed_feed
  ON collector_pump_trade_events(provider_id,slot,received_at)
  WHERE transaction_index IS NULL AND fee_recipient IS NOT NULL;
