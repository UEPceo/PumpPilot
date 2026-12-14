-- Large append-only event table: build online without blocking collector writes.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pump_trade_events_confirmed_feed
  ON collector_pump_trade_events(provider_id,slot,transaction_index,event_index,signature)
  WHERE transaction_index IS NOT NULL AND fee_recipient IS NOT NULL;
