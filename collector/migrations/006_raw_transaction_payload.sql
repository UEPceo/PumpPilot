ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS raw_transaction JSONB;
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS transaction_fetched_at TIMESTAMPTZ;
