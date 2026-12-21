-- Build the latest-per-mint journal index online: the append-only journal can
-- be large and is continuously written by the PAPER runtime.
CREATE INDEX CONCURRENTLY IF NOT EXISTS collector_runtime_trade_event_journal_mint_latest_idx
  ON collector_runtime_trade_event_journal
    (runtime_id,(event_payload->>'mint'),slot DESC,transaction_index DESC,event_index DESC);
