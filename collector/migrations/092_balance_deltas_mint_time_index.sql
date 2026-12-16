-- First-five-minutes balance-delta window per mint (strategy evidence)
-- filters mint + observed_at range ordered by observed_at; existing indexes
-- lead with actor_wallet or balance_status, so the window scanned deltas.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_balance_deltas_mint_observed
  ON collector_event_balance_deltas (mint, observed_at);
