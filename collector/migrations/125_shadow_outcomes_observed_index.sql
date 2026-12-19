-- Derived retention (collector/derived_retention.py) deletes shadow
-- outcomes oldest-first by observed_at_ms; the quality-window index
-- leads with account_id and cannot serve that range.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_shadow_outcomes_observed_ms
  ON paper_strategy_shadow_outcomes (observed_at_ms);
