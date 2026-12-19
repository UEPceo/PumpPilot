-- Strategy quality shadow window (48h, horizons 300/900) every 30s
-- per account (2026-12-19). Deliberately not partial: a partial
-- predicate the query does not repeat verbatim is unusable (see
-- migration 119). Built concurrently by collector.migrate; do not
-- wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_shadow_outcomes_quality_window
  ON paper_strategy_shadow_outcomes
    (account_id, horizon_seconds, decision_action, observed_at_ms DESC)
  INCLUDE (mint, shadow_return_fraction);
