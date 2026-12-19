-- 2026-12-19 disk incident: six indexes with 0 scans since Postgres
-- start, maintained on every insert/delete of ingestion-hot tables.
-- idx_collector_raw_retry_fair (1.9 GB) is the big one: its partial
-- predicate (retry_exhausted = FALSE AND decode_attempts < 20) matches
-- almost every raw row, and the retry claim no longer orders by
-- (provider_id, last_decode_attempt_at) since the 2026-12-19 two-phase
-- claim (received_at DESC prefilter), so the planner never picks it.
-- The other five serve no live query shape (wallet/time, mint/time and
-- signature lookups all go through other indexes).
-- Dropped concurrently by collector.migrate; do not wrap in a
-- transaction. The statements below are the same drops for operators
-- applying them by hand.
DROP INDEX CONCURRENTLY IF EXISTS idx_collector_raw_retry_fair;
DROP INDEX CONCURRENTLY IF EXISTS collector_transfer_observations_destination_time_idx;
DROP INDEX CONCURRENTLY IF EXISTS paper_strategy_shadow_outcomes_mint_time_idx;
DROP INDEX CONCURRENTLY IF EXISTS collector_transfer_observations_wallet_time_idx;
DROP INDEX CONCURRENTLY IF EXISTS collector_event_sources_signature_idx;
DROP INDEX CONCURRENTLY IF EXISTS paper_decisions_mint_time_idx;
