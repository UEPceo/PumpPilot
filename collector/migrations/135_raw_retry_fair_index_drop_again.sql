-- Migration 124 dropped idx_collector_raw_retry_fair (0 scans, ~1.9 GB
-- maintained on every raw insert/delete), but deployment/
-- apply_vps_update.sh still required the index to exist and be valid,
-- so it was recreated by hand during the 2026-12-20 deploy (846 MB,
-- still 0 scans). The deploy script no longer requires it; drop it
-- again. Dropped concurrently by collector.migrate; do not wrap in a
-- transaction.
DROP INDEX CONCURRENTLY IF EXISTS idx_collector_raw_retry_fair;
