-- Raw-first ingestion is write-heavy and the default 20% scale factor
-- allows nearly 1.3M dead tuples on a 6.4M-row table before vacuum starts.
-- Trigger vacuum/analyze earlier without forcing a blocking manual VACUUM.
ALTER TABLE collector_raw_notifications SET (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 50000,
  autovacuum_analyze_scale_factor = 0.01,
  autovacuum_analyze_threshold = 25000,
  toast.autovacuum_vacuum_scale_factor = 0.02,
  toast.autovacuum_vacuum_threshold = 50000
);
