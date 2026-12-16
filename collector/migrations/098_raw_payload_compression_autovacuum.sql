-- Raw-table write-amplification follow-up (2026-12-16 IO incident).
--
-- 1. TOAST compression: raw_payload/raw_transaction JSONB compresses far
--    better (and faster) with lz4 than the default pglz. SET COMPRESSION
--    only affects values written after this migration; existing rows keep
--    their storage until rewritten, which retention deletes within days.
--    Guarded: builds without lz4 support keep pglz instead of failing the
--    deploy (compression is an optimisation, not a correctness gate).
-- 2. Autovacuum ANALYZE cadence: migration 074 set analyze scale factor
--    0.01 / threshold 25k, so on a 4M-row table receiving ~4,700 rows/min
--    ANALYZE ran every ~9 minutes and took 17.6 s of disk reads during the
--    incident, competing with PAPER evidence. Status distribution changes
--    slowly; 0.02 / 50k halves that cost. Vacuum settings from 074 are
--    unchanged: dead-tuple reclamation still needs to track deletes.
DO $$
BEGIN
  BEGIN
    ALTER TABLE collector_raw_notifications
      ALTER COLUMN raw_payload SET COMPRESSION lz4;
    ALTER TABLE collector_raw_notifications
      ALTER COLUMN raw_transaction SET COMPRESSION lz4;
  EXCEPTION WHEN feature_not_supported OR invalid_parameter_value THEN
    RAISE NOTICE 'lz4 compression unavailable; keeping default TOAST compression';
  END;
END $$;
ALTER TABLE collector_raw_notifications SET (
  autovacuum_analyze_scale_factor = 0.02,
  autovacuum_analyze_threshold = 50000
);
