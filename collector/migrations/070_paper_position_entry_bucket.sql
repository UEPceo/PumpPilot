-- Persist the entry learner bucket (regime + setup) on paper positions (D7).
-- The ledger already validates evidence.adaptive_edge {regime, setup} at entry;
-- this stores the same bucket on the position row so restart recovery can
-- restore it and position supervision can consult the exact bucket instead
-- of the pooled regime. Positions opened before this migration keep NULL
-- (explicit pooled fallback); a half bucket is rejected by the CHECK.
-- No LIVE path is touched: this only labels PAPER ledger rows.
ALTER TABLE paper_positions
  ADD COLUMN IF NOT EXISTS entry_regime SMALLINT,
  ADD COLUMN IF NOT EXISTS entry_setup INTEGER;
ALTER TABLE paper_positions
  ADD CONSTRAINT paper_positions_entry_bucket_range
  CHECK (entry_regime IS NULL OR (entry_regime BETWEEN 0 AND 255)),
  ADD CONSTRAINT paper_positions_entry_setup_range
  CHECK (entry_setup IS NULL OR (entry_setup BETWEEN 0 AND 65535)),
  ADD CONSTRAINT paper_positions_entry_bucket_both_or_neither
  CHECK ((entry_regime IS NULL) = (entry_setup IS NULL));
