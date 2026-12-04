ALTER TABLE pumpfun_curve_quotes
  ADD COLUMN IF NOT EXISTS fee_evidence_error TEXT
  CHECK (fee_evidence_error IS NULL OR length(fee_evidence_error) BETWEEN 1 AND 96);
