ALTER TABLE pumpfun_curve_quotes
  ADD COLUMN IF NOT EXISTS fee_schedule_evidence_id BIGINT
  REFERENCES pump_fee_schedule_observations(evidence_id);
CREATE INDEX IF NOT EXISTS pumpfun_curve_quotes_fee_evidence_idx
  ON pumpfun_curve_quotes(fee_schedule_evidence_id)
  WHERE fee_schedule_evidence_id IS NOT NULL;
