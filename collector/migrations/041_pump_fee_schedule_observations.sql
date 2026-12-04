-- Immutable provenance for the exact Pump fee schedule consumed by quote assessments.
CREATE TABLE IF NOT EXISTS pump_fee_schedule_observations (
  evidence_id BIGSERIAL PRIMARY KEY,
  mint TEXT NOT NULL REFERENCES token_launches(mint),
  venue TEXT NOT NULL CHECK (venue IN ('pump_bonding_curve')),
  source_slot BIGINT NOT NULL CHECK (source_slot > 0),
  observed_slot BIGINT NOT NULL CHECK (observed_slot >= source_slot),
  fee_epoch BIGINT CHECK (fee_epoch IS NULL OR fee_epoch >= 0),
  fee_schedule JSONB NOT NULL,
  account_digests JSONB NOT NULL,
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (jsonb_typeof(fee_schedule)='object'),
  CHECK (jsonb_typeof(account_digests)='object')
);
CREATE INDEX IF NOT EXISTS pump_fee_schedule_observations_latest_idx
  ON pump_fee_schedule_observations(mint,venue,observed_at DESC,evidence_id DESC);

CREATE OR REPLACE FUNCTION reject_pump_fee_schedule_observation_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'pump_fee_schedule_observations_are_append_only';
END;
$$;
DROP TRIGGER IF EXISTS pump_fee_schedule_observations_immutable
  ON pump_fee_schedule_observations;
CREATE TRIGGER pump_fee_schedule_observations_immutable
  BEFORE UPDATE OR DELETE ON pump_fee_schedule_observations
  FOR EACH ROW EXECUTE FUNCTION reject_pump_fee_schedule_observation_mutation();
