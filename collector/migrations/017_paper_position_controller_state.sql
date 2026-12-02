CREATE TABLE IF NOT EXISTS paper_position_controller_state (
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  position_id TEXT NOT NULL REFERENCES paper_positions(position_id),
  adverse_observations SMALLINT NOT NULL CHECK (adverse_observations BETWEEN 0 AND 255),
  observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (account_id, position_id)
);
CREATE INDEX IF NOT EXISTS paper_position_controller_state_updated_idx
  ON paper_position_controller_state(account_id, updated_at DESC);
