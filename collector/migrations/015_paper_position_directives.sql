CREATE TABLE IF NOT EXISTS paper_position_directives (
  directive_id TEXT PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  position_id TEXT NOT NULL REFERENCES paper_positions(position_id),
  action TEXT NOT NULL CHECK (action IN ('freeze_new_entries','pause_strategy','tighten_risk','reduce_exposure','exit_review')),
  basis_points SMALLINT CHECK (basis_points BETWEEN 1 AND 10000),
  reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 512),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((action='reduce_exposure') = (basis_points IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS paper_position_directives_account_time_idx
  ON paper_position_directives(account_id,created_at DESC);
