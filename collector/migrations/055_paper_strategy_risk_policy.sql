-- Explicit, persisted risk policy used by the typed StrategyInput account-risk gate.
ALTER TABLE paper_accounts
  ADD COLUMN IF NOT EXISTS risk_fraction NUMERIC(8,6) NOT NULL DEFAULT 0.005,
  ADD COLUMN IF NOT EXISTS stop_distance_fraction NUMERIC(8,6) NOT NULL DEFAULT 0.15;

ALTER TABLE paper_accounts
  ADD CONSTRAINT paper_accounts_risk_fraction_valid
    CHECK (risk_fraction > 0 AND risk_fraction <= 0.01),
  ADD CONSTRAINT paper_accounts_stop_distance_fraction_valid
    CHECK (stop_distance_fraction > 0 AND stop_distance_fraction < 0.50);

COMMENT ON COLUMN paper_accounts.risk_fraction IS
  'Maximum fraction of paper equity risked per research decision; default 0.5 percent.';
COMMENT ON COLUMN paper_accounts.stop_distance_fraction IS
  'Configured paper stop distance used by the risk sizing model; default 15 percent.';
