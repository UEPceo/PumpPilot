ALTER TABLE paper_accounts
  ADD COLUMN IF NOT EXISTS starting_capital_sol NUMERIC(38,18) NOT NULL DEFAULT 10.0,
  ADD COLUMN IF NOT EXISTS max_open_positions INTEGER NOT NULL DEFAULT 5,
  ADD COLUMN IF NOT EXISTS max_positions_per_mint INTEGER NOT NULL DEFAULT 1,
  ADD COLUMN IF NOT EXISTS max_single_position_fraction NUMERIC(8,6) NOT NULL DEFAULT 0.10,
  ADD COLUMN IF NOT EXISTS max_aggregate_exposure_fraction NUMERIC(8,6) NOT NULL DEFAULT 0.60,
  ADD COLUMN IF NOT EXISTS reserve_fraction NUMERIC(8,6) NOT NULL DEFAULT 0.30;

ALTER TABLE paper_accounts
  ADD CONSTRAINT paper_accounts_starting_capital_positive
    CHECK (starting_capital_sol > 0),
  ADD CONSTRAINT paper_accounts_open_positions_positive
    CHECK (max_open_positions BETWEEN 1 AND 100),
  ADD CONSTRAINT paper_accounts_positions_per_mint_positive
    CHECK (max_positions_per_mint BETWEEN 1 AND 10),
  ADD CONSTRAINT paper_accounts_single_position_fraction_valid
    CHECK (max_single_position_fraction > 0 AND max_single_position_fraction <= 1),
  ADD CONSTRAINT paper_accounts_aggregate_exposure_fraction_valid
    CHECK (max_aggregate_exposure_fraction > 0 AND max_aggregate_exposure_fraction <= 1),
  ADD CONSTRAINT paper_accounts_reserve_fraction_valid
    CHECK (reserve_fraction >= 0 AND reserve_fraction < 1),
  ADD CONSTRAINT paper_accounts_exposure_reserve_valid
    CHECK (max_aggregate_exposure_fraction + reserve_fraction <= 1);

COMMENT ON COLUMN paper_accounts.starting_capital_sol IS
  'Fictitious paper-account starting equity in SOL; no real wallet or funds.';
COMMENT ON COLUMN paper_accounts.reserve_fraction IS
  'Fraction of current paper equity that must remain uncommitted.';
