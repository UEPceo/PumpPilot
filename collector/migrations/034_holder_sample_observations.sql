-- Two-provider samples of the largest SPL token accounts; never a full holder census.
CREATE TABLE IF NOT EXISTS collector_holder_sample_observations (
  mint TEXT NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  slot BIGINT NOT NULL CHECK (slot > 0),
  observed_at TIMESTAMPTZ NOT NULL,
  owner_program TEXT NOT NULL CHECK (owner_program IN (
    'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA',
    'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb'
  )),
  supply_raw NUMERIC(40,0) NOT NULL CHECK (supply_raw > 0),
  account_count SMALLINT NOT NULL CHECK (account_count BETWEEN 1 AND 20),
  top10_account_balance_pct NUMERIC(8,4) NOT NULL CHECK (top10_account_balance_pct BETWEEN 0 AND 100),
  mapped_owner_count SMALLINT NOT NULL CHECK (mapped_owner_count BETWEEN 1 AND 20),
  mapped_account_count SMALLINT NOT NULL CHECK (mapped_account_count BETWEEN 1 AND 20),
  owner_mapping_coverage_pct NUMERIC(8,4) NOT NULL CHECK (owner_mapping_coverage_pct BETWEEN 0 AND 100),
  accounts JSONB NOT NULL,
  PRIMARY KEY(mint,provider_id)
);
CREATE INDEX IF NOT EXISTS collector_holder_sample_latest_idx
  ON collector_holder_sample_observations(mint,observed_at DESC);
