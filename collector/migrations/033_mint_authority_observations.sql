-- Provider-specific, append-only evidence for SPL and Token-2022 mint controls.
CREATE TABLE IF NOT EXISTS collector_mint_authority_observations (
  mint TEXT NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  slot BIGINT NOT NULL CHECK (slot > 0),
  observed_at TIMESTAMPTZ NOT NULL,
  owner_program TEXT NOT NULL CHECK (owner_program IN (
    'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA',
    'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb'
  )),
  mint_authority TEXT,
  freeze_authority TEXT,
  supply_raw NUMERIC(40,0) NOT NULL CHECK (supply_raw >= 0),
  decimals SMALLINT NOT NULL CHECK (decimals BETWEEN 0 AND 255),
  initialized BOOLEAN NOT NULL,
  account_data_len INTEGER NOT NULL CHECK (account_data_len >= 82),
  token_2022_extensions_present BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY(mint, provider_id)
);
CREATE INDEX IF NOT EXISTS collector_mint_authority_latest_idx
  ON collector_mint_authority_observations(mint, observed_at DESC);
