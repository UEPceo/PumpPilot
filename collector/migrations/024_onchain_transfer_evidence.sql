-- Provider-independent evidence for exact direct SOL/SPL transfer edges.
-- A funding edge is materialized only after two providers agree on all transfer fields.
CREATE TABLE IF NOT EXISTS collector_transfer_observations (
  signature TEXT NOT NULL,
  event_index INTEGER NOT NULL CHECK (event_index >= 0),
  program_id TEXT NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  slot BIGINT NOT NULL CHECK (slot >= 0),
  source_wallet TEXT NOT NULL,
  destination_wallet TEXT NOT NULL,
  asset_mint TEXT NOT NULL,
  amount_raw NUMERIC(38,0) NOT NULL CHECK (amount_raw > 0),
  decimals SMALLINT NOT NULL CHECK (decimals BETWEEN 0 AND 18),
  transfer_kind TEXT NOT NULL CHECK (transfer_kind IN ('system_sol','spl_token')),
  observed_at TIMESTAMPTZ NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(signature,event_index,program_id,provider_id),
  CHECK (source_wallet <> destination_wallet)
);
CREATE INDEX IF NOT EXISTS collector_transfer_observations_wallet_time_idx
  ON collector_transfer_observations(source_wallet,observed_at DESC);
CREATE INDEX IF NOT EXISTS collector_transfer_observations_destination_time_idx
  ON collector_transfer_observations(destination_wallet,observed_at DESC);

ALTER TABLE collector_wallet_funding_links
  ADD COLUMN IF NOT EXISTS event_index INTEGER NOT NULL DEFAULT 0 CHECK (event_index >= 0);
ALTER TABLE collector_wallet_funding_links
  ADD COLUMN IF NOT EXISTS program_id TEXT NOT NULL DEFAULT 'legacy:unknown';
ALTER TABLE collector_wallet_funding_links
  DROP CONSTRAINT IF EXISTS collector_wallet_funding_links_pkey;
ALTER TABLE collector_wallet_funding_links
  ADD CONSTRAINT collector_wallet_funding_links_pkey
  PRIMARY KEY(signature,event_index,program_id,source_wallet,destination_wallet,asset_mint,transfer_kind);

ALTER TABLE collector_wallet_funding_links
  ADD COLUMN IF NOT EXISTS provider_agreement_count SMALLINT NOT NULL DEFAULT 1
  CHECK (provider_agreement_count BETWEEN 1 AND 2);
