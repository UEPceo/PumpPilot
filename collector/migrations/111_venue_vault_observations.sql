-- Dual-RPC venue vault identity (operator decision 2026-12-18, PAPER
-- E2E phase 1): the bonding-curve / PumpSwap pool vault may be
-- excluded from holder concentration only when its identity is proven
-- dual-RPC. One row per (mint, venue): the authority (curve PDA /
-- pool) and, for pools, the base vault account observed in venue
-- state read from two independent RPC providers with byte-identical
-- quorum, plus both provider slots. Boost/mayhem pools record
-- identity on the quote-rejection path (pool state was already read
-- with quorum); they remain non-quotable. No secrets here.
CREATE TABLE IF NOT EXISTS collector_venue_vault_observations (
  mint TEXT NOT NULL,
  venue TEXT NOT NULL,
  authority TEXT NOT NULL,
  vault_token_account TEXT,
  token_program TEXT,
  slot BIGINT NOT NULL,
  provider_a_slot BIGINT,
  provider_b_slot BIGINT,
  source TEXT NOT NULL,
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (mint, venue),
  CONSTRAINT collector_venue_vault_observations_venue
    CHECK (venue IN ('pump_bonding_curve', 'pumpswap_pool'))
);

CREATE INDEX IF NOT EXISTS collector_venue_vault_observations_mint_observed_idx
  ON collector_venue_vault_observations (mint, observed_at DESC);
