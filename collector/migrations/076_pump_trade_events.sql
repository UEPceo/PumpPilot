-- Provider-attributed Pump TradeEvent evidence. Raw observations are never
-- interpreted as quorum or executable quotes by this table.
CREATE TABLE IF NOT EXISTS collector_pump_trade_events (
  id BIGSERIAL PRIMARY KEY,
  signature TEXT NOT NULL,
  event_index INTEGER NOT NULL CHECK (event_index >= 0),
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  slot BIGINT NOT NULL CHECK (slot >= 0),
  mint TEXT NOT NULL,
  user_wallet TEXT NOT NULL,
  is_buy BOOLEAN NOT NULL,
  sol_amount NUMERIC(20,0) NOT NULL CHECK (sol_amount >= 0),
  token_amount NUMERIC(20,0) NOT NULL CHECK (token_amount >= 0),
  virtual_sol_reserves NUMERIC(20,0) NOT NULL CHECK (virtual_sol_reserves >= 0),
  virtual_token_reserves NUMERIC(20,0) NOT NULL CHECK (virtual_token_reserves >= 0),
  real_sol_reserves NUMERIC(20,0) NOT NULL CHECK (real_sol_reserves >= 0),
  real_token_reserves NUMERIC(20,0) NOT NULL CHECK (real_token_reserves >= 0),
  fee_basis_points BIGINT NOT NULL CHECK (fee_basis_points BETWEEN 0 AND 10000),
  fee NUMERIC(20,0) NOT NULL CHECK (fee >= 0),
  creator TEXT NOT NULL,
  creator_fee_basis_points BIGINT NOT NULL CHECK (creator_fee_basis_points BETWEEN 0 AND 10000),
  creator_fee NUMERIC(20,0) NOT NULL CHECK (creator_fee >= 0),
  block0_fee NUMERIC(20,0) CHECK (block0_fee IS NULL OR block0_fee >= 0),
  quote_mint TEXT,
  ix_name TEXT,
  event_timestamp BIGINT NOT NULL,
  observed_at TIMESTAMPTZ,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  decoder_version TEXT NOT NULL,
  UNIQUE(signature, event_index, provider_id)
);
CREATE INDEX IF NOT EXISTS collector_pump_trade_events_mint_slot_idx
  ON collector_pump_trade_events(mint, slot, event_index);
CREATE INDEX IF NOT EXISTS collector_pump_trade_events_user_slot_idx
  ON collector_pump_trade_events(user_wallet, slot);
CREATE INDEX IF NOT EXISTS collector_pump_trade_events_slot_idx
  ON collector_pump_trade_events(slot);
