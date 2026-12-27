-- Batch 55: curve-derived market observations for candidate mints
-- that have no DEX pair (DexScreener poll state 'empty'). These are
-- tokens still on the Pump bonding curve: no AMM pair exists to
-- snapshot, so collector_market_snapshots never gets a fresh row and
-- the token_snapshot evidence component stays missing/stale for them.
-- The observation is derived from the already-ingested Pump
-- TradeEvent stream (bounded persistence, batch 55) and lives in its
-- own table: collector_market_snapshots feeds OHLCV/replay consumers
-- that assume DEX pairs, so curve rows must never be written there.
-- Provenance is typed in the row itself (source / market_venue /
-- liquidity_semantics / price_semantics / state_as_of) and the
-- evidence builder only falls back to it when no fresh DEX snapshot
-- exists (DEX precedence is preserved).
CREATE TABLE IF NOT EXISTS collector_curve_market_observations (
  mint TEXT PRIMARY KEY,
  curve_address TEXT NOT NULL,
  source TEXT NOT NULL,
  market_venue TEXT NOT NULL,
  liquidity_semantics TEXT NOT NULL,
  price_semantics TEXT NOT NULL,
  state_as_of TEXT NOT NULL,
  virtual_sol_reserves_raw NUMERIC(20,0) NOT NULL CHECK (virtual_sol_reserves_raw >= 0),
  virtual_token_reserves_raw NUMERIC(20,0) NOT NULL CHECK (virtual_token_reserves_raw >= 0),
  real_sol_reserves_raw NUMERIC(20,0) NOT NULL CHECK (real_sol_reserves_raw >= 0),
  real_token_reserves_raw NUMERIC(20,0) NOT NULL CHECK (real_token_reserves_raw >= 0),
  token_decimals INTEGER NOT NULL CHECK (token_decimals BETWEEN 0 AND 18),
  price_sol NUMERIC,
  liquidity_sol NUMERIC NOT NULL CHECK (liquidity_sol >= 0),
  volume_5m_sol NUMERIC,
  volume_1h_sol NUMERIC,
  buys_5m INTEGER NOT NULL DEFAULT 0 CHECK (buys_5m >= 0),
  sells_5m INTEGER NOT NULL DEFAULT 0 CHECK (sells_5m >= 0),
  event_count_1h INTEGER NOT NULL DEFAULT 0 CHECK (event_count_1h >= 0),
  last_event_at TIMESTAMPTZ NOT NULL,
  last_slot BIGINT NOT NULL CHECK (last_slot >= 0),
  last_signature TEXT NOT NULL,
  derived_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_curve_market_observations_last_event
  ON collector_curve_market_observations(last_event_at DESC);
