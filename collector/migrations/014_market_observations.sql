-- DEX Screener is a market-context source, not an execution quote or reserve oracle.
CREATE TABLE IF NOT EXISTS collector_market_poll_state (
  token_mint TEXT PRIMARY KEY,
  last_polled_at TIMESTAMPTZ,
  last_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (last_status IN ('pending','ok','empty','error')),
  last_error TEXT,
  pair_count INTEGER NOT NULL DEFAULT 0 CHECK (pair_count >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS collector_market_snapshots (
  snapshot_id BIGSERIAL PRIMARY KEY,
  token_mint TEXT NOT NULL,
  pair_address TEXT NOT NULL,
  dex_id TEXT,
  base_token_address TEXT,
  quote_token_address TEXT,
  target_is_base BOOLEAN NOT NULL,
  price_usd NUMERIC(38,18),
  price_native NUMERIC(38,18),
  liquidity_usd NUMERIC(38,18),
  liquidity_base NUMERIC(38,18),
  liquidity_quote NUMERIC(38,18),
  volume_m5_usd NUMERIC(38,18),
  volume_h1_usd NUMERIC(38,18),
  volume_h6_usd NUMERIC(38,18),
  volume_h24_usd NUMERIC(38,18),
  buys_m5 INTEGER,
  sells_m5 INTEGER,
  buys_h1 INTEGER,
  sells_h1 INTEGER,
  buys_h6 INTEGER,
  sells_h6 INTEGER,
  buys_h24 INTEGER,
  sells_h24 INTEGER,
  pair_created_at TIMESTAMPTZ,
  observed_at TIMESTAMPTZ NOT NULL,
  source TEXT NOT NULL DEFAULT 'dexscreener',
  raw_payload JSONB NOT NULL,
  CHECK (price_usd IS NULL OR price_usd > 0),
  CHECK (price_native IS NULL OR price_native > 0),
  CHECK (liquidity_usd IS NULL OR liquidity_usd >= 0),
  UNIQUE(token_mint,pair_address,observed_at)
);
CREATE INDEX IF NOT EXISTS collector_market_snapshots_token_time_idx
  ON collector_market_snapshots(token_mint,observed_at DESC);
CREATE INDEX IF NOT EXISTS collector_market_snapshots_pair_time_idx
  ON collector_market_snapshots(pair_address,observed_at DESC);
