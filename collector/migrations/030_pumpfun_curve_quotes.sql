-- Confirmed dual-RPC Pump bonding-curve gross quote observations.
-- Fee completeness is deliberately false: gross AMM math is not an executable quote.
CREATE TABLE IF NOT EXISTS pumpfun_curve_quotes (
  quote_id BIGSERIAL PRIMARY KEY,
  mint TEXT NOT NULL REFERENCES token_launches(mint),
  curve_address TEXT NOT NULL,
  slot BIGINT NOT NULL,
  virtual_token_reserves NUMERIC(30,0) NOT NULL,
  virtual_quote_reserves NUMERIC(30,0) NOT NULL,
  real_token_reserves NUMERIC(30,0) NOT NULL,
  real_quote_reserves NUMERIC(30,0) NOT NULL,
  token_total_supply NUMERIC(30,0) NOT NULL,
  curve_complete BOOLEAN NOT NULL,
  creator TEXT NOT NULL,
  quote_mint TEXT,
  quote_size_lamports BIGINT NOT NULL,
  buy_tokens_raw_gross NUMERIC(30,0) NOT NULL,
  sell_quote_lamports_gross NUMERIC(30,0) NOT NULL,
  buy_impact_pct_gross NUMERIC(20,10) NOT NULL,
  sell_impact_pct_gross NUMERIC(20,10) NOT NULL,
  round_trip_gross_return_pct NUMERIC(20,10) NOT NULL,
  provider_quorum BOOLEAN NOT NULL,
  fee_schedule_complete BOOLEAN NOT NULL DEFAULT FALSE,
  execution_ready BOOLEAN NOT NULL DEFAULT FALSE,
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS pumpfun_curve_quotes_latest_idx
  ON pumpfun_curve_quotes(mint, observed_at DESC, quote_id DESC);
