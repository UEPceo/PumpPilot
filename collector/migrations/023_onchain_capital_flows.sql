-- Durable, auditable on-chain capital-flow observations.
-- Only quote-side amounts with unambiguous single-swap transaction attribution
-- are eligible for notional aggregation. Wallet SOL balance deltas are not swap amounts.
CREATE TABLE IF NOT EXISTS collector_capital_flow_events (
  id BIGSERIAL PRIMARY KEY,
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL CHECK (slot >= 0),
  event_index INTEGER NOT NULL CHECK (event_index >= 0),
  program_id TEXT NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  actor_wallet TEXT NOT NULL,
  token_mint TEXT NOT NULL,
  quote_mint TEXT,
  direction TEXT NOT NULL CHECK (direction IN ('inflow_to_token','outflow_from_token')),
  quote_amount_raw NUMERIC(38,0),
  quote_decimals SMALLINT,
  attribution_status TEXT NOT NULL CHECK (attribution_status IN (
    'single_swap_quote_reconciled','ambiguous_transaction_quote','missing_quote',
    'unreconciled_token_delta','provider_disagreement','unsupported_quote_asset'
  )),
  source_attribution TEXT NOT NULL,
  observed_at TIMESTAMPTZ NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  decoder_version TEXT NOT NULL,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  UNIQUE(signature,event_index,program_id)
);
CREATE INDEX IF NOT EXISTS collector_capital_flow_token_time_idx
  ON collector_capital_flow_events(token_mint,observed_at DESC);
CREATE INDEX IF NOT EXISTS collector_capital_flow_wallet_time_idx
  ON collector_capital_flow_events(actor_wallet,observed_at DESC);
CREATE INDEX IF NOT EXISTS collector_capital_flow_quote_time_idx
  ON collector_capital_flow_events(quote_mint,observed_at DESC);

CREATE TABLE IF NOT EXISTS collector_capital_flow_windows (
  token_mint TEXT NOT NULL,
  quote_mint TEXT NOT NULL,
  window_seconds INTEGER NOT NULL CHECK (window_seconds IN (30,60,300,900,3600)),
  window_start TIMESTAMPTZ NOT NULL,
  window_end TIMESTAMPTZ NOT NULL,
  buy_quote_raw NUMERIC(38,0) NOT NULL DEFAULT 0,
  sell_quote_raw NUMERIC(38,0) NOT NULL DEFAULT 0,
  net_quote_raw NUMERIC(38,0) NOT NULL DEFAULT 0,
  unique_buyers INTEGER NOT NULL DEFAULT 0,
  unique_sellers INTEGER NOT NULL DEFAULT 0,
  reconciled_event_count INTEGER NOT NULL DEFAULT 0,
  excluded_event_count INTEGER NOT NULL DEFAULT 0,
  provider_coverage_pct NUMERIC(6,3),
  completeness TEXT NOT NULL CHECK (completeness IN ('complete','partial','stale','invalid')),
  computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(token_mint,quote_mint,window_seconds,window_end)
);
CREATE INDEX IF NOT EXISTS collector_capital_flow_windows_latest_idx
  ON collector_capital_flow_windows(token_mint,window_seconds,window_end DESC);

CREATE TABLE IF NOT EXISTS collector_wallet_funding_links (
  source_wallet TEXT NOT NULL,
  destination_wallet TEXT NOT NULL,
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL,
  asset_mint TEXT NOT NULL,
  amount_raw NUMERIC(38,0) NOT NULL CHECK (amount_raw > 0),
  decimals SMALLINT NOT NULL,
  transfer_kind TEXT NOT NULL CHECK (transfer_kind IN ('system_sol','spl_token','wrapped_sol')),
  observed_at TIMESTAMPTZ NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  evidence_status TEXT NOT NULL CHECK (evidence_status IN ('direct_transfer','associated_account_inference')),
  PRIMARY KEY(signature,source_wallet,destination_wallet,asset_mint,transfer_kind)
);
CREATE INDEX IF NOT EXISTS collector_wallet_funding_source_time_idx
  ON collector_wallet_funding_links(source_wallet,observed_at DESC);
CREATE INDEX IF NOT EXISTS collector_wallet_funding_destination_time_idx
  ON collector_wallet_funding_links(destination_wallet,observed_at DESC);
