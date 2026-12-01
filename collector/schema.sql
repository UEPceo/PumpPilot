-- PumpPilot research collector schema (PostgreSQL 15+).
-- Append-only chain observations; raw source payloads must be retained for decoder replays.
CREATE TABLE IF NOT EXISTS collector_feeds (
  provider_id TEXT PRIMARY KEY,
  endpoint_label TEXT NOT NULL,
  enabled BOOLEAN NOT NULL DEFAULT TRUE,
  last_heartbeat_at TIMESTAMPTZ,
  last_slot BIGINT,
  last_error TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw_chain_events (
  id BIGSERIAL PRIMARY KEY,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL,
  transaction_index INTEGER,
  event_index INTEGER,
  program_id TEXT,
  observed_at TIMESTAMPTZ,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  decode_status TEXT NOT NULL DEFAULT 'unprocessed'
    CHECK (decode_status IN ('unprocessed','decoded','unknown_discriminator','decode_error')),
  decoder_version TEXT,
  raw_payload JSONB NOT NULL,
  UNIQUE(provider_id, signature, event_index)
);
CREATE INDEX IF NOT EXISTS raw_events_slot_idx ON raw_chain_events(slot, transaction_index, event_index);
CREATE INDEX IF NOT EXISTS raw_events_signature_idx ON raw_chain_events(signature);
CREATE INDEX IF NOT EXISTS raw_events_received_idx ON raw_chain_events(received_at);

CREATE TABLE IF NOT EXISTS token_launches (
  mint TEXT PRIMARY KEY,
  creator TEXT NOT NULL,
  created_slot BIGINT NOT NULL,
  created_at TIMESTAMPTZ,
  program_id TEXT,
  decoder_version TEXT NOT NULL,
  completeness TEXT NOT NULL DEFAULT 'partial'
    CHECK (completeness IN ('partial','complete','censored','invalid')),
  first_seen_provider TEXT,
  created_record_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS token_launch_creator_idx ON token_launches(creator, created_slot);

CREATE TABLE IF NOT EXISTS launch_checkpoints (
  mint TEXT NOT NULL REFERENCES token_launches(mint),
  checkpoint_name TEXT NOT NULL,
  scheduled_at TIMESTAMPTZ NOT NULL,
  captured_at TIMESTAMPTZ NOT NULL,
  drift_ms BIGINT NOT NULL,
  slot BIGINT,
  liquidity_quote NUMERIC,
  market_cap_quote NUMERIC,
  unique_buyers INTEGER,
  unique_sellers INTEGER,
  creator_sold_supply_pct NUMERIC,
  related_wallet_sold_supply_pct NUMERIC,
  top1_holder_pct NUMERIC,
  top5_holder_pct NUMERIC,
  top10_holder_pct NUMERIC,
  sell_quote_available BOOLEAN,
  sell_quote_age_ms BIGINT,
  sell_price_impact_pct NUMERIC,
  sell_depth_to_position_ratio NUMERIC,
  feed_coverage JSONB NOT NULL DEFAULT '{}'::jsonb,
  completeness TEXT NOT NULL DEFAULT 'partial'
    CHECK (completeness IN ('complete','partial','censored','invalid')),
  PRIMARY KEY(mint, checkpoint_name)
);
CREATE INDEX IF NOT EXISTS checkpoints_capture_idx ON launch_checkpoints(captured_at);

CREATE TABLE IF NOT EXISTS wallet_closed_trades (
  id BIGSERIAL PRIMARY KEY,
  wallet TEXT NOT NULL,
  mint TEXT NOT NULL,
  entry_signature TEXT,
  exit_signature TEXT,
  entry_at TIMESTAMPTZ NOT NULL,
  exit_at TIMESTAMPTZ NOT NULL,
  entry_amount_quote NUMERIC NOT NULL,
  exit_amount_quote NUMERIC NOT NULL,
  fees_quote NUMERIC NOT NULL DEFAULT 0,
  priority_fees_quote NUMERIC NOT NULL DEFAULT 0,
  estimated_mev_cost_quote NUMERIC NOT NULL DEFAULT 0,
  realized_net_pnl_quote NUMERIC NOT NULL,
  source_coverage JSONB NOT NULL DEFAULT '{}'::jsonb,
  CHECK (exit_at >= entry_at)
);
CREATE INDEX IF NOT EXISTS wallet_trades_wallet_exit_idx ON wallet_closed_trades(wallet, exit_at);
CREATE INDEX IF NOT EXISTS wallet_trades_mint_idx ON wallet_closed_trades(mint);

CREATE TABLE IF NOT EXISTS collector_slot_coverage (
  slot BIGINT PRIMARY KEY,
  observed_by TEXT[] NOT NULL DEFAULT '{}',
  complete BOOLEAN NOT NULL DEFAULT FALSE,
  first_seen_at TIMESTAMPTZ,
  last_seen_at TIMESTAMPTZ,
  gap_reason TEXT
);
