-- Base collector and graph schema. Applied once by collector.migrate.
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


-- Wallet graph persistence.
-- Wallet graph and virtual-lab telemetry schema. PostgreSQL 15+.
CREATE TABLE IF NOT EXISTS wallet_graph_nodes (
  entity_id TEXT PRIMARY KEY,
  entity_kind TEXT NOT NULL CHECK (entity_kind IN ('wallet','token','creator','pool')),
  label TEXT,
  first_seen_at TIMESTAMPTZ NOT NULL,
  last_seen_at TIMESTAMPTZ NOT NULL,
  label_source TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS wallet_graph_nodes_kind_idx ON wallet_graph_nodes(entity_kind,last_seen_at);

CREATE TABLE IF NOT EXISTS wallet_graph_edges (
  id BIGSERIAL PRIMARY KEY,
  from_entity_id TEXT NOT NULL REFERENCES wallet_graph_nodes(entity_id),
  to_entity_id TEXT NOT NULL REFERENCES wallet_graph_nodes(entity_id),
  relation TEXT NOT NULL CHECK (relation IN ('created','bought','sold','funded_by','cluster_candidate','trades_in','migrated_to')),
  first_seen_at TIMESTAMPTZ NOT NULL,
  last_seen_at TIMESTAMPTZ NOT NULL,
  event_count BIGINT NOT NULL DEFAULT 0,
  amount_quote_total NUMERIC NOT NULL DEFAULT 0,
  confidence REAL NOT NULL CHECK (confidence BETWEEN 0 AND 1),
  UNIQUE(from_entity_id,to_entity_id,relation)
);
CREATE INDEX IF NOT EXISTS wallet_graph_edges_from_idx ON wallet_graph_edges(from_entity_id,last_seen_at);
CREATE INDEX IF NOT EXISTS wallet_graph_edges_to_idx ON wallet_graph_edges(to_entity_id,last_seen_at);

CREATE TABLE IF NOT EXISTS wallet_graph_evidence (
  id BIGSERIAL PRIMARY KEY,
  edge_id BIGINT NOT NULL REFERENCES wallet_graph_edges(id),
  provider_id TEXT NOT NULL,
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL,
  event_index INTEGER NOT NULL,
  observed_at TIMESTAMPTZ NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  confidence REAL NOT NULL CHECK (confidence BETWEEN 0 AND 1),
  amount_quote NUMERIC,
  note TEXT,
  UNIQUE(signature,event_index)
);
CREATE INDEX IF NOT EXISTS wallet_graph_evidence_wallet_time_idx ON wallet_graph_evidence(observed_at,slot);

CREATE TABLE IF NOT EXISTS lab_sessions (
  session_id UUID PRIMARY KEY,
  app_instance_id TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  ended_at TIMESTAMPTZ,
  mode TEXT NOT NULL CHECK (mode IN ('synthetic','paper_replay','live_observation')),
  build_version TEXT NOT NULL,
  consented_to_share BOOLEAN NOT NULL DEFAULT FALSE,
  summary JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE TABLE IF NOT EXISTS lab_events (
  id BIGSERIAL PRIMARY KEY,
  session_id UUID NOT NULL REFERENCES lab_sessions(session_id),
  sequence_no BIGINT NOT NULL,
  event_type TEXT NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  scenario TEXT,
  payload JSONB NOT NULL,
  UNIQUE(session_id,sequence_no)
);
CREATE INDEX IF NOT EXISTS lab_events_session_idx ON lab_events(session_id,sequence_no);

