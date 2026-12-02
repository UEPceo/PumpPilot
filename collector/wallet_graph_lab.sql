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
