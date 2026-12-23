-- Batch 12 (2026-12-23): global RPC ticket queue, persisted
-- per-provider decode views + signature lease, per-provider
-- balance-delta views for exact A=B equality, and demand shadow
-- snapshots. Shadow rows can never authorize: CHECK pins false.
CREATE TABLE IF NOT EXISTS rpc_slot_tickets (
  ticket_id TEXT PRIMARY KEY,
  provider_id TEXT NOT NULL,
  priority_rank INTEGER NOT NULL CHECK (priority_rank BETWEEN 0 AND 9),
  caller TEXT NOT NULL,
  enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  deadline_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_rpc_slot_tickets_provider_queue
  ON rpc_slot_tickets (provider_id, priority_rank, enqueued_at);

CREATE TABLE IF NOT EXISTS collector_provider_decode_views (
  signature TEXT NOT NULL,
  program_id TEXT NOT NULL,
  provider_id TEXT NOT NULL,
  slot BIGINT,
  view_status TEXT NOT NULL CHECK (view_status IN
    ('decoded','no_matching_instruction','pending','conflict','unavailable')),
  event_count INTEGER NOT NULL DEFAULT 0 CHECK (event_count >= 0),
  view_digest TEXT,
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (signature, program_id, provider_id)
);
CREATE INDEX IF NOT EXISTS idx_provider_decode_views_observed
  ON collector_provider_decode_views (observed_at);

CREATE TABLE IF NOT EXISTS collector_signature_decode_leases (
  signature TEXT NOT NULL,
  program_id TEXT NOT NULL,
  provider_id TEXT NOT NULL,
  lease_owner TEXT NOT NULL,
  leased_until TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (signature, program_id, provider_id)
);
CREATE INDEX IF NOT EXISTS idx_signature_decode_leases_until
  ON collector_signature_decode_leases (leased_until);

CREATE TABLE IF NOT EXISTS collector_event_balance_delta_views (
  signature TEXT NOT NULL,
  event_index INTEGER NOT NULL,
  program_id TEXT NOT NULL,
  provider_id TEXT NOT NULL,
  slot BIGINT NOT NULL,
  actor_wallet TEXT NOT NULL,
  mint TEXT NOT NULL,
  relation TEXT NOT NULL CHECK (relation IN ('bought','sold')),
  token_delta_raw NUMERIC,
  token_decimals SMALLINT,
  quote_mint TEXT,
  quote_delta_raw NUMERIC,
  quote_decimals SMALLINT,
  quote_delta_attribution TEXT,
  wallet_lamport_delta_raw BIGINT,
  transaction_fee_lamports BIGINT,
  actor_paid_fee_lamports BIGINT,
  fee_payer_wallet TEXT,
  direction_consistent BOOLEAN,
  quote_direction_consistent BOOLEAN,
  balance_status TEXT NOT NULL,
  observed_at TIMESTAMPTZ,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (signature, event_index, program_id, provider_id)
);
CREATE INDEX IF NOT EXISTS idx_balance_delta_views_received
  ON collector_event_balance_delta_views (received_at);
CREATE INDEX IF NOT EXISTS idx_balance_delta_views_mint_received
  ON collector_event_balance_delta_views (mint, received_at DESC);

CREATE TABLE IF NOT EXISTS demand_shadow_snapshots (
  mint TEXT NOT NULL,
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  organic_buyers_30s INTEGER,
  unique_buyers_5m INTEGER,
  buys_m5 INTEGER,
  floors JSONB NOT NULL DEFAULT '{}'::jsonb,
  demand_is_lower_bound BOOLEAN NOT NULL DEFAULT TRUE,
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  PRIMARY KEY (mint, observed_at)
);
CREATE INDEX IF NOT EXISTS idx_demand_shadow_observed
  ON demand_shadow_snapshots (observed_at);
