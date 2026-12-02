-- Persistent schema for the deterministic paper engine. No wallet or signer fields.
CREATE TABLE IF NOT EXISTS paper_accounts (
  account_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_mode TEXT NOT NULL CHECK (account_mode IN ('research','validated')),
  label TEXT NOT NULL DEFAULT 'PumpPilot paper account',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  paused BOOLEAN NOT NULL DEFAULT FALSE,
  entries_frozen BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS paper_decisions (
  decision_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  mint TEXT NOT NULL,
  action TEXT NOT NULL CHECK (action IN ('Reject','Watch','EnterPaper','EnterPaperResearch')),
  score SMALLINT NOT NULL CHECK (score BETWEEN 0 AND 100),
  research_mode BOOLEAN NOT NULL,
  stages_passed SMALLINT NOT NULL,
  stages_total SMALLINT NOT NULL,
  reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
  evidence JSONB NOT NULL,
  engine_version TEXT NOT NULL,
  observed_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((action = 'EnterPaperResearch') = research_mode)
);
CREATE INDEX IF NOT EXISTS paper_decisions_mint_time_idx
  ON paper_decisions(mint, observed_at DESC);

CREATE TABLE IF NOT EXISTS paper_positions (
  position_id TEXT PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  decision_id UUID NOT NULL REFERENCES paper_decisions(decision_id),
  mint TEXT NOT NULL,
  position_mode TEXT NOT NULL CHECK (position_mode IN ('research','validated')),
  status TEXT NOT NULL CHECK (status IN ('open','closed')),
  remaining_token_quantity NUMERIC(38,18) NOT NULL CHECK (remaining_token_quantity >= 0),
  remaining_cost_basis_sol NUMERIC(38,18) NOT NULL CHECK (remaining_cost_basis_sol >= 0),
  realized_net_pnl_sol NUMERIC(38,18) NOT NULL DEFAULT 0,
  requested_reduction_bps SMALLINT NOT NULL DEFAULT 0
    CHECK (requested_reduction_bps BETWEEN 0 AND 10000),
  exit_review_required BOOLEAN NOT NULL DEFAULT FALSE,
  version BIGINT NOT NULL DEFAULT 1,
  opened_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  closed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((status = 'closed') = (remaining_token_quantity = 0)),
  CHECK ((status = 'closed') = (closed_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS paper_positions_account_open_idx
  ON paper_positions(account_id, status, opened_at DESC);
CREATE INDEX IF NOT EXISTS paper_positions_mint_idx
  ON paper_positions(mint, opened_at DESC);

CREATE TABLE IF NOT EXISTS paper_order_requests (
  idempotency_key TEXT PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  position_id TEXT REFERENCES paper_positions(position_id),
  side TEXT NOT NULL CHECK (side IN ('buy','sell')),
  request_fingerprint TEXT NOT NULL,
  request_payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('accepted','partially_filled','filled','rejected')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS paper_fills (
  fill_id BIGSERIAL PRIMARY KEY,
  idempotency_key TEXT NOT NULL REFERENCES paper_order_requests(idempotency_key),
  fill_index INTEGER NOT NULL CHECK (fill_index >= 0),
  position_id TEXT NOT NULL REFERENCES paper_positions(position_id),
  side TEXT NOT NULL CHECK (side IN ('buy','sell')),
  filled_size_sol NUMERIC(38,18) NOT NULL CHECK (filled_size_sol >= 0),
  token_quantity NUMERIC(38,18) NOT NULL CHECK (token_quantity >= 0),
  effective_price NUMERIC(38,18) NOT NULL CHECK (effective_price > 0),
  fee_sol NUMERIC(38,18) NOT NULL CHECK (fee_sol >= 0),
  slippage_fraction NUMERIC(18,12) NOT NULL CHECK (slippage_fraction BETWEEN 0 AND 1),
  realized_net_pnl_sol NUMERIC(38,18) NOT NULL DEFAULT 0,
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(idempotency_key, fill_index)
);
CREATE INDEX IF NOT EXISTS paper_fills_position_time_idx
  ON paper_fills(position_id, occurred_at);
