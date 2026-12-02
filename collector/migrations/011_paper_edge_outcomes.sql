-- Durable, idempotent net-edge observations derived only from reconciled closed paper positions.
CREATE TABLE IF NOT EXISTS paper_edge_outcomes (
  outcome_id BIGSERIAL PRIMARY KEY,
  position_id TEXT NOT NULL UNIQUE REFERENCES paper_positions(position_id),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  regime SMALLINT NOT NULL CHECK (regime BETWEEN 0 AND 255),
  setup INTEGER NOT NULL CHECK (setup BETWEEN 0 AND 65535),
  net_return_fraction NUMERIC(24,12) NOT NULL,
  closed_at TIMESTAMPTZ NOT NULL,
  source TEXT NOT NULL DEFAULT 'reconciled_paper_fill_ledger'
    CHECK (source = 'reconciled_paper_fill_ledger')
);
CREATE INDEX IF NOT EXISTS paper_edge_outcomes_account_close_idx
  ON paper_edge_outcomes(account_id, closed_at, position_id);
