-- Immutable per-position profit score, computed only after the reconciled paper ledger closes.
CREATE TABLE IF NOT EXISTS paper_trade_scores (
  position_id TEXT PRIMARY KEY REFERENCES paper_positions(position_id),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  net_pnl_sol NUMERIC(38,18) NOT NULL,
  entry_notional_sol NUMERIC(38,18) NOT NULL CHECK (entry_notional_sol > 0),
  net_return_fraction NUMERIC(24,12) NOT NULL CHECK (net_return_fraction BETWEEN -1 AND 10),
  profit_score SMALLINT NOT NULL CHECK (profit_score BETWEEN 0 AND 100),
  grade TEXT NOT NULL CHECK (grade IN ('very_poor','poor','neutral','good','excellent')),
  scoring_version TEXT NOT NULL CHECK (scoring_version = 'profit-score-v1'),
  onchain_evidence JSONB NOT NULL DEFAULT '{}'::jsonb
    CHECK (jsonb_typeof(onchain_evidence)='object'),
  closed_at TIMESTAMPTZ NOT NULL,
  scored_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS paper_trade_scores_account_time_idx
  ON paper_trade_scores(account_id,closed_at DESC);
CREATE INDEX IF NOT EXISTS paper_trade_scores_score_idx
  ON paper_trade_scores(account_id,profit_score,closed_at DESC);

ALTER TABLE paper_edge_outcomes
  ADD COLUMN IF NOT EXISTS profit_score SMALLINT
    CHECK (profit_score IS NULL OR profit_score BETWEEN 0 AND 100);
