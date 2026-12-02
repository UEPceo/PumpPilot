-- Immutable audit of every evaluated candidate, including Watch/Reject decisions.
-- This preserves the selection denominator for later shadow-outcome replay.
CREATE TABLE IF NOT EXISTS paper_strategy_observations (
  observation_id TEXT NOT NULL CHECK (length(observation_id) BETWEEN 1 AND 128),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  mint TEXT NOT NULL CHECK (length(mint) BETWEEN 1 AND 128),
  action TEXT NOT NULL CHECK (action IN ('Reject','Watch','EnterPaper','EnterPaperResearch')),
  score SMALLINT NOT NULL CHECK (score BETWEEN 0 AND 100),
  research_mode BOOLEAN NOT NULL,
  stages_passed SMALLINT NOT NULL CHECK (stages_passed BETWEEN 0 AND 7),
  stages_total SMALLINT NOT NULL CHECK (stages_total = 7),
  reasons JSONB NOT NULL CHECK (jsonb_typeof(reasons) = 'array'),
  evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence) = 'object'),
  engine_version TEXT NOT NULL CHECK (length(engine_version) BETWEEN 1 AND 64),
  observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(account_id, observation_id),
  CHECK (
    (action = 'EnterPaperResearch' AND research_mode = TRUE)
    OR (action = 'EnterPaper' AND research_mode = FALSE)
    OR action IN ('Reject','Watch')
  )
);
CREATE INDEX IF NOT EXISTS paper_strategy_observations_mint_time_idx
  ON paper_strategy_observations(mint, observed_at_ms DESC);
CREATE INDEX IF NOT EXISTS paper_strategy_observations_account_time_idx
  ON paper_strategy_observations(account_id, observed_at_ms DESC);
