-- Autonomous discovery/preselection queue. It never authorizes or executes an entry.
CREATE TABLE IF NOT EXISTS paper_candidate_queue (
  candidate_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  mint TEXT NOT NULL UNIQUE,
  first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen_at TIMESTAMPTZ NOT NULL,
  last_event_slot BIGINT NOT NULL DEFAULT 0 CHECK (last_event_slot >= 0),
  latest_market_snapshot_id BIGINT REFERENCES collector_market_snapshots(snapshot_id),
  candidate_state TEXT NOT NULL CHECK (candidate_state IN ('awaiting_evidence','awaiting_engine_input','blocked','expired')),
  preselection_score SMALLINT NOT NULL CHECK (preselection_score BETWEEN 0 AND 100),
  dual_provider_flow_events INTEGER NOT NULL DEFAULT 0 CHECK (dual_provider_flow_events >= 0),
  unique_buyers_5m INTEGER NOT NULL DEFAULT 0 CHECK (unique_buyers_5m >= 0),
  unique_sellers_5m INTEGER NOT NULL DEFAULT 0 CHECK (unique_sellers_5m >= 0),
  candles_1m_count INTEGER NOT NULL DEFAULT 0 CHECK (candles_1m_count >= 0),
  market_data_age_ms BIGINT,
  missing_evidence JSONB NOT NULL CHECK (jsonb_typeof(missing_evidence)='array'),
  readiness_evidence JSONB NOT NULL CHECK (jsonb_typeof(readiness_evidence)='object'),
  strategy_input_ready BOOLEAN NOT NULL DEFAULT FALSE CHECK (strategy_input_ready=FALSE),
  entry_authorized BOOLEAN NOT NULL DEFAULT FALSE CHECK (entry_authorized=FALSE),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS paper_candidate_queue_state_idx
  ON paper_candidate_queue(candidate_state,preselection_score DESC,last_seen_at DESC);
CREATE INDEX IF NOT EXISTS paper_candidate_queue_last_seen_idx
  ON paper_candidate_queue(last_seen_at DESC);
