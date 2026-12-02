-- First-open learning/calibration gate. One global runtime session is shared by devices.
CREATE TABLE IF NOT EXISTS runtime_learning_calibration (
  id SMALLINT PRIMARY KEY CHECK (id = 1),
  started_at TIMESTAMPTZ NOT NULL,
  min_duration_seconds INTEGER NOT NULL DEFAULT 86400 CHECK (min_duration_seconds >= 3600),
  required_decoded_events BIGINT NOT NULL DEFAULT 5000 CHECK (required_decoded_events >= 1),
  required_graph_edges BIGINT NOT NULL DEFAULT 500 CHECK (required_graph_edges >= 1),
  required_curve_quotes BIGINT NOT NULL DEFAULT 500 CHECK (required_curve_quotes >= 1),
  required_market_snapshots BIGINT NOT NULL DEFAULT 100 CHECK (required_market_snapshots >= 1),
  completed_at TIMESTAMPTZ,
  last_evaluated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
