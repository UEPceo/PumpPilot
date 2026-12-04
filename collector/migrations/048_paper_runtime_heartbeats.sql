-- Latest authenticated PAPER runtime liveness and closed-loop progress.
-- This is operational telemetry only; it is not strategy evidence or a trade fill.
CREATE TABLE IF NOT EXISTS paper_runtime_heartbeats (
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  instance_id TEXT NOT NULL CHECK (length(instance_id) BETWEEN 1 AND 64),
  status TEXT NOT NULL CHECK (status IN ('ready','healthy','degraded')),
  started_at TIMESTAMPTZ NOT NULL,
  last_seen_at TIMESTAMPTZ NOT NULL,
  cycle BIGINT NOT NULL CHECK (cycle >= 0),
  restored_positions INTEGER NOT NULL CHECK (restored_positions >= 0),
  restored_closed_outcomes BIGINT NOT NULL CHECK (restored_closed_outcomes >= 0),
  learner_samples BIGINT NOT NULL CHECK (learner_samples >= 0),
  candidate_observations BIGINT NOT NULL CHECK (candidate_observations >= 0),
  local_roundtrips_imported BIGINT NOT NULL CHECK (local_roundtrips_imported >= 0),
  new_closed_outcomes BIGINT NOT NULL CHECK (new_closed_outcomes >= 0),
  directives_persisted BIGINT NOT NULL CHECK (directives_persisted >= 0),
  last_error TEXT CHECK (last_error IS NULL OR length(last_error) <= 160),
  PRIMARY KEY (account_id,instance_id)
);
CREATE INDEX IF NOT EXISTS paper_runtime_heartbeats_last_seen_idx
  ON paper_runtime_heartbeats(last_seen_at DESC);
