-- Educational prior for the NetEdgeLearner, SHADOW ONLY (F1-F3,
-- design 2026-12-27, issue #500).
--
-- A prior is knowledge, not evidence: a small (kappa <= 10),
-- discounted, inseparably labelled belief built OFFLINE from
-- counterfactual shadow price paths. These two tables are the whole
-- persistence of the feature:
--
-- * paper_edge_prior_artifacts — versioned prior artifacts written
--   only by the operator-run constructor
--   (collector/build_bucket_prior.py). At most one row is 'active'
--   at a time (partial unique index). The daemon only ever READS
--   the active artifact through the ledger API.
-- * paper_edge_prior_shadow — the daemon's latest combined
--   (prior + real) estimate per bucket / pooled regime, always
--   stored next to the real-only assessment and always carrying
--   source = 'synthetic_prior' plus the provenance triple
--   (n_real, kappa_eff, prior_mean).
--
-- Nothing here is read by any authorization path: the learner's
-- ledger (paper_edge_outcomes) and the walk-forward graduation gate
-- have no route to these tables, and no column is added to them.
-- Retiring the active artifact (status <> 'active') returns the
-- system to exactly its pre-prior behaviour.

CREATE TABLE IF NOT EXISTS paper_edge_prior_artifacts (
  artifact_id BIGSERIAL PRIMARY KEY,
  version BIGINT NOT NULL UNIQUE CHECK (version > 0),
  source TEXT NOT NULL DEFAULT 'synthetic_prior' CHECK (source = 'synthetic_prior'),
  scope TEXT NOT NULL DEFAULT 'regime' CHECK (scope = 'regime'),
  -- NULL regime = pooled artifact seeding every regime identically
  -- (the only scope the current shadow data supports).
  regime SMALLINT CHECK (regime IS NULL OR regime BETWEEN 0 AND 255),
  -- kappa is the effective pseudo-sample size: a handful of trades,
  -- hard-capped at MIN_SAMPLES/3 of the learner so a prior alone can
  -- never reach the estimation minimum, let alone authorize.
  kappa SMALLINT NOT NULL CHECK (kappa BETWEEN 1 AND 10),
  pseudo_values JSONB NOT NULL CHECK (jsonb_typeof(pseudo_values) = 'array'),
  prior_mean DOUBLE PRECISION NOT NULL,
  dataset JSONB NOT NULL CHECK (jsonb_typeof(dataset) = 'object'),
  built_at_ms BIGINT NOT NULL CHECK (built_at_ms > 0),
  status TEXT NOT NULL DEFAULT 'active'
    CHECK (status IN ('active','superseded','retired','miscalibrated','expired')),
  status_reason TEXT
    CHECK (status_reason IS NULL OR length(status_reason) BETWEEN 1 AND 280),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Exactly one active artifact at a time.
CREATE UNIQUE INDEX IF NOT EXISTS paper_edge_prior_artifacts_one_active_idx
  ON paper_edge_prior_artifacts ((1)) WHERE status = 'active';

CREATE TABLE IF NOT EXISTS paper_edge_prior_shadow (
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  artifact_version BIGINT NOT NULL CHECK (artifact_version > 0),
  scope TEXT NOT NULL CHECK (scope IN ('bucket','regime')),
  regime SMALLINT NOT NULL CHECK (regime BETWEEN 0 AND 255),
  -- setup is set exactly for bucket rows; regime rows pool every
  -- bucket of the regime and carry NULL.
  setup INTEGER CHECK (setup IS NULL OR setup BETWEEN 0 AND 65535),
  source TEXT NOT NULL DEFAULT 'synthetic_prior' CHECK (source = 'synthetic_prior'),
  n_real INTEGER NOT NULL CHECK (n_real >= 0),
  kappa_eff DOUBLE PRECISION NOT NULL CHECK (kappa_eff >= 0),
  prior_mean DOUBLE PRECISION NOT NULL,
  prior_status TEXT NOT NULL CHECK (prior_status IN ('ok','miscalibrated','expired')),
  combined_action TEXT NOT NULL
    CHECK (combined_action IN ('AllowValidated','ReduceResearchOnly','Block')),
  combined_mean DOUBLE PRECISION,
  combined_lcb DOUBLE PRECISION,
  combined_sample_count INTEGER NOT NULL CHECK (combined_sample_count >= 0),
  real_only_action TEXT NOT NULL
    CHECK (real_only_action IN ('AllowValidated','ReduceResearchOnly','Block')),
  real_only_mean DOUBLE PRECISION,
  real_only_lcb DOUBLE PRECISION,
  -- A combined positive signal with enough real outcomes is a
  -- human-review trigger only; it authorizes nothing.
  signal_review BOOLEAN NOT NULL DEFAULT FALSE,
  observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((scope = 'regime') = (setup IS NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS paper_edge_prior_shadow_scope_idx
  ON paper_edge_prior_shadow (account_id, scope, regime, COALESCE(setup, -1));
