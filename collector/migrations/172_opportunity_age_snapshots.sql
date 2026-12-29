-- Continuous opportunity-age snapshots (latency block, objectives 3
-- and 6, 2026-12-29). Design in docs/OPPORTUNITY_AGE.md.
--
-- Why: the latency census (2026-12-28) and the 2026-12-29 phase-0
-- measurement both had to reconstruct opportunity age ad hoc from
-- paper_candidate_queue.readiness_evidence: the per-evaluation
-- evidence_dispersion (migration 166 era) is persisted, but nothing
-- aggregates it over time. At phase-0 measurement, evaluations ran
-- with a snapshot piece p50 173 s / p90 ~3.9 h old and 72.8 % of them
-- had a snapshot older than the 75 s freshness gate -- a fact nobody
-- could see without hand-rolled SQL. This table is the standing
-- series: one row per sampling run of collector/opportunity_age.py.
--
-- What this is not: an authorization path. shadow_authorizes is
-- pinned FALSE by CHECK, exactly like the graduated/perps shadows
-- and the desync episodes; nothing reads this table to decide
-- anything. It records ages and the executable-simultaneity share
-- (sell quote available AND every dated piece inside the freshness
-- gate at evaluation time) so temporal advantage is measured
-- against real execution availability, not provider connectivity.
--
-- Ages are stored twice on purpose: at evaluation (as persisted in
-- the evidence) and at snapshot time (stored age plus the row's own
-- staleness since updated_at) -- the second is the age of the
-- evidence the system would act on if it acted now.

CREATE TABLE IF NOT EXISTS collector_opportunity_age_snapshots (
  id BIGSERIAL PRIMARY KEY,
  sampled_at TIMESTAMPTZ NOT NULL,
  candidates_total INTEGER NOT NULL CHECK (candidates_total >= 0),
  candidates_with_evidence INTEGER NOT NULL
    CHECK (candidates_with_evidence >= 0
           AND candidates_with_evidence <= candidates_total),
  freshness_gate_ms INTEGER NOT NULL CHECK (freshness_gate_ms > 0),
  -- Per-piece age quantiles at evaluation time:
  -- {"<piece>": {"n": int, "p50_ms": float, "p90_ms": float}, ...}
  piece_age_quantiles JSONB NOT NULL DEFAULT '{}'::jsonb,
  max_age_eval_p50_ms DOUBLE PRECISION,
  max_age_eval_p90_ms DOUBLE PRECISION,
  max_age_snapshot_p50_ms DOUBLE PRECISION,
  max_age_snapshot_p90_ms DOUBLE PRECISION,
  stale_fraction_snapshot DOUBLE PRECISION
    CHECK (stale_fraction_snapshot IS NULL
           OR (stale_fraction_snapshot >= 0 AND stale_fraction_snapshot <= 1)),
  simultaneous_executable_count INTEGER NOT NULL DEFAULT 0
    CHECK (simultaneous_executable_count >= 0),
  simultaneous_executable_fraction DOUBLE PRECISION
    CHECK (simultaneous_executable_fraction IS NULL
           OR (simultaneous_executable_fraction >= 0
               AND simultaneous_executable_fraction <= 1)),
  desync_overlap BOOLEAN NOT NULL DEFAULT FALSE,
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS collector_opportunity_age_snapshots_sampled_idx
  ON collector_opportunity_age_snapshots (sampled_at DESC);
