-- Research-only Jito landing experiment assignments and finalized outcomes.
-- This schema is not connected to the LIVE sender or PAPER execution path.
CREATE TABLE IF NOT EXISTS jito_landing_experiment_assignments (
    assignment_id UUID PRIMARY KEY,
    matched_pair_id TEXT NOT NULL,
    opportunity_id TEXT NOT NULL UNIQUE,
    mint TEXT NOT NULL,
    market_context_sha256 TEXT NOT NULL CHECK (market_context_sha256 ~ '^[0-9a-f]{64}
    arm TEXT NOT NULL CHECK (arm IN ('treatment','control')),
    route TEXT NOT NULL,
    region TEXT NOT NULL,
    urgency TEXT NOT NULL,
    regime TEXT NOT NULL,
    assignment_method TEXT NOT NULL
        CHECK (assignment_method = 'randomized_pre_execution'),
    observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
    assignment_sha256 TEXT NOT NULL CHECK (assignment_sha256 ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (matched_pair_id, arm)
);

CREATE TABLE IF NOT EXISTS jito_landing_experiment_observations (
    assignment_id UUID PRIMARY KEY
        REFERENCES jito_landing_experiment_assignments(assignment_id),
    trade_id TEXT NOT NULL UNIQUE
        REFERENCES live_closed_trade_outcomes(trade_id),
    landing_status TEXT NOT NULL
        CHECK (landing_status IN ('finalized_landed','confirmed_not_landed')),
    landed BOOLEAN NOT NULL,
    bundle_id TEXT CHECK (bundle_id IS NULL OR bundle_id ~ '^[0-9a-fA-F]{64}$'),
    landed_slot BIGINT,
    observed_jito_tip_lamports BIGINT NOT NULL CHECK (observed_jito_tip_lamports >= 0),
    realized_net_pnl_lamports BIGINT NOT NULL,
    pnl_basis TEXT NOT NULL CHECK (pnl_basis = 'all_in_sealed_net_lamports'),
    manifest_digest TEXT NOT NULL
        REFERENCES trade_cost_manifests(manifest_digest),
    landing_evidence JSONB NOT NULL,
    landing_evidence_sha256 TEXT NOT NULL CHECK (landing_evidence_sha256 ~ '^[0-9a-f]{64}$'),
    evidence_sha256 TEXT NOT NULL UNIQUE CHECK (evidence_sha256 ~ '^[0-9a-f]{64}$'),
    reconciled_at_ms BIGINT NOT NULL CHECK (reconciled_at_ms > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (
        (landing_status = 'finalized_landed' AND landed IS TRUE
         AND landed_slot IS NOT NULL AND landed_slot > 0)
        OR
        (landing_status = 'confirmed_not_landed' AND landed IS FALSE AND landed_slot IS NULL)
    )
);

CREATE OR REPLACE FUNCTION verify_jito_landing_sealed_outcome()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    stored_net BIGINT;
    stored_digest TEXT;
BEGIN
    SELECT o.net_lamports, o.manifest_digest
      INTO stored_net, stored_digest
      FROM live_closed_trade_outcomes o
     WHERE o.trade_id = NEW.trade_id;
    IF NOT FOUND
       OR stored_net IS DISTINCT FROM NEW.realized_net_pnl_lamports
       OR stored_digest IS DISTINCT FROM NEW.manifest_digest THEN
        RAISE EXCEPTION 'jito_landing_outcome_not_bound_to_sealed_trade';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS jito_landing_sealed_outcome_guard
    ON jito_landing_experiment_observations;
CREATE TRIGGER jito_landing_sealed_outcome_guard
    BEFORE INSERT ON jito_landing_experiment_observations
    FOR EACH ROW EXECUTE FUNCTION verify_jito_landing_sealed_outcome();

CREATE OR REPLACE FUNCTION reject_jito_landing_evidence_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'jito_landing_experiment_evidence_is_immutable';
END;
$$;

DROP TRIGGER IF EXISTS jito_landing_assignments_immutable
    ON jito_landing_experiment_assignments;
CREATE TRIGGER jito_landing_assignments_immutable
    BEFORE UPDATE OR DELETE ON jito_landing_experiment_assignments
    FOR EACH ROW EXECUTE FUNCTION reject_jito_landing_evidence_mutation();

DROP TRIGGER IF EXISTS jito_landing_observations_immutable
    ON jito_landing_experiment_observations;
CREATE TRIGGER jito_landing_observations_immutable
    BEFORE UPDATE OR DELETE ON jito_landing_experiment_observations
    FOR EACH ROW EXECUTE FUNCTION reject_jito_landing_evidence_mutation();

CREATE INDEX IF NOT EXISTS jito_landing_observations_status_slot_idx
    ON jito_landing_experiment_observations(landing_status, landed_slot);
),
    arm TEXT NOT NULL CHECK (arm IN ('treatment','control')),
    route TEXT NOT NULL,
    region TEXT NOT NULL,
    urgency TEXT NOT NULL,
    regime TEXT NOT NULL,
    assignment_method TEXT NOT NULL
        CHECK (assignment_method = 'randomized_pre_execution'),
    observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
    assignment_sha256 TEXT NOT NULL CHECK (assignment_sha256 ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (opportunity_id, arm)
);

CREATE TABLE IF NOT EXISTS jito_landing_experiment_observations (
    assignment_id UUID PRIMARY KEY
        REFERENCES jito_landing_experiment_assignments(assignment_id),
    trade_id TEXT NOT NULL UNIQUE
        REFERENCES live_closed_trade_outcomes(trade_id),
    landing_status TEXT NOT NULL
        CHECK (landing_status IN ('finalized_landed','confirmed_not_landed')),
    landed BOOLEAN NOT NULL,
    bundle_id TEXT CHECK (bundle_id IS NULL OR bundle_id ~ '^[0-9a-fA-F]{64}$'),
    landed_slot BIGINT,
    observed_jito_tip_lamports BIGINT NOT NULL CHECK (observed_jito_tip_lamports >= 0),
    realized_net_pnl_lamports BIGINT NOT NULL,
    pnl_basis TEXT NOT NULL CHECK (pnl_basis = 'all_in_sealed_net_lamports'),
    manifest_digest TEXT NOT NULL
        REFERENCES trade_cost_manifests(manifest_digest),
    landing_evidence JSONB NOT NULL,
    landing_evidence_sha256 TEXT NOT NULL CHECK (landing_evidence_sha256 ~ '^[0-9a-f]{64}$'),
    evidence_sha256 TEXT NOT NULL UNIQUE CHECK (evidence_sha256 ~ '^[0-9a-f]{64}$'),
    reconciled_at_ms BIGINT NOT NULL CHECK (reconciled_at_ms > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (
        (landing_status = 'finalized_landed' AND landed IS TRUE
         AND landed_slot IS NOT NULL AND landed_slot > 0)
        OR
        (landing_status = 'confirmed_not_landed' AND landed IS FALSE AND landed_slot IS NULL)
    )
);

CREATE OR REPLACE FUNCTION verify_jito_landing_sealed_outcome()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    stored_net BIGINT;
    stored_digest TEXT;
BEGIN
    SELECT o.net_lamports, o.manifest_digest
      INTO stored_net, stored_digest
      FROM live_closed_trade_outcomes o
     WHERE o.trade_id = NEW.trade_id;
    IF NOT FOUND
       OR stored_net IS DISTINCT FROM NEW.realized_net_pnl_lamports
       OR stored_digest IS DISTINCT FROM NEW.manifest_digest THEN
        RAISE EXCEPTION 'jito_landing_outcome_not_bound_to_sealed_trade';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS jito_landing_sealed_outcome_guard
    ON jito_landing_experiment_observations;
CREATE TRIGGER jito_landing_sealed_outcome_guard
    BEFORE INSERT ON jito_landing_experiment_observations
    FOR EACH ROW EXECUTE FUNCTION verify_jito_landing_sealed_outcome();

CREATE OR REPLACE FUNCTION reject_jito_landing_evidence_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'jito_landing_experiment_evidence_is_immutable';
END;
$$;

DROP TRIGGER IF EXISTS jito_landing_assignments_immutable
    ON jito_landing_experiment_assignments;
CREATE TRIGGER jito_landing_assignments_immutable
    BEFORE UPDATE OR DELETE ON jito_landing_experiment_assignments
    FOR EACH ROW EXECUTE FUNCTION reject_jito_landing_evidence_mutation();

DROP TRIGGER IF EXISTS jito_landing_observations_immutable
    ON jito_landing_experiment_observations;
CREATE TRIGGER jito_landing_observations_immutable
    BEFORE UPDATE OR DELETE ON jito_landing_experiment_observations
    FOR EACH ROW EXECUTE FUNCTION reject_jito_landing_evidence_mutation();

CREATE INDEX IF NOT EXISTS jito_landing_observations_status_slot_idx
    ON jito_landing_experiment_observations(landing_status, landed_slot);
