-- Sealed trade cost manifests + outcome v2 (audit 2.3).
-- net = gross - success_cost - failed_cost - rent_loss, sealed only
-- with a complete attempt set and resolved rent. Learning consumes
-- only outcome_version=2 rows with a sealed manifest digest.
ALTER TABLE paper_attempt_costs
    ADD COLUMN IF NOT EXISTS signature TEXT,
    ADD COLUMN IF NOT EXISTS leg TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS paper_attempt_costs_signature_idx
    ON paper_attempt_costs(signature) WHERE signature IS NOT NULL;

CREATE TABLE IF NOT EXISTS trade_cost_manifests (
    trade_id TEXT PRIMARY KEY,
    account_id UUID,
    schema_version INTEGER NOT NULL DEFAULT 2 CHECK (schema_version = 2),
    sealed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    manifest_digest TEXT NOT NULL UNIQUE CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    manifest JSONB NOT NULL,
    attempt_count INTEGER NOT NULL CHECK (attempt_count > 0),
    gross_lamports BIGINT NOT NULL,
    success_cost_lamports BIGINT NOT NULL CHECK (success_cost_lamports >= 0),
    failed_cost_lamports BIGINT NOT NULL CHECK (failed_cost_lamports >= 0),
    rent_loss_lamports BIGINT NOT NULL CHECK (rent_loss_lamports >= 0),
    net_lamports BIGINT NOT NULL,
    entry_notional_lamports BIGINT NOT NULL CHECK (entry_notional_lamports > 0),
    CHECK (net_lamports = gross_lamports - success_cost_lamports
           - failed_cost_lamports - rent_loss_lamports)
);

ALTER TABLE paper_edge_outcomes
    ADD COLUMN IF NOT EXISTS outcome_version INTEGER NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS manifest_digest TEXT,
    ADD COLUMN IF NOT EXISTS gross_lamports BIGINT,
    ADD COLUMN IF NOT EXISTS success_cost_lamports BIGINT,
    ADD COLUMN IF NOT EXISTS failed_cost_lamports BIGINT,
    ADD COLUMN IF NOT EXISTS rent_loss_lamports BIGINT,
    ADD COLUMN IF NOT EXISTS net_lamports BIGINT;

-- Sealed manifests and attempt costs are immutable evidence.
CREATE OR REPLACE FUNCTION reject_sealed_cost_mutation() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'sealed_cost_evidence_immutable';
END;
$$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS trade_cost_manifests_immutable ON trade_cost_manifests;
CREATE TRIGGER trade_cost_manifests_immutable
    BEFORE UPDATE OR DELETE ON trade_cost_manifests
    FOR EACH ROW EXECUTE FUNCTION reject_sealed_cost_mutation();
DROP TRIGGER IF EXISTS paper_attempt_costs_immutable ON paper_attempt_costs;
CREATE TRIGGER paper_attempt_costs_immutable
    BEFORE UPDATE OR DELETE ON paper_attempt_costs
    FOR EACH ROW EXECUTE FUNCTION reject_sealed_cost_mutation();
