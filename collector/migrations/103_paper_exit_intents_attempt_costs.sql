-- Durable exit intents (audit 2.2) and attempt-cost manifest (2.3).
-- An exit directive is not a sale: state advances only on persisted
-- fills, partial fills are first-class, and a restart resumes from
-- the last durable state instead of re-emitting blindly.
CREATE TABLE IF NOT EXISTS paper_exit_intents (
    exit_intent_id TEXT PRIMARY KEY,
    account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
    position_id TEXT NOT NULL REFERENCES paper_positions(position_id),
    mint TEXT NOT NULL,
    reason TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'observed','exit_pending','submitted','filled_partial','filled','reconciled','failed'
    )),
    requested_fraction NUMERIC(10,6) NOT NULL CHECK (requested_fraction > 0 AND requested_fraction <= 1),
    filled_fraction NUMERIC(10,6) NOT NULL DEFAULT 0 CHECK (filled_fraction >= 0 AND filled_fraction <= 1),
    idempotency_key TEXT NOT NULL UNIQUE,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS paper_exit_intents_open_idx
    ON paper_exit_intents(account_id, state, updated_at)
    WHERE state NOT IN ('reconciled','failed');

-- Complete attempt manifest for all-in cost reconciliation. Unknown
-- outcomes are never stored as zero-cost: status must be proven.
CREATE TABLE IF NOT EXISTS paper_attempt_costs (
    trade_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'confirmed_success','confirmed_failure','confirmed_not_landed'
    )),
    manifest JSONB NOT NULL,
    evidence_sha256 TEXT NOT NULL CHECK (evidence_sha256 ~ '^[0-9a-f]{64}$'),
    realized_cost_lamports BIGINT NOT NULL CHECK (realized_cost_lamports >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (trade_id, attempt_id)
);
