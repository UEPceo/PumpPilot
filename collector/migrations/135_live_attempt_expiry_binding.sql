-- Durable transaction expiry binding for every signed Mainnet attempt.
-- execution_id is the stable attempt_id (one signed transaction per execution).
-- Legacy rows remain NULL and cannot be classified as confirmed_not_landed.
ALTER TABLE live_executions
    ADD COLUMN IF NOT EXISTS last_valid_block_height BIGINT;

ALTER TABLE live_executions
    ADD CONSTRAINT live_executions_last_valid_block_height_positive
    CHECK (last_valid_block_height IS NULL OR last_valid_block_height > 0);

CREATE INDEX IF NOT EXISTS live_executions_signed_expiry_idx
    ON live_executions(status, last_valid_block_height)
    WHERE signature IS NOT NULL AND status IN ('signed','simulated','broadcast','unknown');

-- Serialize active SELL attempts per BUY. A second exit cannot pass the
-- reservation boundary while the first signed attempt is unresolved.
CREATE UNIQUE INDEX IF NOT EXISTS live_one_active_sell_per_buy_idx
    ON live_executions(closes_execution_id)
    WHERE leg='sell'
      AND status IN ('planned','signed','simulated','broadcast','finalized','unknown');

CREATE OR REPLACE FUNCTION reject_live_attempt_expiry_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.last_valid_block_height IS NOT NULL
       AND NEW.last_valid_block_height IS DISTINCT FROM OLD.last_valid_block_height THEN
        RAISE EXCEPTION 'live_attempt_expiry_is_immutable';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS live_attempt_expiry_immutable ON live_executions;
CREATE TRIGGER live_attempt_expiry_immutable
    BEFORE UPDATE OF last_valid_block_height ON live_executions
    FOR EACH ROW EXECUTE FUNCTION reject_live_attempt_expiry_mutation();

-- A closed LIVE round trip is a separate immutable outcome, not a PAPER fill
-- and not a learner observation. It is written only after every signed attempt
-- has a complete cost manifest. Refundable rent remains separately reported.
CREATE TABLE IF NOT EXISTS live_closed_trade_outcomes (
    trade_id TEXT PRIMARY KEY REFERENCES trade_cost_manifests(trade_id),
    account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
    buy_execution_id UUID NOT NULL UNIQUE REFERENCES live_executions(execution_id),
    sell_execution_id UUID NOT NULL UNIQUE REFERENCES live_executions(execution_id),
    manifest_digest TEXT NOT NULL UNIQUE
        REFERENCES trade_cost_manifests(manifest_digest),
    gross_lamports BIGINT NOT NULL,
    net_lamports BIGINT NOT NULL,
    entry_notional_lamports BIGINT NOT NULL CHECK (entry_notional_lamports > 0),
    net_return_fraction DOUBLE PRECISION NOT NULL,
    rent_still_locked_lamports BIGINT NOT NULL CHECK (rent_still_locked_lamports >= 0),
    closed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (buy_execution_id <> sell_execution_id)
);

CREATE OR REPLACE FUNCTION reject_live_closed_trade_outcome_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'live_closed_trade_outcomes_are_immutable';
END;
$$;
DROP TRIGGER IF EXISTS live_closed_trade_outcomes_immutable
    ON live_closed_trade_outcomes;
CREATE TRIGGER live_closed_trade_outcomes_immutable
    BEFORE UPDATE OR DELETE ON live_closed_trade_outcomes
    FOR EACH ROW EXECUTE FUNCTION reject_live_closed_trade_outcome_mutation();
