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
    WHERE signature IS NOT NULL AND status IN ('broadcast','unknown');
