-- Mint-scoped launch-slot coverage: dual getBlock agreement plus every
-- watched transaction touching the mint terminal from both providers.
-- Global slot coverage (every watched transaction in the block) never
-- completed against the free-tier decode ceiling.
CREATE TABLE IF NOT EXISTS collector_mint_slot_coverage (
    mint text NOT NULL,
    slot bigint NOT NULL,
    observed_by text[] NOT NULL,
    complete boolean NOT NULL DEFAULT FALSE,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    gap_reason text,
    PRIMARY KEY (mint, slot)
);
CREATE INDEX IF NOT EXISTS idx_mint_slot_coverage_incomplete
    ON collector_mint_slot_coverage (slot)
    WHERE complete = FALSE;
