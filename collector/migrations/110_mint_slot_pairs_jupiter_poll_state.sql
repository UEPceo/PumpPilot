-- Reachability layer (2026-12-17): the dual-verified mint/slot pair set
-- lived only in collector memory, so a restart (or a raw row evicted
-- from the saturated live decode queue) left launch-window coverage
-- waiting on decode rows nothing claimed pair-exactly. Persist the
-- proven pairs; completeness still requires every pair terminal from
-- both providers (fail-closed, negative proof unchanged).
CREATE TABLE IF NOT EXISTS collector_mint_slot_pairs (
    mint text NOT NULL,
    slot bigint NOT NULL,
    signature text NOT NULL,
    program_id text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (mint, slot, signature, program_id)
);
CREATE INDEX IF NOT EXISTS idx_mint_slot_pairs_signature_program
    ON collector_mint_slot_pairs (signature, program_id, slot);
CREATE INDEX IF NOT EXISTS idx_mint_slot_pairs_mint_slot
    ON collector_mint_slot_pairs (mint, slot);

-- Durable Jupiter route-quote outcome/backoff per mint. Failures were
-- an in-memory dict and the upstream errorCode was discarded, so no
-- Jupiter row had persisted since 2026-12-09 with no named cause and
-- every restart re-spent gateway turns on known no-route mints.
-- error_code is the sanitized upstream errorCode (character allowlist,
-- bounded length); no payloads, URLs or credentials are stored.
CREATE TABLE IF NOT EXISTS collector_jupiter_quote_poll_state (
    mint text PRIMARY KEY CHECK (length(mint) BETWEEN 32 AND 64),
    last_attempt_at timestamptz NOT NULL,
    next_attempt_at timestamptz NOT NULL,
    consecutive_failures integer NOT NULL DEFAULT 0
        CHECK (consecutive_failures >= 0),
    last_outcome text NOT NULL CHECK (length(last_outcome) BETWEEN 1 AND 96),
    last_error_code text CHECK (
        last_error_code IS NULL OR length(last_error_code) BETWEEN 1 AND 64),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_jupiter_quote_poll_due
    ON collector_jupiter_quote_poll_state (next_attempt_at, last_attempt_at);
