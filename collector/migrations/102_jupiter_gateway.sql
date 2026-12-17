-- Shared Jupiter pacing gateway (audit 2.5): one rate, one priority
-- order (exit > entry > ladder > background) and one 429 cooldown
-- across api and collector processes.
CREATE TABLE IF NOT EXISTS jupiter_gateway_state (
    id smallint PRIMARY KEY CHECK (id = 1),
    next_slot_at timestamptz NOT NULL DEFAULT now(),
    cooldown_until timestamptz NOT NULL DEFAULT '-infinity',
    rate_limit_events bigint NOT NULL DEFAULT 0,
    grants_exit bigint NOT NULL DEFAULT 0,
    grants_entry bigint NOT NULL DEFAULT 0,
    grants_ladder bigint NOT NULL DEFAULT 0,
    grants_background bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO jupiter_gateway_state (id) VALUES (1) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS jupiter_gateway_queue (
    ticket_id bigserial PRIMARY KEY,
    priority smallint NOT NULL CHECK (priority BETWEEN 0 AND 3),
    caller text NOT NULL CHECK (caller ~ '^[a-z][a-z0-9_]{0,31}$'),
    enqueued_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS jupiter_gateway_queue_priority_idx
    ON jupiter_gateway_queue (priority, enqueued_at);
