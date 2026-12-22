-- Global per-provider RPC pacing (2026-12-22): the in-process
-- limiter in collector/rpc_rate_limit.py only orders callers inside
-- one process, so api + collector could each grant the full
-- free-tier ceiling (40 slots/min/provider at 1.5 s) and double the
-- rate against the provider. One row per provider holds the shared
-- next-slot time and the shared 429 cooldown; every locally granted
-- slot atomically claims this row (conditional upsert) before the
-- RPC is sent, and a database error fails closed instead of falling
-- back to per-process pacing. Rows are tiny and never deleted: a
-- provider that stops being called simply keeps a due timestamp.
CREATE TABLE IF NOT EXISTS rpc_provider_pacing (
    provider_id TEXT PRIMARY KEY
        CHECK (length(provider_id) BETWEEN 1 AND 128),
    next_request_at TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
    cooldown_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
    consecutive_429_events INTEGER NOT NULL DEFAULT 0
        CHECK (consecutive_429_events >= 0),
    last_429_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
