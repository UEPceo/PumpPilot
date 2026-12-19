-- Audit v2 acceptance instrumentation (2026-12-19): quote attempts
-- (venue/source/outcome/age/fetch/lock_wait/quote_id, reuse, throttle,
-- poller-vs-endpoint duplicates) and hot activity cycle latencies,
-- persisted across api/collector processes. Bounded by 7-day prune in
-- collector/acceptance.py. Observational only; authorizes nothing.
CREATE TABLE IF NOT EXISTS collector_acceptance_events (
    id BIGSERIAL PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    kind TEXT NOT NULL CHECK (kind IN ('quote_attempt', 'hot_activity_cycle')),
    mint TEXT,
    venue TEXT,
    source TEXT,
    outcome TEXT,
    quote_id BIGINT,
    age_ms BIGINT,
    fetch_ms BIGINT,
    lock_wait_ms BIGINT,
    reused BOOLEAN,
    duplicate BOOLEAN,
    detail JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS collector_acceptance_events_recorded_idx
    ON collector_acceptance_events (recorded_at DESC);
CREATE INDEX IF NOT EXISTS collector_acceptance_events_kind_recorded_idx
    ON collector_acceptance_events (kind, recorded_at DESC);
