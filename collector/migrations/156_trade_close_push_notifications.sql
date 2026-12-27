-- Durable ntfy notification outbox.
-- A single private ntfy topic is configured server-side; no Android token registry
-- or Firebase project is needed. Events are inserted by authoritative close ledgers.
CREATE TABLE IF NOT EXISTS push_notification_outbox (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    source_mode TEXT NOT NULL CHECK (source_mode IN ('paper', 'live')),
    event_type TEXT NOT NULL CHECK (event_type = 'trade_closed'),
    trade_id TEXT NOT NULL,
    token_mint TEXT NOT NULL,
    network TEXT NOT NULL,
    realized_net_pnl NUMERIC(38,18) NOT NULL,
    pnl_currency TEXT NOT NULL,
    pnl_is_reconciled BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'sent', 'dead')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_at TIMESTAMPTZ,
    sent_at TIMESTAMPTZ,
    last_error_code TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_mode, trade_id, event_type),
    CHECK (pnl_is_reconciled = TRUE)
);

CREATE INDEX IF NOT EXISTS push_notification_outbox_pending_idx
    ON push_notification_outbox (available_at, created_at)
    WHERE status IN ('pending', 'processing');
