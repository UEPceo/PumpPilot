-- Durable push-notification registration and outbox.
-- Events are emitted only after the authoritative ledger commits a full close.
-- FCM credentials and device tokens are never stored in source control.
CREATE TABLE IF NOT EXISTS push_notification_devices (
    device_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    installation_id TEXT NOT NULL,
    fcm_token TEXT NOT NULL,
    platform TEXT NOT NULL DEFAULT 'android' CHECK (platform = 'android'),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, installation_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS push_notification_devices_fcm_token_uidx
    ON push_notification_devices (fcm_token);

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

CREATE TABLE IF NOT EXISTS push_notification_deliveries (
    event_id UUID NOT NULL REFERENCES push_notification_outbox(event_id) ON DELETE CASCADE,
    device_id UUID NOT NULL REFERENCES push_notification_devices(device_id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('sent', 'retry', 'invalid_token', 'failed')),
    provider_message_id TEXT,
    error_code TEXT,
    attempted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, device_id)
);
