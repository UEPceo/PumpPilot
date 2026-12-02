-- Durable global GeckoTerminal pacing and single-claim semantics across restarts.
CREATE TABLE IF NOT EXISTS collector_provider_rate_limits (
  provider TEXT PRIMARY KEY,
  next_request_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO collector_provider_rate_limits(provider,next_request_at)
VALUES('geckoterminal',now())
ON CONFLICT(provider) DO NOTHING;

