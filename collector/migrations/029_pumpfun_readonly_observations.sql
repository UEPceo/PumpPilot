-- Official pump.fun Developer API read-only portfolio observations.
-- API credentials remain in the collector environment; no wallet secrets are stored.
CREATE TABLE IF NOT EXISTS pumpfun_read_observations (
  observation_id BIGSERIAL PRIMARY KEY,
  wallet TEXT NOT NULL CHECK (length(wallet) BETWEEN 32 AND 44),
  endpoint TEXT NOT NULL CHECK (endpoint IN ('portfolio-summary')),
  status TEXT NOT NULL CHECK (status IN ('ok','error')),
  payload JSONB,
  rate_limit_remaining TEXT,
  request_id TEXT,
  degraded TEXT,
  error_code TEXT,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((status='ok' AND payload IS NOT NULL AND error_code IS NULL)
      OR (status='error' AND payload IS NULL AND error_code IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS pumpfun_read_observations_wallet_time_idx
  ON pumpfun_read_observations(wallet,fetched_at DESC);
