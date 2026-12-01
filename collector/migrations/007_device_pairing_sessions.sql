CREATE TABLE IF NOT EXISTS collector_pairing_codes (
  id UUID PRIMARY KEY,
  code_hash TEXT NOT NULL UNIQUE,
  scopes TEXT[] NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL,
  used_at TIMESTAMPTZ,
  CHECK (cardinality(scopes) > 0)
);
CREATE INDEX IF NOT EXISTS collector_pairing_codes_expiry_idx
  ON collector_pairing_codes(expires_at) WHERE used_at IS NULL;

CREATE TABLE IF NOT EXISTS collector_device_sessions (
  session_id UUID PRIMARY KEY,
  device_id TEXT NOT NULL,
  refresh_token_hash TEXT NOT NULL UNIQUE,
  scopes TEXT[] NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL,
  last_used_at TIMESTAMPTZ,
  revoked_at TIMESTAMPTZ,
  CHECK (length(device_id) BETWEEN 1 AND 128),
  CHECK (cardinality(scopes) > 0)
);
CREATE INDEX IF NOT EXISTS collector_device_sessions_device_idx
  ON collector_device_sessions(device_id,created_at DESC);
