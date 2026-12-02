-- One-time nonces prevent replay of authenticated internal paper-runtime requests.
CREATE TABLE IF NOT EXISTS paper_internal_nonces (
  nonce TEXT PRIMARY KEY CHECK (length(nonce) BETWEEN 16 AND 128),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS paper_internal_nonces_expiry_idx
  ON paper_internal_nonces(expires_at);
