-- Immutable quote evidence for graduated PumpSwap pools.
CREATE TABLE IF NOT EXISTS pumpfun_pumpswap_quotes (
  quote_id BIGSERIAL PRIMARY KEY,
  mint TEXT NOT NULL REFERENCES token_launches(mint),
  pool_address TEXT NOT NULL,
  slot BIGINT NOT NULL CHECK (slot > 0),
  quote_input_raw BIGINT NOT NULL CHECK (quote_input_raw > 0),
  quote_payload JSONB NOT NULL CHECK (jsonb_typeof(quote_payload)='object'),
  fee_provenance JSONB NOT NULL CHECK (jsonb_typeof(fee_provenance)='object'),
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS pumpfun_pumpswap_quotes_latest_idx
  ON pumpfun_pumpswap_quotes(mint,observed_at DESC,quote_id DESC);

CREATE OR REPLACE FUNCTION reject_pumpswap_quote_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'pumpfun_pumpswap_quotes_are_append_only';
END;
$$;
DROP TRIGGER IF EXISTS pumpfun_pumpswap_quotes_immutable ON pumpfun_pumpswap_quotes;
CREATE TRIGGER pumpfun_pumpswap_quotes_immutable
  BEFORE UPDATE OR DELETE ON pumpfun_pumpswap_quotes
  FOR EACH ROW EXECUTE FUNCTION reject_pumpswap_quote_mutation();
