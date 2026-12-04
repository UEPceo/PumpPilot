ALTER TABLE pumpfun_curve_quotes
  ADD COLUMN IF NOT EXISTS net_quote_payload JSONB;
ALTER TABLE pumpfun_curve_quotes
  ADD CONSTRAINT pumpfun_curve_net_quote_payload_object
  CHECK (net_quote_payload IS NULL OR jsonb_typeof(net_quote_payload)='object');
