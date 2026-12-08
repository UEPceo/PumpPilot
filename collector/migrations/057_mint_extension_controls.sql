-- Parsed Token-2022 mint controls. NULL means the account was not parsed,
-- which is different from a parsed observation that the control is absent.
ALTER TABLE collector_mint_authority_observations
  ADD COLUMN IF NOT EXISTS permanent_delegate BOOLEAN,
  ADD COLUMN IF NOT EXISTS transfer_hook_present BOOLEAN,
  ADD COLUMN IF NOT EXISTS default_frozen BOOLEAN,
  ADD COLUMN IF NOT EXISTS non_transferable BOOLEAN,
  ADD COLUMN IF NOT EXISTS transfer_fee_bps INTEGER,
  ADD COLUMN IF NOT EXISTS extensions_parse_status TEXT;

ALTER TABLE collector_mint_authority_observations
  DROP CONSTRAINT IF EXISTS collector_mint_extension_status_chk;
ALTER TABLE collector_mint_authority_observations
  ADD CONSTRAINT collector_mint_extension_status_chk
  CHECK (extensions_parse_status IS NULL OR extensions_parse_status IN (
    'spl_no_extensions', 'token2022_no_extensions', 'parsed', 'unparsed'
  ));

ALTER TABLE collector_mint_authority_observations
  DROP CONSTRAINT IF EXISTS collector_mint_transfer_fee_bps_chk;
ALTER TABLE collector_mint_authority_observations
  ADD CONSTRAINT collector_mint_transfer_fee_bps_chk
  CHECK (transfer_fee_bps IS NULL OR transfer_fee_bps BETWEEN 0 AND 10000);
