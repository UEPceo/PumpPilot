-- Extend the isolated localnet candidate queue with an explicit Pump bonding-curve route.
-- Keep route identity typed: pool_address is PumpSwap-only; bonding_curve_address is Pump-only.
-- Localnet evidence never authorizes Mainnet execution.
ALTER TABLE paper_localnet_candidate_intents
  DROP CONSTRAINT IF EXISTS paper_localnet_candidate_intents_route_venue_check;

ALTER TABLE paper_localnet_candidate_intents
  ADD CONSTRAINT paper_localnet_candidate_intents_route_venue_check
  CHECK (route_venue IN ('pumpswap','pump'));

ALTER TABLE paper_localnet_candidate_intents
  ALTER COLUMN pool_address DROP NOT NULL;

ALTER TABLE paper_localnet_candidate_intents
  ADD COLUMN IF NOT EXISTS bonding_curve_address TEXT;

ALTER TABLE paper_localnet_candidate_intents
  ADD CONSTRAINT paper_localnet_candidate_intents_route_address_check
  CHECK (
    (route_venue='pumpswap'
      AND pool_address IS NOT NULL
      AND length(pool_address) BETWEEN 32 AND 44
      AND bonding_curve_address IS NULL)
    OR
    (route_venue='pump'
      AND pool_address IS NULL
      AND bonding_curve_address IS NOT NULL
      AND length(bonding_curve_address) BETWEEN 32 AND 44)
  );

COMMENT ON COLUMN paper_localnet_candidate_intents.bonding_curve_address IS
  'Pump bonding-curve PDA for route_venue=pump; never overloaded into pool_address.';
