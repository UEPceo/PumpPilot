-- Only promote rows whose creator, slot and timestamp are corroborated by
-- the canonical decoded create instruction and its actual on-chain blockTime.
-- First-seen trade rows and receive-time fallbacks remain partial.
UPDATE token_launches AS launch
SET completeness = 'complete'
WHERE launch.completeness = 'partial'
  AND launch.program_id = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P'
  AND launch.creator IS NOT NULL
  AND launch.created_slot IS NOT NULL
  AND launch.created_at IS NOT NULL
  AND EXISTS (
    SELECT 1
    FROM collector_decoded_events AS event
    WHERE event.mint = launch.mint
      AND event.relation = 'created'
      AND event.program_id = launch.program_id
      AND event.actor_wallet = launch.creator
      AND event.slot = launch.created_slot
      AND event.observed_at = launch.created_at
  );
