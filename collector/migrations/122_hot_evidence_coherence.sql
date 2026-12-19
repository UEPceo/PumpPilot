-- Hot-evidence coherence block (2026-12-19). One migration so the
-- census supply proof, the shared quote claim and the graph-evidence
-- key land atomically with the code that requires them; nothing here
-- lowers a threshold or spends provider quota.
--
-- 1. Census supply: each census row now records the supply it was
--    judged against. The API revalidates census_supply_raw = the
--    sample supply, distinct census witnesses, slot spread <= 32 and
--    accounted tolerance 0.50pp before the census may raise the
--    accounted bound. Rows written before this migration have NULL
--    and fail that revalidation closed until the next census.
ALTER TABLE collector_holder_sample_observations
  ADD COLUMN IF NOT EXISTS census_supply_raw NUMERIC;

-- 2. Shared quote claim: one atomic claim per mint in the shared
--    poll state, taken before any RPC by observe_curve_mint (curve
--    poller + decision endpoint) and by the PumpSwap loop, so the
--    producers can never spend dual-RPC grants on the same mint at
--    the same time. claim_expires_at is the claim TTL (fetch
--    timeout); last_attempt_source makes the hot due-override
--    source-aware (a decision-endpoint attempt reserves the poller
--    slot instead of being overridden early).
ALTER TABLE pump_quote_poll_state
  ADD COLUMN IF NOT EXISTS claim_token TEXT,
  ADD COLUMN IF NOT EXISTS claim_source TEXT,
  ADD COLUMN IF NOT EXISTS claim_expires_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS last_attempt_source TEXT;
CREATE INDEX IF NOT EXISTS pump_quote_poll_claim_expiry_idx
  ON pump_quote_poll_state(claim_expires_at)
  WHERE claim_expires_at IS NOT NULL;

-- 3. Graph evidence key: evidence identity is
--    (signature, event_index, program_id) per provider. The old
--    UNIQUE(signature, event_index) collapsed the two provider views
--    (and distinct programs sharing an event index) into one row
--    whose provider_id was overwritten by the last writer, so dual
--    A/B graph confirmation could never be proven from evidence.
ALTER TABLE wallet_graph_evidence
  ADD COLUMN IF NOT EXISTS program_id TEXT;
UPDATE wallet_graph_evidence e
   SET program_id = de.program_id
  FROM collector_decoded_events de
 WHERE de.signature = e.signature
   AND de.event_index = e.event_index
   AND e.program_id IS NULL;
ALTER TABLE wallet_graph_evidence
  DROP CONSTRAINT IF EXISTS wallet_graph_evidence_signature_event_index_key;
CREATE UNIQUE INDEX IF NOT EXISTS idx_wallet_graph_evidence_key_provider
  ON wallet_graph_evidence (signature, event_index, program_id, provider_id)
  WHERE program_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_wallet_graph_evidence_key
  ON wallet_graph_evidence (signature, event_index, program_id);
