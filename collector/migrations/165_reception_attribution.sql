-- Reception-time mint attribution index for PumpSwap log
-- notifications (batch 61, 2026-12-28; design in
-- docs/RECEPTION_ATTRIBUTION_BATCH61.md and
-- collector/reception_attribution.py).
--
-- Batch 60 measured the M3 graduated shadow's binding constraint:
-- dual-provider reconciled flow absent in 442/449 evaluations
-- (~1.6% present), because PumpSwap trades of mints outside the
-- candidate queue are never hydrated or decoded -- every decode
-- claim phase is funnel-guided, and the pending pool
-- (collector_raw_notifications) carried no mint attribution
-- before decode, so off-queue signatures could not be selected.
--
-- The attribution already crosses the door in the log payload:
-- the PumpSwap AMM emits its Anchor Buy/Sell events as
-- `Program data:` lines carrying the pool pubkey, and its
-- CreatePool events carry base/quote mints and the pool
-- directly. This table is the light index built from those
-- events at reception (no transaction decode, no provider
-- calls): one row per (signature, provider, pool touched).
--
-- It is a SELECTION index only, never evidence: nothing reads
-- it on an authorization path, the curve PAPER route is
-- untouched, and the evidence for any mint remains the
-- dual-provider decoded event set the unchanged decode path
-- produces. `confidence` records how the row was derived:
-- 'direct' (the event itself carried the mints) or
-- 'pool_mapped' (the mint still has to be resolved through the
-- in-house pool->mint map when the row is used). Rows are
-- pruned by the claim loop past a bounded retention window;
-- the index only serves selection of recent pending rows.

CREATE TABLE IF NOT EXISTS collector_reception_attributions (
  signature TEXT NOT NULL CHECK (length(signature) BETWEEN 1 AND 128),
  provider_id TEXT NOT NULL CHECK (length(provider_id) BETWEEN 1 AND 64),
  program_id TEXT NOT NULL CHECK (length(program_id) BETWEEN 1 AND 64),
  pool_address TEXT NOT NULL CHECK (length(pool_address) BETWEEN 1 AND 128),
  base_mint TEXT CHECK (base_mint IS NULL OR length(base_mint) BETWEEN 1 AND 128),
  quote_mint TEXT CHECK (quote_mint IS NULL OR length(quote_mint) BETWEEN 1 AND 128),
  mint TEXT CHECK (mint IS NULL OR length(mint) BETWEEN 1 AND 128),
  method TEXT NOT NULL CHECK (method IN ('trade_event_pool', 'create_pool_event')),
  confidence TEXT NOT NULL CHECK (confidence IN ('direct', 'pool_mapped')),
  slot BIGINT NOT NULL,
  received_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (signature, provider_id, pool_address)
);

-- The claim phase scans the recent window first (received_at
-- index), then resolves a bounded set of pools (pool index).
CREATE INDEX IF NOT EXISTS collector_reception_attributions_received_idx
  ON collector_reception_attributions (received_at DESC);
CREATE INDEX IF NOT EXISTS collector_reception_attributions_pool_idx
  ON collector_reception_attributions (pool_address);
