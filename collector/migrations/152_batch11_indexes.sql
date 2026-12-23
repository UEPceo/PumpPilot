-- Batch 11 (2026-12-23): indexes for tier-first hot-sibling claim,
-- cross-wallet transfer-out wash and launch-repair retention.
-- Concurrent multi-index migration (see collector/migrate.py).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_decoded_sources_mint_relation_received
  ON collector_decoded_event_sources (mint, received_at DESC)
  INCLUDE (signature, program_id, provider_id)
  WHERE relation IN ('bought','sold');
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_funding_links_transfer_out_dual
  ON collector_wallet_funding_links (source_wallet, asset_mint, observed_at DESC)
  WHERE provider_agreement_count >= 2 AND transfer_kind = 'spl_token';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_launch_repair_updated
  ON launch_repair_progress (updated_at);
