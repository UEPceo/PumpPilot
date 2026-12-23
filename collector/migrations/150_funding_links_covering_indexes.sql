-- Batch 8 (2026-12-23): hyperactive-creator funding probes.
-- The existing (source_wallet, observed_at) /
-- (destination_wallet, observed_at) indexes are not covering for
-- the related-set UNION branches or the membership EXISTS probes:
-- every candidate pair cost a heap fetch to read the other wallet
-- and provider_agreement_count, and the branch DISTINCT ... LIMIT
-- 2001 probes could not stop early on index order alone. Partial
-- covering indexes over dual-agreement rows only (the only rows
-- any related-set query reads) make both directions index-only.
-- Created concurrently by collector.migrate; do not wrap in a
-- transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_funding_links_source_dest_dual
    ON collector_wallet_funding_links (source_wallet, destination_wallet)
    WHERE provider_agreement_count >= 2;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_funding_links_dest_source_dual
    ON collector_wallet_funding_links (destination_wallet, source_wallet)
    WHERE provider_agreement_count >= 2;
