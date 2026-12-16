-- Distinct-provider count per wallet-graph edge (strategy evidence) probes
-- wallet_graph_evidence by edge_id; including provider_id keeps the count
-- index-only instead of fetching the heap per evidence row.
-- Built concurrently by collector.migrate; do not wrap in a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_wallet_graph_evidence_edge_provider
  ON wallet_graph_evidence (edge_id, provider_id);
