-- Keep the recent-token candidate preselection bounded as event and graph history grows.
CREATE INDEX IF NOT EXISTS collector_decoded_received_time_mint_idx
  ON collector_decoded_events (received_at DESC, mint)
  INCLUDE (observed_at, slot);

CREATE INDEX IF NOT EXISTS wallet_graph_evidence_edge_id_idx
  ON wallet_graph_evidence (edge_id);
