-- Read model that joins immutable strategy observations to the later localnet-intent lifecycle.
-- The observation remains write-once; queue/worker state is derived from its linked intent row.
CREATE OR REPLACE VIEW paper_candidate_diagnostic_lifecycle AS
SELECT
  o.account_id,
  o.observation_id,
  o.mint,
  o.action,
  o.observed_at_ms,
  COALESCE(o.evidence->'decision_funnel', '{}'::jsonb) AS decision_funnel,
  (i.intent_id IS NOT NULL) AS localnet_intent_queued,
  COALESCE(i.status, 'not_queued') AS localnet_intent_status,
  i.intent_id AS localnet_intent_id,
  i.route_venue AS localnet_route_venue,
  i.created_at AS localnet_intent_created_at,
  i.updated_at AS localnet_intent_updated_at,
  (i.last_error IS NOT NULL) AS localnet_intent_has_error,
  FALSE AS localnet_intent_is_fill,
  FALSE AS live_execution_authorized
FROM paper_strategy_observations AS o
LEFT JOIN paper_localnet_candidate_intents AS i
  ON i.account_id = o.account_id
 AND i.observation_id = o.observation_id;

COMMENT ON VIEW paper_candidate_diagnostic_lifecycle IS
  'Read-only lifecycle projection. Strategy evidence stays immutable; localnet intent status is joined separately and never implies a fill or LIVE authorization.';
