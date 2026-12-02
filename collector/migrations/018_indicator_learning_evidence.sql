-- Persist the indicator vector that produced each paper entry beside its reconciled outcome.
-- Historical outcomes remain NULL and are never backfilled with invented features.
ALTER TABLE paper_edge_outcomes
  ADD COLUMN IF NOT EXISTS indicator_features JSONB;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'paper_edge_outcomes_indicator_features_check'
  ) THEN
    ALTER TABLE paper_edge_outcomes
      ADD CONSTRAINT paper_edge_outcomes_indicator_features_check
      CHECK (
        indicator_features IS NULL OR CASE
          WHEN jsonb_typeof(indicator_features) = 'object'
            AND jsonb_typeof(indicator_features->'values') = 'array'
          THEN jsonb_array_length(indicator_features->'values') = 16
            AND indicator_features->>'version' = '1'
          ELSE FALSE
        END
      );
  END IF;
END $$;
