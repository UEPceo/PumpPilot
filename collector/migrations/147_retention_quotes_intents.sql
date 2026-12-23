-- Batch 5 retention (2026-12-23): terminal localnet intents and the
-- three quote tables age out at 30 d in collector.derived_retention
-- bounded batches; acceptance events at 7 d in the same loop.
--
-- PumpSwap quotes are append-only by trigger (migration 043), which
-- also blocked retention DELETEs forever. Relax exactly one case:
-- DELETE of a row older than 30 d (the retention floor, which no env
-- value can shorten). UPDATEs and younger DELETEs still raise, so
-- quote evidence inside the window stays immutable.
CREATE OR REPLACE FUNCTION reject_pumpswap_quote_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' AND OLD.observed_at < now() - interval '30 days' THEN
    RETURN OLD;
  END IF;
  RAISE EXCEPTION 'pumpfun_pumpswap_quotes_are_append_only';
END;
$$;

-- Age index for the terminal-intent retention batch (partial, so it
-- only carries rows retention may delete). The intents table is
-- bounded by PAPER trades, so a plain build is short; quote-table
-- observed_at indexes need CREATE INDEX CONCURRENTLY registered in
-- collector/migrate.py and are deliberately not built here.
CREATE INDEX IF NOT EXISTS idx_localnet_intents_terminal_completed
  ON paper_localnet_candidate_intents (completed_at)
  WHERE status IN ('completed','failed','expired')
    AND completed_at IS NOT NULL;
