"""Batch 58 (2026-12-27): fresh-create priority in the decode claim.

Diagnosis (batch 57b production follow-up): stage 1 (blockTime ->
launch registration) stayed at a ~42 s median even after launches
began registering inside the decode attempt, because the dominant
wait is the decode queue reaching the create's signature. A create
that misses the live queue (deferred at a full queue, stale-evicted,
or arrived during a collector restart) falls into the pending pool,
where the general claim ranks it in the last tier behind hot/pair
work and the phase itself yields to the saturated live queue.
Measured in production (2026-12-27): ~499 of ~682 full-payload rows
received in 900 s had never had a decode attempt; the identifiable
fresh-create pool inside 300 s was ~101 rows (~45% unattempted).

Batch 58 adds a third claim phase to reprocess_pending: bounded,
yield-exempt like coverage pairs and hot siblings, claiming pending
rows whose stored payload carries conclusive create evidence
(exact log elements for the decoder's 'created' instructions),
newest first, never-attempted first, inside a 300 s freshness
window. A signature is claimed when either provider row carries
the evidence, so a stubbed sibling is rescued by its full-payload
twin. Same gates, batch seal, semaphore and dual-provider decode
as every claim phase -- only the selection order changes.
"""
import inspect
import unittest

from collector import worker
from collector.decoder import SUPPORTED_RELATIONS


def _camelize(snake: str) -> str:
    return "".join(part.capitalize() for part in snake.split("_"))


class FreshCreateClaimSqlTests(unittest.TestCase):
    def test_sql_keeps_every_claim_gate(self):
        sql = worker.FRESH_CREATE_CLAIM_SQL
        for marker in (
            "decode_status IN ('pending','transaction_unavailable')",
            "retry_exhausted=FALSE",
            "decode_attempts < 20",
            "NOT (r.id = ANY($5::bigint[]))",
            "NOT (r.signature = ANY($6::text[]))",
            # Attempt backoff, same expression as the other phases.
            "LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))",
            "r.last_decode_attempt_at IS NULL",
        ):
            self.assertIn(marker, sql)

    def test_sql_window_prefilter_and_order(self):
        sql = worker.FRESH_CREATE_CLAIM_SQL
        # Freshness window and bounded prefilter are parameters.
        self.assertIn("r.received_at >= now() - ($3::int * interval '1 second')", sql)
        self.assertIn("LIMIT $4", sql)
        self.assertIn("LIMIT $1", sql)
        # Never-attempted rows first, then newest first.
        self.assertIn("ORDER BY (f.last_decode_attempt_at IS NULL) DESC,", sql)
        self.assertIn("f.received_at DESC, f.id DESC", sql)
        # Sibling rescue: claim every pending row of a signature
        # whose evidence appears on either provider row.
        self.assertIn("create_sigs AS MATERIALIZED", sql)
        self.assertIn("JOIN create_sigs cs ON cs.signature=f.signature", sql)

    def test_markers_mirror_decoder_created_instructions(self):
        created = {name for name, relation in SUPPORTED_RELATIONS.items()
                   if relation == "created"}
        self.assertEqual(created, {"create", "create_v2", "create_pool"})
        for name in created:
            self.assertIn(
                "Program log: Instruction: %s" % _camelize(name),
                worker._CREATE_LOG_MARKERS)
        # Legacy create carries the program's own log line, without
        # the runtime Instruction prefix.
        self.assertIn("Program log: Create", worker._CREATE_LOG_MARKERS)

    def test_markers_are_exact_elements_without_lookalikes(self):
        sql = worker.FRESH_CREATE_CLAIM_SQL
        for marker in worker._CREATE_LOG_MARKERS:
            self.assertIn("'[\"%s\"]'::jsonb" % marker, sql)
        # Exact-element equality is the precision mechanism: other
        # programs' create-like logs are different elements and
        # must not be smuggled into the marker set.
        for lookalike in ("CreateIdempotent", "CreateAccount",
                          "CreateAssociatedTokenAccount", "CreatePoolV2"):
            self.assertNotIn(lookalike, sql)
        # The predicate reads the logs array of the stored payload;
        # stub payloads have no such path and fail closed.
        self.assertIn(
            "r.raw_payload->'params'->'result'->'value'->'logs'", sql)


class FreshCreateClaimConfigTests(unittest.TestCase):
    def test_defaults_are_bounded(self):
        self.assertTrue(1 <= worker.FRESH_CREATE_CLAIM_BATCH <= 50)
        self.assertTrue(60 <= worker.FRESH_CREATE_CLAIM_WINDOW_SECONDS <= 900)
        self.assertTrue(100 <= worker.FRESH_CREATE_CLAIM_PREFILTER <= 5000)
        worker.validate_pending_retry_config()

    def test_validation_rejects_out_of_range(self):
        for field, bad in (
            ("FRESH_CREATE_CLAIM_BATCH", 0),
            ("FRESH_CREATE_CLAIM_BATCH", 51),
            ("FRESH_CREATE_CLAIM_WINDOW_SECONDS", 30),
            ("FRESH_CREATE_CLAIM_WINDOW_SECONDS", 901),
            ("FRESH_CREATE_CLAIM_PREFILTER", 99),
            ("FRESH_CREATE_CLAIM_PREFILTER", 5001),
        ):
            original = getattr(worker, field)
            setattr(worker, field, bad)
            try:
                with self.assertRaises(RuntimeError):
                    worker.validate_pending_retry_config()
            finally:
                setattr(worker, field, original)


class FreshCreateClaimWiringTests(unittest.TestCase):
    def test_phase_is_yield_exempt_and_runs_before_general_claim(self):
        src = inspect.getsource(worker.reprocess_pending)
        fresh = src.index("FRESH_CREATE_CLAIM_SQL")
        hot_sibling = src.index("HOT_SIBLING_CLAIM_SQL")
        general = src.index("PENDING_RETRY_CLAIM_SQL")
        coverage = src.index("COVERAGE_PAIR_CLAIM_SQL")
        # After coverage, before the yield-exempt hot-sibling phase
        # and before the general claim. The phase is not nested in
        # the retry_batch_limit conditional that gates the general
        # claim: it runs every cycle regardless of the yield.
        self.assertLess(coverage, fresh)
        self.assertLess(fresh, hot_sibling)
        self.assertLess(fresh, general)
        coverage_done = src.index("coverage_claimed = len(claimed)")
        self.assertNotIn("if retry_batch_limit", src[coverage_done:fresh])
        # Claimed through the same seal/active-registry helper.
        fresh_block = src[fresh:hot_sibling]
        self.assertIn("_claim_pending_rows(conn, fresh_rows, claimed)",
                      fresh_block)
        # The batch log line reports the phase separately.
        self.assertIn("fresh_create_claimed=%s", src)


if __name__ == "__main__":
    unittest.main()
