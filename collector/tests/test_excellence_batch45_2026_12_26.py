"""Batch 45 (2026-12-26): graph finalization candidate visibility.

Production diagnosis (post-batch-44, 2026-12-26 ~13:20-14:40 UTC):
the batch-44 repair deadline was live, yet no finalization batch
ran in ~25 minutes because _hot_graph_finalization_candidate
returned zero candidates for the hot mints. Measured on the
dominant hot mint: 10 single-provider bought/sold groups in the
30-minute coverage window (coverage ~97.2%), and 0/10 passed the
candidate query's raw anchor -- every signature's only raw row
belonged to the present provider with raw_transaction NULL
(payload pruned), so the JOIN on
``raw_present.raw_transaction IS NOT NULL`` made the groups
invisible to repair although they block coverage identically.
Re-measured pre-fix: 340 groups / 8 single-provider, all 8 with
the present side decoded (source row persisted) but no usable
raw anchor (in the live sample the present provider had no raw
row at all for those signatures: stream-decoded evidence).

Fix, visibility only (quorum, thresholds, caps, grant counts and
the exact-100 coverage bar unchanged):
- The candidate anchor is the present provider's persisted
  decoded source row (the EXISTS over
  collector_decoded_event_sources already in the query), not a
  retained raw payload. The raw_present JOIN is gone.
- The missing side is unchanged: terminal raw rows stay
  excluded, and _hot_graph_finalize_registered still creates
  only the missing provider's raw stub and decodes solely that
  provider through the normal limiter path with the batch-44
  repair deadline, reporting completion only when the exact
  missing source lands (batch 44 honest completion).
"""
import inspect
import unittest

from collector import worker


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class _Pool:
    def __init__(self, conn):
        self.connection = conn

    def acquire(self):
        return _Acquire(self.connection)


class _FetchConn:
    """fetch serves queued rows and records the SQL it was given."""

    def __init__(self, rows):
        self.rows = list(rows)
        self.calls = []

    async def fetch(self, sql, *args):
        self.calls.append((sql, args))
        return self.rows


def _row(signature, provider="publicnode", missing="solana-public"):
    return {
        "signature": signature, "slot": 11, "program_id": "prog",
        "mint": "mint1234", "event_index": 8, "relation": "bought",
        "event_observed_at": None,
        "present_provider_id": provider,
        "missing_provider_id": missing,
    }


class CandidateAnchorSqlTests(unittest.TestCase):
    def test_candidate_query_has_no_raw_payload_anchor(self):
        src = inspect.getsource(worker._hot_graph_finalization_candidate)
        self.assertNotIn("raw_present", src)
        self.assertNotIn("raw_transaction IS NOT NULL", src)

    def test_candidate_anchor_is_the_decoded_source_row(self):
        src = inspect.getsource(worker._hot_graph_finalization_candidate)
        # Present side: exact decoded source must exist.
        self.assertIn("FROM collector_decoded_event_sources s", src)
        self.assertIn("s.provider_id=present.provider_id", src)
        # Missing side: exact decoded source must NOT exist.
        self.assertIn("NOT EXISTS (SELECT 1 FROM "
                      "collector_decoded_event_sources s", src)
        self.assertIn("s.provider_id=missing.provider_id", src)
        # Exact event identity is part of both checks.
        for field in ("s.signature=de.signature",
                      "s.event_index=de.event_index",
                      "s.program_id=de.program_id",
                      "s.slot=de.slot", "s.mint=de.mint",
                      "s.actor_wallet=de.actor_wallet",
                      "s.relation=de.relation"):
            self.assertIn(field, src)

    def test_terminal_missing_raw_rows_stay_excluded(self):
        src = inspect.getsource(worker._hot_graph_finalization_candidate)
        self.assertIn("LEFT JOIN collector_raw_notifications "
                      "raw_missing", src)
        self.assertIn("raw_missing.decode_status IN", src)
        self.assertIn("('pending','transaction_unavailable')", src)
        self.assertIn("raw_missing.decode_attempts<20", src)
        self.assertIn("NOT raw_missing.retry_exhausted", src)

    def test_window_and_ordering_unchanged(self):
        src = inspect.getsource(worker._hot_graph_finalization_candidate)
        self.assertIn("de.relation IN ('bought','sold')", src)
        self.assertIn("interval '30 minutes'", src)
        self.assertIn("LIMIT $3", src)


class CandidateSelectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_candidates_returned_without_any_raw_anchor(self):
        conn = _FetchConn([_row("sig-a"), _row("sig-b")])
        result = await worker._hot_graph_finalization_candidate(
            _Pool(conn), ["mint1234"],
            ["publicnode", "solana-public"], limit=3)
        self.assertEqual(
            [row["signature"] for row in result], ["sig-a", "sig-b"])
        sql, args = conn.calls[0]
        self.assertNotIn("raw_present", sql)
        self.assertEqual(args[0], ["mint1234"])
        self.assertEqual(args[1], ["publicnode", "solana-public"])
        self.assertEqual(args[2], 6)

    async def test_requires_exactly_the_provider_pair(self):
        conn = _FetchConn([_row("sig-a")])
        result = await worker._hot_graph_finalization_candidate(
            _Pool(conn), ["mint1234"], ["publicnode"], limit=1)
        self.assertEqual(result, [])
        self.assertEqual(conn.calls, [])

    async def test_empty_mints_short_circuit(self):
        conn = _FetchConn([_row("sig-a")])
        result = await worker._hot_graph_finalization_candidate(
            _Pool(conn), [], ["publicnode", "solana-public"], limit=1)
        self.assertEqual(result, [])
        self.assertEqual(conn.calls, [])


class FinalizePathUnchangedTests(unittest.TestCase):
    def test_finalize_still_spends_only_on_missing_provider(self):
        src = inspect.getsource(worker._hot_graph_finalize_registered)
        self.assertIn("only_provider_ids={missing_id}", src)
        self.assertIn('caller="hot_activity_decode"', src)
        self.assertIn(
            "deadline_seconds="
            "HOT_GRAPH_FINALIZATION_DEADLINE_SECONDS", src)
        # The raw stub it inserts is the missing provider's row.
        self.assertIn("INSERT INTO collector_raw_notifications", src)

    def test_caps_and_thresholds_unchanged(self):
        self.assertEqual(worker.HOT_GRAPH_FINALIZATION_MAX_SLOTS, 3)
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)


if __name__ == "__main__":
    unittest.main()
