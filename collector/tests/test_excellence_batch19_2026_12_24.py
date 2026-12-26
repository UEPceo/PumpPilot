# Batch 19: evidence alignment re-read cap 2 with conflict account
# class recorded, and launch-repair stub demotion (ordering only).
import unittest
from unittest.mock import AsyncMock, patch

from collector import worker
from collector.pump_fee_evidence import (
    BACKGROUND_ALIGNMENT_REREAD_CAP, EVIDENCE_ALIGNMENT_REREAD_CAP,
    PumpFeeEvidenceError, RpcAccountEvidence,
    fetch_dual_rpc_account_batch,
)


def _rows(slot, data):
    return [RpcAccountEvidence("pooladdr", "owner", data, slot),
            RpcAccountEvidence("mintaddr", "owner", b"mint", slot)]


class AlignmentCapTests(unittest.IsolatedAsyncioTestCase):
    async def _run(self, priority, sequence):
        mock = AsyncMock(side_effect=sequence)
        with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
                   new=mock):
            with self.assertRaises(PumpFeeEvidenceError) as ctx:
                await fetch_dual_rpc_account_batch(
                    object(), addresses=["pooladdr", "mintaddr"],
                    rpc_a="https://a.example", rpc_b="https://b.example",
                    max_slot_gap=32, priority=priority,
                    account_classes=("pool", "mint"))
        return mock, str(ctx.exception)

    async def test_evidence_caps_rereads_at_two_and_records_class(self):
        # Volatile churn: every aligned re-read overshoots with new
        # bytes, so the batch never converges.
        # Batch 48 pin update: the cap counts alignment *rounds*;
        # the final round is a concurrent dual re-read (2 grants)
        # instead of a second sequential chase, so evidence spends
        # 2 initial + 1 chase + 2 dual = 5 calls and reports
        # rereads=3 (grants), still inside 2 rounds.
        sequence = [_rows(100, b"v1"), _rows(101, b"v2"),
                    _rows(102, b"v3"), _rows(103, b"v4"),
                    _rows(104, b"v5"), _rows(105, b"v6")]
        mock, message = await self._run("evidence", sequence)
        self.assertEqual(mock.await_count, 5)
        self.assertIn("fee_account_provider_state_conflict_pool", message)
        self.assertIn("classes=pool", message)
        self.assertIn("rereads=3", message)

    async def test_background_keeps_four_rereads(self):
        # Batch 48 pin update: 4 rounds = 3 sequential chases + the
        # final concurrent dual re-read; 2 initial + 3 + 2 = 7
        # calls, rereads=5 grants.
        sequence = [_rows(100, b"v1"), _rows(101, b"v2"),
                    _rows(102, b"v3"), _rows(103, b"v4"),
                    _rows(104, b"v5"), _rows(105, b"v6"),
                    _rows(106, b"v7"), _rows(107, b"v8")]
        mock, message = await self._run("background", sequence)
        self.assertEqual(mock.await_count, 7)
        self.assertIn("rereads=5", message)

    async def test_evidence_converges_within_cap(self):
        sequence = [_rows(100, b"v1"), _rows(101, b"v2"),
                    _rows(101, b"v2")]
        mock = AsyncMock(side_effect=sequence)
        with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
                   new=mock):
            result = await fetch_dual_rpc_account_batch(
                object(), addresses=["pooladdr", "mintaddr"],
                rpc_a="https://a.example", rpc_b="https://b.example",
                max_slot_gap=32, priority="evidence",
                account_classes=("pool", "mint"))
        self.assertEqual(mock.await_count, 3)
        self.assertEqual(result["pooladdr"][0].data, b"v2")

    async def test_same_slot_conflict_never_rereads(self):
        sequence = [_rows(100, b"v1"), _rows(100, b"v2")]
        mock, message = await self._run("evidence", sequence)
        self.assertEqual(mock.await_count, 2)
        self.assertIn("rereads=0", message)

    async def test_unilateral_missingness_records_class(self):
        sequence = [
            [RpcAccountEvidence("pooladdr", "owner", b"v1", 100), None],
            [RpcAccountEvidence("pooladdr", "owner", b"v1", 100),
             RpcAccountEvidence("mintaddr", "owner", b"mint", 100)],
        ]
        mock = AsyncMock(side_effect=sequence)
        with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
                   new=mock):
            with self.assertRaises(PumpFeeEvidenceError) as ctx:
                await fetch_dual_rpc_account_batch(
                    object(), addresses=["pooladdr", "mintaddr"],
                    rpc_a="https://a.example", rpc_b="https://b.example",
                    max_slot_gap=32, priority="evidence",
                    allow_missing=frozenset({"mintaddr"}),
                    account_classes=("pool", "candidate_vault"))
        self.assertIn("conflict_candidate_vault", str(ctx.exception))

    def test_caps(self):
        self.assertEqual(EVIDENCE_ALIGNMENT_REREAD_CAP, 2)
        self.assertEqual(BACKGROUND_ALIGNMENT_REREAD_CAP, 4)


class RepairStubDemotionTests(unittest.TestCase):
    def test_stub_definition_and_ordering(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("pumpswap_stub", sql)
        self.assertIn(worker.PUMPSWAP_PROGRAM_ID, sql)
        self.assertIn("l.created_slot IS NULL", sql)
        self.assertIn("stub_no_activity", sql)
        self.assertIn("candles_1m_count = 0", sql)
        self.assertIn("COALESCE(pages_scanned,0) = 0", sql)
        self.assertIn("yield_rank >= 2", sql)
        self.assertIn("COALESCE(buys_m5,0) < 120", sql)
        # Stub demotion sits after the activity jump, before tier.
        self.assertLess(sql.index("buys_m5 >= 120"),
                        sql.index("stub_no_activity ASC"))
        self.assertLess(sql.index("stub_no_activity ASC"),
                        sql.index("repair_tier ASC"))

    def test_stub_is_ordering_only_never_exclusion(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        where = sql[sql.index("WHERE q.candidate_state"):
                    sql.index("SELECT mint, candles_1m_count")]
        self.assertNotIn("stub_no_activity", where)
        self.assertNotIn("pumpswap_stub", where)
        self.assertIn("LIMIT 64", sql)
        self.assertEqual(worker.LAUNCH_REPAIR_MAX_PAGES_PER_MINUTE, 4)
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)


if __name__ == "__main__":
    unittest.main()


class SubstitutionClaimTests(unittest.TestCase):
    def test_claim_enforces_min_attempt_age_atomically(self):
        import inspect
        from collector import pumpfun_curve_quotes as q
        src = inspect.getsource(q.claim_quote_fetch)
        self.assertIn("min_attempt_age_seconds", src)
        self.assertIn("last_attempt_at", src)
        self.assertIn("$5::int*interval '1 second'", src)
        api_src = open("collector/api.py").read()
        self.assertIn('request.query.get("substitution") == "1"', api_src)
