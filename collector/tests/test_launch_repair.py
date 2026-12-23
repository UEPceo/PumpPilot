"""Launch repair regressions (2026-12-17, post-#591).

Production: 64 awaiting candidates, all completeness='partial',
hot set empty. completeness='complete' could only be born by
decoding the create live, which loses the unprioritised decode
lottery; no producer could promote a partial afterwards.
"""
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from collector.candidate_discovery import HOT_ELIGIBILITY_COUNTS_SQL
from collector.worker import (
    LAUNCH_REPAIR_CANDIDATE_SQL,
    LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS,
    Provider,
    _page_mint_signatures,
)

ROOT = Path(__file__).resolve().parents[2]


class _FakeResponse:
    def __init__(self, result, status=200):
        self._result = result
        self.status = status
        self.headers = {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def raise_for_status(self):
        if self.status >= 400:
            raise RuntimeError(f"http_{self.status}")

    async def json(self, content_type=None):
        return {"jsonrpc": "2.0", "id": 1, "result": self._result}


class _FakeSession:
    def __init__(self, pages):
        self.pages = list(pages)
        self.requests = []
        self.timeouts = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.requests.append(json)
        self.timeouts.append(timeout)
        page = self.pages.pop(0)
        if isinstance(page, BaseException):
            raise page
        return _FakeResponse(page)


def _provider():
    return Provider(
        provider_id="solana-public", ws_url="wss://example.invalid",
        http_url="https://example.invalid", bearer_token=None,
    )


class LaunchRepairTests(unittest.IsolatedAsyncioTestCase):
    async def test_oldest_signature_pages_to_create(self):
        full = [
            {"signature": f"sig{i}", "slot": 2000 - i, "err": None}
            for i in range(1000)
        ]
        tail = [
            {"signature": "buy1", "slot": 900, "err": None},
            {"signature": "create1", "slot": 800, "err": None},
        ]
        session = _FakeSession([full, tail])
        with patch(
            "collector.worker._wait_for_provider_slot",
            new=AsyncMock(return_value=None),
        ):
            progress = await _page_mint_signatures(
                session, _provider(), "Mint111", before=None, oldest=None)
        self.assertEqual(progress["status"], "origin_reached")
        self.assertEqual(progress["oldest"], ("create1", 800))
        self.assertEqual(
            session.requests[1]["params"][1]["before"], "sig999")

    async def test_oldest_signature_skips_failed(self):
        page = [
            {"signature": "buy1", "slot": 900, "err": None},
            {"signature": "failed_create", "slot": 800,
             "err": {"InstructionError": [0, "Custom"]}},
        ]
        session = _FakeSession([page])
        with patch(
            "collector.worker._wait_for_provider_slot",
            new=AsyncMock(return_value=None),
        ):
            progress = await _page_mint_signatures(
                session, _provider(), "Mint111", before=None, oldest=None)
        self.assertEqual(progress["oldest"], ("buy1", 900))

    async def test_page_budget_resumes_with_cursor(self):
        full = [
            {"signature": f"sig{i}", "slot": 9000 - i, "err": None}
            for i in range(1000)
        ]
        session = _FakeSession([full] * 2)
        with patch(
            "collector.worker._wait_for_provider_slot",
            new=AsyncMock(return_value=None),
        ):
            progress = await _page_mint_signatures(
                session, _provider(), "Mint111", before=None, oldest=None)
        # Budget exhausted with history behind: not origin, cursor
        # persists so the next poll resumes instead of restarting.
        self.assertEqual(progress["status"], "paging")
        self.assertEqual(progress["cursor"], "sig999")
        self.assertEqual(progress["scanned"], 2000)

    async def test_anchor_empty_page_means_anchor_is_origin(self):
        session = _FakeSession([[]])
        with patch(
            "collector.worker._wait_for_provider_slot",
            new=AsyncMock(return_value=None),
        ):
            progress = await _page_mint_signatures(
                session, _provider(), "Mint111",
                before="anchorSig", oldest=("anchorSig", 700))
        self.assertEqual(progress["status"], "origin_reached")
        self.assertEqual(progress["oldest"], ("anchorSig", 700))
        self.assertEqual(
            session.requests[0]["params"][1]["before"], "anchorSig")

    async def test_http_timeout_preserves_completed_pages(self):
        # Production freeze: page 1 succeeded, page 2 exceeded the
        # shared 8 s session timeout, the exception killed the cycle
        # and page 1 was never persisted, so the cursor never moved.
        full = [
            {"signature": f"sig{i}", "slot": 9000 - i, "err": None}
            for i in range(1000)
        ]
        session = _FakeSession([full, TimeoutError()])
        persisted = []

        async def on_page(page_progress):
            persisted.append(page_progress)

        with patch(
            "collector.worker._wait_for_provider_slot",
            new=AsyncMock(return_value=None),
        ):
            progress = await _page_mint_signatures(
                session, _provider(), "Mint111", before=None,
                oldest=None, on_page=on_page)
        self.assertEqual(progress["status"], "unresolved")
        self.assertEqual(progress["reason"], "http_timeout")
        self.assertEqual(progress["pages"], 1)
        self.assertEqual(progress["scanned"], 1000)
        self.assertEqual(progress["cursor"], "sig999")
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0]["cursor"], "sig999")
        self.assertEqual(persisted[0]["scanned"], 1000)
        # The signatures page carries its own HTTP budget, wider
        # than the 8 s decode session timeout.
        self.assertGreater(LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS, 8)
        self.assertEqual(
            session.timeouts[0].total,
            LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS)

    async def test_slot_wait_timeout_defers_with_progress_intact(self):
        session = _FakeSession([])
        with patch(
            "collector.worker._wait_for_provider_slot",
            new=AsyncMock(side_effect=TimeoutError()),
        ):
            progress = await _page_mint_signatures(
                session, _provider(), "Mint111",
                before="cursorSig", oldest=("cursorSig", 700))
        self.assertEqual(progress["status"], "unresolved")
        self.assertEqual(progress["reason"], "slot_wait_timeout")
        self.assertEqual(progress["cursor"], "cursorSig")
        self.assertEqual(progress["pages"], 0)
        self.assertEqual(session.requests, [])

    def test_repair_loop_registered_and_bounded(self):
        source = (ROOT / "collector/worker.py").read_text()
        self.assertIn('"launch-repair-loop"', source)
        self.assertIn("launch_repair_attempt", source)
        self.assertIn('caller="launch_repair_signatures"', source)
        self.assertIn('priority="background"', source)
        self.assertIn("launch_repair_progress", source)
        self.assertIn("anchor_signature", source)
        self.assertIn("q.candles_1m_count>={MATURITY_CANDLES_1M}", source)
        self.assertIn("q.candles_1m_count>={MATURITY_NEAR_CANDLES_1M}", source)
        # Per-mint isolation and named origin outcomes: one mint's
        # failure must not kill the cycle, and a transient decode
        # must not be marked exhausted.
        self.assertIn("launch_repair_mint_failed", source)
        self.assertIn("origin_decode_transient_", source)
        self.assertIn("origin_decode_failed_", source)
        self.assertIn("on_page=persist_page", source)

    def test_eligibility_counts_name_each_condition(self):
        for field in (
            "eligible_complete", "partial_creator_slot_no_created_at",
            "partial_missing_creator", "partial_missing_slot",
            "no_launch_row", "candles_ge_35_complete",
            "mature_complete", "quotable_mature", "quotable_young",
        ):
            self.assertIn(field, HOT_ELIGIBILITY_COUNTS_SQL)
        source = (ROOT / "collector/candidate_discovery.py").read_text()
        self.assertIn("hot_eligibility awaiting=", source)
        self.assertIn("hot_after=%s", source)


if __name__ == "__main__":
    unittest.main()


class LaunchRepairQuotablePriorityTests(unittest.TestCase):
    def test_mature_partial_repairs_before_young_quotable_partial(self):
        sql = LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("pumpfun_curve_quotes", sql)
        self.assertIn("cq.net_quote_payload IS NOT NULL", sql)
        # Maturity first, then quotable (2026-12-18): candle-mature
        # + curve-quotable (0) > candle-mature (1) > near-mature
        # quotable (2) > score (3). A young quotable partial
        # (candles=0) must not jump ahead of a mature partial: after
        # repair it still cannot reach 35 candles inside the lease.
        # Batch 14: tier CASE lives in the candidates CTE and the
        # activity jump precedes repair_tier in the outer ORDER BY;
        # inside the jump class maturity still ranks first.
        order = sql[sql.index("CASE\n                                  WHEN q.candles_1m_count>=35"):]
        self.assertIn("WHEN q.candles_1m_count>=35", order)
        self.assertIn(") THEN 0", order)
        self.assertLess(order.index(") THEN 0"),
                        order.index("THEN 1"))
        self.assertIn("WHEN q.candles_1m_count>=29", order)
        self.assertLess(order.index("THEN 1"),
                        order.index("WHEN q.candles_1m_count>=29"))
        self.assertLess(order.index(") THEN 2"),
                        order.index("ELSE 3 END AS repair_tier"))
        self.assertLess(sql.index("buys_m5 >= 120"),
                        sql.index("repair_tier ASC"))
        self.assertLess(sql.index("repair_tier ASC"),
                        sql.index("preselection_score DESC"))
