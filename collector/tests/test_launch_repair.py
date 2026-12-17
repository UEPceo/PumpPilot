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
from collector.worker import Provider, _page_mint_signatures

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

    def post(self, url, json=None, headers=None):
        self.requests.append(json)
        return _FakeResponse(self.pages.pop(0))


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

    def test_repair_loop_registered_and_bounded(self):
        source = (ROOT / "collector/worker.py").read_text()
        self.assertIn('"launch-repair-loop"', source)
        self.assertIn("launch_repair_attempt", source)
        self.assertIn('caller="launch_repair_signatures"', source)
        self.assertIn('priority="background"', source)
        self.assertIn("launch_repair_progress", source)
        self.assertIn("anchor_signature", source)
        self.assertIn("(q.candles_1m_count>=35) DESC", source)

    def test_eligibility_counts_name_each_condition(self):
        for field in (
            "eligible_complete", "partial_creator_slot_no_created_at",
            "partial_missing_creator", "partial_missing_slot",
            "no_launch_row", "candles_ge_35_complete",
        ):
            self.assertIn(field, HOT_ELIGIBILITY_COUNTS_SQL)
        source = (ROOT / "collector/candidate_discovery.py").read_text()
        self.assertIn("hot_eligibility awaiting=", source)
        self.assertIn("hot_after=%s", source)


if __name__ == "__main__":
    unittest.main()
