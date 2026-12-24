# Batch 15: repair grants background + unique-12 coincidence.
import asyncio
import unittest
from collections import deque
from pathlib import Path
from unittest.mock import AsyncMock, patch

from collector import worker
from collector.candidate_discovery import HOT_ROUTER_SQL
from collector.rpc_rate_limit import (
    BACKGROUND_CALLER_WEIGHTS, _GLOBAL_CLAIM_SQL, _SlotWaiter,
    _fairest_background, ProviderRateState,
)

ROOT = Path(__file__).resolve().parents[2]


def _waiter(caller, requested_at):
    return _SlotWaiter("background", caller, requested_at,
                       asyncio.get_event_loop().create_future())


class Batch15Tests(unittest.IsolatedAsyncioTestCase):
    def test_weighted_background_fairness(self):
        state = ProviderRateState(lock=asyncio.Lock())
        now = 1000.0
        history = deque(
            [(now - 10, "launch_repair_signatures")] * 3
            + [(now - 10, "pump_fee_evidence")])
        repair = _waiter("launch_repair_signatures", now - 5)
        fees = _waiter("pump_fee_evidence", now - 5)
        # 3/4 < 1/1: repair still wins its weighted share.
        self.assertIs(
            _fairest_background(state, [fees, repair], now, history),
            repair)
        self.assertEqual(
            BACKGROUND_CALLER_WEIGHTS["launch_repair_signatures"], 4.0)

    def test_ticket_aging_never_crosses_class(self):
        self.assertIn("GREATEST(priority_rank - 0.5", _GLOBAL_CLAIM_SQL)

    def test_non_head_ticket_poll_floor(self):
        source = (ROOT / "collector/rpc_rate_limit.py").read_text()
        self.assertIn("floor = 0.001 if is_head else 0.25", source)

    async def test_pacing_unavailable_is_provider_deferral(self):
        with patch(
            "collector.worker._wait_for_provider_slot",
            new=AsyncMock(side_effect=RuntimeError(
                "rpc_global_pacing_unavailable")),
        ):
            progress = await worker._page_mint_signatures(
                object(), type("P", (), {
                    "provider_id": "b", "http_url": "https://x",
                    "bearer_token": None})(),
                "Mint111", before="cursorSig",
                oldest=("cursorSig", 700))
        self.assertEqual(progress["status"], "unresolved")
        self.assertEqual(
            progress["reason"], "rpc_global_pacing_unavailable")
        self.assertEqual(progress["cursor"], "cursorSig")

    def test_repair_splits_paging_and_short_defer(self):
        source = (ROOT / "collector/worker.py").read_text()
        self.assertIn("paging_provider=paging_provider", source)
        self.assertIn("providers[index % len(providers)]", source)
        self.assertIn("failure=False, defer_seconds=30", source)

    def test_unique12_coincidence_router(self):
        self.assertIn("unique_buyers_5m >= 12", HOT_ROUTER_SQL)
        self.assertIn(
            "COALESCE(unique_buyers_5m,0) < 12", HOT_ROUTER_SQL)

    def test_closing_sticky_and_backfill_fill(self):
        self.assertEqual(
            worker.hot_demand_focus_index([(4, 12), (1, 5)], 1), 0)
        source = (ROOT / "collector/worker.py").read_text()
        self.assertIn("backfill fill", source)
        self.assertIn('"limit": 200', source)
        self.assertIn("cutoff = time.time() - 270", source)

    def test_background_deadlines(self):
        for name in ("backfill.py", "reconcile_provider_quorum.py",
                     "live_rpc.py"):
            source = (ROOT / "collector" / name).read_text()
            self.assertIn("deadline_seconds=", source, name)


if __name__ == "__main__":
    unittest.main()
