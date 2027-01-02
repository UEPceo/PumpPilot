"""Origin-fetch pacing priority for live launch-repair candidates.

2027-01-02, operator order: the origin fetch of a LIVE candidate
(caller "launch_repair_decode", decode priority) must not compete
as plain decode in the provider pacing queues -- locally behind
the live-intake FIFO and globally at ticket rank 1 behind an
unbounded rank-0 evidence stream -- where its 45 s deadline
expired in queue while the repair path completed 0 launches/day.
The lever reorders INSIDE the unchanged per-provider ceiling:
hard per-minute cap + share bound locally, ticket rank 0
globally, kill switch restoring the exact previous ordering.
Total consumption, intervals, caps and quotas are untouched;
these tests pin the ordering and the floors of the displaced
classes (aged evidence, background ratio turn, evidence share).
"""
import asyncio
import unittest
from collections import deque
from unittest.mock import patch

from collector.rpc_rate_limit import (
    ProviderRateState,
    _SlotWaiter,
    _choose_waiter,
    _origin_priority_waiter,
    _ticket_priority_rank,
    origin_fetch_priority_enabled,
    provider_rate_metrics_snapshot,
    reset_provider_rate_limits_for_tests,
    validate_provider_rate_limit_config,
    wait_for_provider_slot,
)

ORIGIN = "launch_repair_decode"
GENERIC = "decode_get_transaction"


def _waiter(loop, priority, caller, requested_at):
    return _SlotWaiter(priority, caller, requested_at,
                       loop.create_future())


class OriginFetchPriorityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        reset_provider_rate_limits_for_tests()

    async def asyncTearDown(self):
        reset_provider_rate_limits_for_tests()

    def test_ticket_rank_origin_joins_top_class_only_when_enabled(self):
        self.assertTrue(origin_fetch_priority_enabled())
        self.assertEqual(_ticket_priority_rank("decode", ORIGIN), 0)
        # Every other caller's rank is unchanged.
        self.assertEqual(_ticket_priority_rank("evidence", "priority_fee"), 0)
        self.assertEqual(_ticket_priority_rank("decode", GENERIC), 1)
        self.assertEqual(_ticket_priority_rank("background", "slot_coverage"), 2)
        self.assertEqual(
            _ticket_priority_rank("decode", "hot_activity_decode"), 0)
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY": "off"},
                        clear=True):
            self.assertFalse(origin_fetch_priority_enabled())
            self.assertEqual(_ticket_priority_rank("decode", ORIGIN), 1)

    async def test_origin_jumps_generic_decode_and_due_evidence_share(self):
        loop = asyncio.get_running_loop()
        now = loop.time()
        with patch.dict("os.environ", {}, clear=True):
            state = ProviderRateState(asyncio.Lock())
            generic = _waiter(loop, "decode", GENERIC, now - 30)
            origin = _waiter(loop, "decode", ORIGIN, now)
            evidence = _waiter(loop, "evidence", "priority_fee", now - 1)
            state.waiters.extend([generic, origin, evidence])
            # other_grants_since_evidence starts saturated, so the
            # evidence share turn IS due; origin still goes first
            # (evidence's hard floor is the aged jump, tested below).
            self.assertIs(_choose_waiter(state, now), origin)
            for w in (generic, origin, evidence):
                w.future.cancel()

    async def test_origin_share_bound_defers_to_generic_decode(self):
        loop = asyncio.get_running_loop()
        now = loop.time()
        with patch.dict("os.environ", {}, clear=True):
            state = ProviderRateState(asyncio.Lock())
            generic = _waiter(loop, "decode", GENERIC, now - 30)
            origin = _waiter(loop, "decode", ORIGIN, now)
            state.waiters.extend([generic, origin])
            # An origin grant just landed: the share bound (1 per 2
            # other grants) is not met, so plain FIFO decode goes.
            state.other_grants_since_origin = 0
            self.assertIs(_choose_waiter(state, now), generic)
            state.other_grants_since_origin = 1
            self.assertIs(_choose_waiter(state, now), generic)
            # Two other grants later the boost is due again.
            state.other_grants_since_origin = 2
            self.assertIs(_choose_waiter(state, now), origin)
            generic.future.cancel()
            origin.future.cancel()

    async def test_origin_cap_defers_to_generic_decode(self):
        loop = asyncio.get_running_loop()
        now = loop.time()
        with patch.dict("os.environ", {}, clear=True):
            state = ProviderRateState(asyncio.Lock())
            generic = _waiter(loop, "decode", GENERIC, now - 30)
            origin = _waiter(loop, "decode", ORIGIN, now)
            state.waiters.extend([generic, origin])
            state.origin_grant_history = deque([now - 1] * 4)
            self.assertIsNone(_origin_priority_waiter(state, list(state.waiters), now))
            self.assertIs(_choose_waiter(state, now), generic)
            # History older than the rolling minute no longer binds.
            state.origin_grant_history = deque([now - 61] * 4)
            self.assertIs(_choose_waiter(state, now), origin)
            generic.future.cancel()
            origin.future.cancel()

    async def test_aged_evidence_still_jumps_ahead_of_origin(self):
        loop = asyncio.get_running_loop()
        now = loop.time()
        with patch.dict("os.environ", {}, clear=True):
            state = ProviderRateState(asyncio.Lock())
            origin = _waiter(loop, "decode", ORIGIN, now)
            aged = _waiter(loop, "evidence", "mint_authorities", now - 10)
            state.waiters.extend([origin, aged])
            # Evidence aged past EVIDENCE_MAX_WAIT_SECONDS keeps
            # its absolute priority: no symmetric starvation.
            self.assertIs(_choose_waiter(state, now), aged)
            origin.future.cancel()
            aged.future.cancel()

    async def test_background_ratio_turn_is_preserved(self):
        loop = asyncio.get_running_loop()
        now = loop.time()
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_DECODE_BACKGROUND_RATIO": "4"},
                        clear=True):
            state = ProviderRateState(asyncio.Lock())
            origin = _waiter(loop, "decode", ORIGIN, now)
            background = _waiter(loop, "background", "slot_coverage", now)
            state.waiters.extend([origin, background])
            # Ratio spent: background's guaranteed turn fires even
            # against a due origin boost (origin counts as decode).
            state.decode_grants_since_background = 4
            self.assertIs(_choose_waiter(state, now), background)
            # Ratio not spent: the origin boost is due.
            state.decode_grants_since_background = 0
            self.assertIs(_choose_waiter(state, now), origin)
            origin.future.cancel()
            background.future.cancel()

    async def test_disabled_switch_restores_plain_decode_order(self):
        loop = asyncio.get_running_loop()
        now = loop.time()
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY": "0"},
                        clear=True):
            state = ProviderRateState(asyncio.Lock())
            generic = _waiter(loop, "decode", GENERIC, now - 30)
            origin = _waiter(loop, "decode", ORIGIN, now)
            state.waiters.extend([generic, origin])
            self.assertIsNone(
                _origin_priority_waiter(state, list(state.waiters), now))
            self.assertIs(_choose_waiter(state, now), generic)
            generic.future.cancel()
            origin.future.cancel()

    def test_invalid_cap_or_share_fails_closed(self):
        for env in (
            {"COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY_PER_MINUTE": "0"},
            {"COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY_PER_MINUTE": "41"},
            {"COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY_PER_MINUTE": "abc"},
            {"COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY_SHARE": "0"},
            {"COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY_SHARE": "-1"},
        ):
            with patch.dict("os.environ", env, clear=True):
                with self.assertRaises(ValueError):
                    validate_provider_rate_limit_config()

    async def test_origin_grant_accounting_and_snapshot(self):
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"}
        with patch.dict("os.environ", env, clear=True):
            await wait_for_provider_slot(
                "helius", priority="decode", caller=ORIGIN)
            snapshot = provider_rate_metrics_snapshot()
            entry = next(e for e in snapshot
                         if e["provider_id"] == "helius")
            self.assertTrue(entry["origin_priority_enabled"])
            self.assertEqual(entry["origin_priority_grants_last_60s"], 1)
            self.assertEqual(entry["origin_priority_cap_per_minute"], 4)
            self.assertEqual(entry["caller_slot_grants"][ORIGIN], 1)
            # The origin grant counts as a decode grant, so the
            # background ratio keeps accruing from it.
            self.assertEqual(entry["decode_slot_grants"], 1)

    async def test_origin_wins_the_queued_tick_under_contention(self):
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.3"}
        with patch.dict("os.environ", env, clear=True):
            await wait_for_provider_slot(
                "helius", priority="decode", caller=GENERIC)
            order = []

            async def call(name, caller):
                await wait_for_provider_slot(
                    "helius", priority="decode", caller=caller)
                order.append(name)

            tasks = [asyncio.create_task(call(f"generic_{i}", GENERIC))
                     for i in range(3)]
            await asyncio.sleep(0)
            tasks.append(asyncio.create_task(call("origin", ORIGIN)))
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=5)
            # All four waiters were queued inside the same pacing
            # interval; the scheduler re-chooses after sleeping and
            # the origin fetch takes the first queued grant.
            self.assertEqual(order[0], "origin")
            self.assertEqual(sorted(order[1:]),
                             ["generic_0", "generic_1", "generic_2"])


if __name__ == "__main__":
    unittest.main()
