import asyncio
import os
import unittest
from unittest.mock import patch

from collector.jupiter_gateway import (
    PRIORITY_BACKGROUND,
    PRIORITY_ENTRY,
    PRIORITY_EXIT,
    PRIORITY_LADDER,
    JupiterGateway,
    JupiterGatewayError,
    cooldown_seconds,
    effective_priority,
    request_interval_seconds,
)
from collector.slot_coverage import prioritize_slots


class GatewayPolicyTests(unittest.TestCase):
    def test_priority_order_and_aging_floor(self):
        self.assertLess(PRIORITY_EXIT, PRIORITY_ENTRY)
        self.assertLess(PRIORITY_ENTRY, PRIORITY_LADDER)
        self.assertLess(PRIORITY_LADDER, PRIORITY_BACKGROUND)
        # Background ages up but never overtakes an exit quote.
        self.assertEqual(effective_priority(PRIORITY_BACKGROUND, 0), 4)
        self.assertEqual(effective_priority(PRIORITY_BACKGROUND, 90), 1)
        self.assertEqual(effective_priority(PRIORITY_BACKGROUND, 900), 1)
        self.assertEqual(effective_priority(PRIORITY_EXIT, 900), 0)

    def test_keyless_interval_and_cooldown(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(request_interval_seconds(), 2.1)
            self.assertEqual(cooldown_seconds(None), 60.0)
            self.assertEqual(cooldown_seconds(10), 60.0)
            self.assertEqual(cooldown_seconds(120), 120.0)
            self.assertEqual(cooldown_seconds(9999), 300.0)

    def test_local_gateway_spaces_requests_and_cooldown_blocks(self):
        async def run():
            gateway = JupiterGateway(pool=None)
            with patch.dict(os.environ, {}, clear=True):
                await gateway.acquire(PRIORITY_EXIT, "exit_quote")
                with self.assertRaises(JupiterGatewayError):
                    await gateway.acquire(
                        PRIORITY_BACKGROUND, "route_quote", deadline_seconds=0.1)
                await gateway.record_rate_limit(120)
                with self.assertRaises(JupiterGatewayError):
                    await gateway.acquire(
                        PRIORITY_EXIT, "exit_quote", deadline_seconds=0.1)
        asyncio.run(run())

    def test_hot_slots_first_in_coverage_priority(self):
        rows = [
            {"slot": 100, "complete": False, "last_seen_at": None},
            {"slot": 200, "complete": False, "last_seen_at": None},
        ]
        self.assertEqual(
            prioritize_slots([100, 200, 300], rows, hot_slots={100}),
            [100, 300, 200],
        )


if __name__ == "__main__":
    unittest.main()
