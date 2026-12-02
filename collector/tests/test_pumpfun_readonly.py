import asyncio
import unittest
from unittest.mock import AsyncMock

from collector.pumpfun_readonly import (
    PumpFunReadOnlyClient, PumpFunReadOnlyError,
)


class FakeResponse:
    status = 200
    headers = {"X-RateLimit-Remaining": "119", "X-Request-Id": "req-test"}
    async def text(self):
        return '{"totalValueUsd":12.5,"realizedPnlUsd":1.2}'
    async def __aenter__(self):
        return self
    async def __aexit__(self, *args):
        return False


class PumpFunReadOnlyTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_wallet_is_rejected_before_network(self):
        session = AsyncMock()
        client = PumpFunReadOnlyClient("pf_test_key", session)
        with self.assertRaises(ValueError):
            await client.portfolio_summary("not-a-wallet")
        session.get.assert_not_called()

    async def test_portfolio_summary_uses_server_bearer_and_read_only_route(self):
        class Session:
            def __init__(self):
                self.call = None
            def get(self, url, **kwargs):
                self.call = (url, kwargs)
                return FakeResponse()
        session = Session()
        client = PumpFunReadOnlyClient("pf_test_key", session)
        payload, headers = await client.portfolio_summary(
            "11111111111111111111111111111111"
        )
        self.assertEqual(payload["totalValueUsd"], 12.5)
        self.assertIn("/portfolio-summary?", session.call[0])
        self.assertIn("user=11111111111111111111111111111111", session.call[0])
        self.assertEqual(session.call[1]["headers"]["Authorization"], "Bearer pf_test_key")
        self.assertFalse(session.call[1]["allow_redirects"])
        self.assertEqual(headers["rate_limit_remaining"], "119")

    async def test_non_success_status_is_classified_without_body_leak(self):
        class Response(FakeResponse):
            status = 429
        class Session:
            def get(self, *args, **kwargs):
                return Response()
        client = PumpFunReadOnlyClient("pf_test_key", Session())
        with self.assertRaises(PumpFunReadOnlyError) as caught:
            await client.portfolio_summary("11111111111111111111111111111111")
        self.assertEqual(caught.exception.status, 429)
        self.assertEqual(caught.exception.code, "rate_limited")
        self.assertNotIn("pf_test_key", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
