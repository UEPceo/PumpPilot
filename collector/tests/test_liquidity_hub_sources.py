import json
import unittest
from urllib.parse import urlparse, parse_qs

from collector.liquidity_hub_sources import (
    InvalidSourcePayload, SourcePage, fetch_pool_page,
)


class _Response:
    def __init__(self, payload, status=200, final_url=None):
        self.body = json.dumps(payload).encode("utf-8")
        self.status = status
        self.final_url = final_url

    def geturl(self):
        return self.final_url or "https://api-v3.raydium.io/pools/info/list-v2"

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, size=-1):
        return self.body[:size]


class _Transport:
    def __init__(self, payload, final_url=None):
        self.payload = payload
        self.final_url = final_url
        self.request = None
        self.timeout = None

    def __call__(self, request, timeout):
        self.request = request
        self.timeout = timeout
        return _Response(self.payload, final_url=self.final_url or request.full_url)


class LiquiditySourceTests(unittest.TestCase):
    def test_raydium_uses_v3_cursor_api_and_get_only(self):
        transport = _Transport({
            "success": True,
            "data": {"data": [{"id": "pool"}], "nextPageId": "opaque-cursor"},
        })
        page = fetch_pool_page("raydium", page_size=50, transport=transport)
        self.assertIsInstance(page, SourcePage)
        self.assertEqual(page.records[0]["id"], "pool")
        self.assertEqual(page.next_cursor, "opaque-cursor")
        self.assertEqual(transport.request.method, "GET")
        parsed = urlparse(transport.request.full_url)
        self.assertEqual(parsed.netloc, "api-v3.raydium.io")
        self.assertEqual(parsed.path, "/pools/info/list-v2")
        self.assertEqual(parse_qs(parsed.query)["size"], ["50"])

    def test_meteora_dlmm_page_cursor_is_explicitly_bounded(self):
        transport = _Transport({
            "current_page": 2, "pages": 4,
            "data": [{"address": "pool"}],
        })
        page = fetch_pool_page(
            "meteora_dlmm", page_size=25, cursor="2", transport=transport,
        )
        self.assertEqual(page.next_cursor, "3")
        parsed = urlparse(transport.request.full_url)
        self.assertEqual(parsed.netloc, "dlmm.datapi.meteora.ag")
        self.assertEqual(parsed.path, "/pools")
        query = parse_qs(parsed.query)
        self.assertEqual(query["page"], ["2"])
        self.assertEqual(query["page_size"], ["25"])

    def test_meteora_damm_v2_uses_its_own_host(self):
        transport = _Transport({"data": []})
        page = fetch_pool_page("meteora_damm_v2", transport=transport)
        self.assertEqual(page.provider, "meteora_damm_v2")
        self.assertEqual(urlparse(transport.request.full_url).netloc,
                         "damm-v2.datapi.meteora.ag")

    def test_orca_uses_official_v2_solana_api_and_cursor(self):
        transport = _Transport({
            "data": [{"address": "whirlpool"}],
            "meta": {"next": "cursor-next", "previous": None},
        })
        page = fetch_pool_page("orca", transport=transport)
        self.assertEqual(page.next_cursor, "cursor-next")
        parsed = urlparse(transport.request.full_url)
        self.assertEqual(parsed.netloc, "api.orca.so")
        self.assertEqual(parsed.path, "/v2/solana/pools")
        self.assertEqual(parse_qs(parsed.query)["stats"], ["24h,7d"])

    def test_rejects_malformed_provider_envelope(self):
        transport = _Transport({"success": False, "data": {}})
        with self.assertRaises(InvalidSourcePayload):
            fetch_pool_page("raydium", transport=transport)

    def test_rejects_unsupported_provider_and_unbounded_page_size(self):
        with self.assertRaises(ValueError):
            fetch_pool_page("unknown")
        with self.assertRaises(ValueError):
            fetch_pool_page("orca", page_size=1001)

    def test_provider_payload_is_not_claimed_as_onchain_identity(self):
        transport = _Transport({
            "data": [{"address": "pool", "tokenMintA": "mint-a"}],
            "meta": {"next": None, "previous": None},
        })
        page = fetch_pool_page("orca", transport=transport)
        self.assertNotIn("identity_verified", page.records[0])

    def test_rejects_redirect_outside_pinned_provider_origin(self):
        transport = _Transport(
            {"success": True, "data": {"data": [], "nextPageId": None}},
            final_url="https://attacker.example/collect",
        )
        with self.assertRaises(InvalidSourcePayload):
            fetch_pool_page("raydium", transport=transport)


if __name__ == "__main__":
    unittest.main()
