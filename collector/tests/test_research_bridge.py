import unittest
import uuid
from types import SimpleNamespace

from aiohttp import web

from collector.auth import internal_request_signature, verify_internal_request
from collector.research_bridge import (
    _account_id, _decode_cursor, _encode_cursor, _page_limit,
    _time_window, register_routes,
)
from collector.research_bridge_client import fetch_json, signed_headers


class ResearchBridgeUnitTests(unittest.TestCase):
    def test_cursor_round_trip_is_stable(self):
        value = [1766700000000, "obs-id-0123456789"]
        self.assertEqual(_decode_cursor(_encode_cursor(value), 2), value)

    def test_cursor_rejects_bad_shape_and_oversized_input(self):
        for raw in ("not-base64", _encode_cursor([1]), "x" * 513):
            with self.assertRaises(web.HTTPBadRequest):
                _decode_cursor(raw, 2)

    def test_account_scope_is_explicit_and_fail_closed(self):
        account = uuid.uuid4()
        request = SimpleNamespace(query={"account_id": str(account)})
        self.assertEqual(_account_id(request, frozenset({str(account)})), account)
        with self.assertRaises(web.HTTPForbidden):
            _account_id(request, frozenset())
        with self.assertRaises(web.HTTPBadRequest):
            _account_id(SimpleNamespace(query={}), frozenset({str(account)}))

    def test_page_limit_is_bounded(self):
        self.assertEqual(_page_limit(SimpleNamespace(query={"limit": "50"})), 50)
        for raw in ("0", "501", "NaN"):
            with self.assertRaises(web.HTTPBadRequest):
                _page_limit(SimpleNamespace(query={"limit": raw}))

    def test_time_window_is_bounded_to_seven_days(self):
        start, end = _time_window(SimpleNamespace(query={}))
        self.assertGreater(end, start)
        with self.assertRaises(web.HTTPBadRequest):
            _time_window(SimpleNamespace(query={
                "from_ms": "1", "to_ms": "9999999999999",
            }))

    def test_query_string_is_part_of_the_signed_request_target(self):
        secret = "research-bridge-secret-" + ("r" * 40)
        timestamp = "1798300000"
        nonce = "research-nonce-0123456789"
        raw_path = "/research/v1/opportunities?account_id=abc&limit=10"
        signature = internal_request_signature(
            secret, timestamp, nonce, "GET", raw_path, b"",
        )
        verify_internal_request(
            secret, timestamp, nonce, "GET", raw_path, b"", signature,
            now=1798300000,
        )
        with self.assertRaises(ValueError):
            verify_internal_request(
                secret, timestamp, nonce, "GET",
                "/research/v1/opportunities?account_id=other&limit=10",
                b"", signature, now=1798300000,
            )

    def test_client_signature_matches_server_canonicalization(self):
        secret = "research-bridge-secret-" + ("r" * 40)
        target = "/research/v1/metrics?account_id=abc&limit=10"
        headers = signed_headers(
            secret, target, timestamp="1798300000",
            nonce="research-nonce-0123456789",
        )
        verify_internal_request(
            secret, headers["X-PumpPilot-Timestamp"],
            headers["X-PumpPilot-Nonce"], "GET", target, b"",
            headers["X-PumpPilot-Signature"], now=1798300000,
        )

    def test_client_rejects_non_loopback_cleartext_http(self):
        with self.assertRaisesRegex(ValueError, "loopback"):
            fetch_json(
                "http://example.com:8080", "/research/v1/health",
                "research-bridge-secret-" + ("r" * 40),
            )

    def test_bridge_registers_get_only_routes(self):
        app = web.Application()
        pool_key = web.AppKey("test_pool", object)
        register_routes(app, pool_key, "", "")
        routes = [route for route in app.router.routes()
                  if route.resource.canonical.startswith("/research/v1/")]
        self.assertEqual(len(routes), 6)
        self.assertTrue(all(route.method == "GET" for route in routes))


if __name__ == "__main__":
    unittest.main()
