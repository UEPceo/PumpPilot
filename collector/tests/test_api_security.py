import time
import types
import unittest

from aiohttp import web

from collector.api import (
    INTERNAL_DEVNET_SECRET_KEY, INTERNAL_PAPER_SECRET_KEY, POOL_KEY,
    api_bind_host, authenticate_internal_devnet, authenticate_internal_paper,
    create_app,
)
from collector.auth import (
    ACCESS_TTL_SECONDS, contains_sensitive_key, has_scope,
    issue_access_token, validate_lab_event, verify_access_token,
    internal_request_signature, verify_internal_request,
)


class AuthTests(unittest.TestCase):
    def setUp(self):
        self.secret = "x" * 48


    def test_api_routes_are_registered_and_signing_secret_is_required(self):
        app = create_app(object(), self.secret)
        paths = {route.resource.canonical for route in app.router.routes()}
        self.assertIn("/health", paths)
        self.assertIn("/v1/graph/cursor", paths)
        self.assertIn("/v1/graph/neighborhood", paths)
        self.assertIn("/v1/graph/stream", paths)
        self.assertIn("/internal/v1/devnet/orca/swap", paths)
        self.assertIn("/internal/v1/devnet/orca/executions/{execution_id}/recover", paths)
        self.assertIn("/internal/v1/devnet/pump/plan", paths)
        self.assertIn("/internal/v1/devnet/pump/swap", paths)
        self.assertIn("/internal/v1/devnet/pump/executions/{execution_id}/recover", paths)
        self.assertIn("/internal/v1/paper/runtime-heartbeat", paths)
        self.assertIn("/internal/v1/paper/observation", paths)
        self.assertIn("/internal/v1/paper/localnet-candidate-intent", paths)
        self.assertIn("/internal/v1/paper/entry", paths)
        self.assertIn("/internal/v1/paper/exit", paths)
        self.assertIn("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/exit-engine-state", paths)
        self.assertIn("/internal/v1/paper/exit-engine-state", paths)
        self.assertIn("/internal/v1/paper/local-executions/reconciled", paths)
        self.assertIn("/internal/v1/paper/accounts/{account_id}/edge-history", paths)
        self.assertIn("/internal/v1/paper/freeze", paths)
        self.assertIn("/internal/v1/paper/position-directive", paths)
        self.assertIn("/internal/v1/market/{mint}/context", paths)
        self.assertIn("/internal/v1/market/{mint}/paper-position-exit-quote", paths)
        self.assertIn("/v1/lab/sessions/{session_id}/end", paths)
        self.assertIn("/v1/lab/sessions/{session_id}/ws", paths)
        self.assertIn("/research/v1/health", paths)
        self.assertIn("/research/v1/capabilities", paths)
        self.assertIn("/research/v1/metrics", paths)
        self.assertIn("/research/v1/opportunities", paths)
        self.assertIn("/research/v1/trades", paths)
        self.assertIn("/research/v1/data-quality", paths)
        with self.assertRaises(ValueError):
            create_app(object(), "too-short")

    def test_scoped_token_round_trip(self):
        token = issue_access_token(self.secret, "device-1", "session-1",
                                   ["graph:read", "lab:write"], now=1000)
        claims = verify_access_token(token, self.secret, now=1001)
        self.assertEqual(claims["sub"], "device-1")
        self.assertTrue(has_scope(claims, "graph:read"))
        self.assertFalse(has_scope(claims, "lab:read"))
        self.assertEqual(claims["exp"], 1000 + ACCESS_TTL_SECONDS)

    def test_rejects_expired_or_tampered_tokens(self):
        token = issue_access_token(self.secret, "device-1", "session-1",
                                   ["graph:read"], now=1000)
        with self.assertRaises(ValueError):
            verify_access_token(token, self.secret, now=2000)
        with self.assertRaises(ValueError):
            verify_access_token(token[:-1] + ("A" if token[-1] != "A" else "B"),
                                self.secret, now=1001)

    def test_rejects_short_signing_secret(self):
        with self.assertRaises(ValueError):
            issue_access_token("short", "device-1", "session-1", ["graph:read"])

    def test_strategy_observation_metadata_does_not_trigger_sensitive_key_filter(self):
        # "authorization" is reserved for credential-like values. The observation
        # metadata must describe the entry gate without using that sensitive key.
        self.assertFalse(contains_sensitive_key({"entry_gate_supported": False}))
        self.assertTrue(contains_sensitive_key({"entry_authorization_supported": False}))

    def test_holder_envelope_depth_within_bound_but_secret_still_caught(self):
        # Hot evidence nesting reaches depth 9-12 legitimately; the
        # old cap of 8 rejected exactly the mints with fresh dual
        # holders as "sensitive" (2026-12-18).
        deep = {"a": {"b": {"c": {"d": {"e": {"f": {"g": {"h": {"i": 1}}}}}}}}}
        self.assertFalse(contains_sensitive_key(deep))
        secret = {"a": {"b": {"c": {"d": {"e": {"f": {"g": {"h": {"seed_phrase": "x"}}}}}}}}}
        self.assertTrue(contains_sensitive_key(secret))

    def test_rejects_sensitive_telemetry_fields(self):
        self.assertTrue(contains_sensitive_key({"nested": {"seed_phrase": "never"}}))
        with self.assertRaises(ValueError):
            validate_lab_event({
                "sequence_no": 1, "event_type": "collector_status",
                "occurred_at": "2026-12-01T10:00:00Z",
                "payload": {"authorization": "Bearer secret"},
            })


    def test_rejects_camel_case_secrets_and_non_string_event_type(self):
        self.assertTrue(contains_sensitive_key({"walletPrivateKey": "never"}))
        base = {"sequence_no": 1, "event_type": ["not", "a", "string"],
                "occurred_at": "2026-12-01T10:00:00Z", "payload": {}}
        with self.assertRaises(ValueError):
            validate_lab_event(base)

    def test_validates_sequence_type_and_timestamp_timezone(self):
        base = {"sequence_no": 1, "event_type": "collector_status",
                "occurred_at": "2026-12-01T10:00:00Z", "payload": {"healthy": False}}
        self.assertEqual(validate_lab_event(base)["sequence_no"], 1)
        with self.assertRaises(ValueError):
            validate_lab_event({**base, "sequence_no": True})
        with self.assertRaises(ValueError):
            validate_lab_event({**base, "occurred_at": "2026-12-01T10:00:00"})

    def test_rejects_unknown_event_types_and_oversized_payloads(self):
        base = {"sequence_no": 1, "event_type": "arbitrary",
                "occurred_at": "2026-12-01T10:00:00Z", "payload": {}}
        with self.assertRaises(ValueError):
            validate_lab_event(base)
        with self.assertRaises(ValueError):
            validate_lab_event({**base, "event_type": "collector_status",
                                "payload": {"data": "x" * (49 * 1024)}})


    def test_internal_hmac_binds_method_path_body_and_timestamp(self):
        timestamp = "1796198400"
        nonce = "nonce-0123456789abcdef"
        body = b'{"action":"EnterPaper"}'
        signature = internal_request_signature(
            self.secret, timestamp, nonce, "POST", "/internal/v1/paper/entry", body
        )
        verify_internal_request(
            self.secret, timestamp, nonce, "POST",
            "/internal/v1/paper/entry", body, signature, now=1796198400,
        )
        for args in (
            (self.secret, timestamp, nonce, "GET", "/internal/v1/paper/entry", body, signature, 1796198400),
            (self.secret, timestamp, nonce, "POST", "/internal/v1/paper/exit", body, signature, 1796198400),
            (self.secret, timestamp, nonce, "POST", "/internal/v1/paper/entry", body + b" ", signature, 1796198400),
            (self.secret, timestamp, nonce, "POST", "/internal/v1/paper/entry", body, signature, 1796198500),
        ):
            with self.assertRaises(ValueError):
                verify_internal_request(*args)

    def test_internal_hmac_rejects_short_secrets_and_bad_nonces(self):
        with self.assertRaises(ValueError):
            internal_request_signature("short", "100", "nonce-0123456789", "GET", "/x", b"")
        with self.assertRaises(ValueError):
            verify_internal_request(
                self.secret, "1000", "short", "GET", "/x", b"", "0" * 64, now=1000
            )


class _FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *exc):
        return False


class _FakeConn:
    def __init__(self):
        self.nonces = set()

    async def fetchval(self, _sql, nonce):
        if nonce in self.nonces:
            return None
        self.nonces.add(nonce)
        return nonce

    async def execute(self, *_args):
        return None

    def transaction(self):
        return _FakeTransaction()


class _FakeAcquire:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self):
        self.conn = _FakeConn()

    def acquire(self):
        return _FakeAcquire(self.conn)


class InternalSecretSeparationTests(unittest.IsolatedAsyncioTestCase):
    """Audit §6 F3: PAPER, Devnet and LIVE HMAC secrets must be independent."""

    def setUp(self):
        self.jwt_secret = "j" * 48
        self.paper_secret = "p" * 48
        self.devnet_secret = "d" * 48
        self.live_secret = "l" * 48
        self.research_secret = "r" * 48

    def _signed_request(self, signing_secret, path, app_secret, secret_key):
        now = int(time.time())
        timestamp = str(now)
        nonce = "nonce-0123456789abcdef"
        body = b'{"request":"test"}'
        signature = internal_request_signature(
            signing_secret, timestamp, nonce, "POST", path, body,
        )
        return types.SimpleNamespace(
            app={secret_key: app_secret, POOL_KEY: _FakePool()},
            headers={
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": signature,
            },
            method="POST",
            path=path,
        ), body

    def test_create_app_accepts_distinct_internal_and_research_secrets(self):
        app = create_app(
            object(), self.jwt_secret, self.paper_secret,
            self.devnet_secret, self.live_secret, self.research_secret,
            "11111111-1111-4111-8111-111111111111",
        )
        self.assertEqual(app[INTERNAL_PAPER_SECRET_KEY], self.paper_secret)
        self.assertEqual(app[INTERNAL_DEVNET_SECRET_KEY], self.devnet_secret)

    def test_create_app_rejects_shared_secrets(self):
        for devnet_secret, live_secret, research_secret in (
            (self.paper_secret, "", ""),
            ("", self.paper_secret, ""),
            (self.devnet_secret, self.devnet_secret, ""),
            ("", "", self.paper_secret),
            (self.devnet_secret, "", self.devnet_secret),
            ("", self.live_secret, self.live_secret),
        ):
            with self.subTest(devnet_secret=bool(devnet_secret),
                              live_secret=bool(live_secret),
                              research_secret=bool(research_secret)):
                with self.assertRaisesRegex(ValueError, "must differ"):
                    create_app(
                        object(), self.jwt_secret, self.paper_secret,
                        devnet_secret, live_secret, research_secret,
                    )

    def test_create_app_rejects_short_research_secret(self):
        with self.assertRaisesRegex(ValueError, "at least 32 bytes"):
            create_app(object(), self.jwt_secret, self.paper_secret, "", "", "short")

    def test_create_app_rejects_short_devnet_or_live_secret(self):
        with self.assertRaisesRegex(ValueError, "at least 32 bytes"):
            create_app(object(), self.jwt_secret, self.paper_secret, "short")
        with self.assertRaisesRegex(ValueError, "at least 32 bytes"):
            create_app(object(), self.jwt_secret, self.paper_secret, "", "short")

    def test_create_app_without_devnet_secret_keeps_paper_working(self):
        app = create_app(object(), self.jwt_secret, self.paper_secret)
        self.assertEqual(app[INTERNAL_DEVNET_SECRET_KEY], "")

    async def test_devnet_auth_accepts_devnet_signed_request(self):
        request, body = self._signed_request(
            self.devnet_secret, "/internal/v1/devnet/pump/swap",
            self.devnet_secret, INTERNAL_DEVNET_SECRET_KEY,
        )
        await authenticate_internal_devnet(request, body)

    async def test_devnet_auth_rejects_paper_signed_request(self):
        request, body = self._signed_request(
            self.paper_secret, "/internal/v1/devnet/pump/swap",
            self.devnet_secret, INTERNAL_DEVNET_SECRET_KEY,
        )
        with self.assertRaises(web.HTTPUnauthorized):
            await authenticate_internal_devnet(request, body)

    async def test_paper_auth_rejects_devnet_signed_request(self):
        request, body = self._signed_request(
            self.devnet_secret, "/internal/v1/paper/entry",
            self.paper_secret, INTERNAL_PAPER_SECRET_KEY,
        )
        with self.assertRaises(web.HTTPUnauthorized):
            await authenticate_internal_paper(request, body)

    async def test_devnet_auth_disabled_without_devnet_secret(self):
        request, body = self._signed_request(
            self.devnet_secret, "/internal/v1/devnet/pump/swap",
            "", INTERNAL_DEVNET_SECRET_KEY,
        )
        with self.assertRaises(web.HTTPServiceUnavailable):
            await authenticate_internal_devnet(request, body)


class ApiBindHostTests(unittest.TestCase):
    """Audit §6 F8: a bare API run binds loopback by default."""

    def test_defaults_to_loopback(self):
        import os
        from unittest.mock import patch

        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("COLLECTOR_API_HOST", None)
            self.assertEqual(api_bind_host(), "127.0.0.1")

    def test_explicit_host_is_honoured(self):
        import os
        from unittest.mock import patch

        with patch.dict(os.environ, {"COLLECTOR_API_HOST": "0.0.0.0"}):
            self.assertEqual(api_bind_host(), "0.0.0.0")
        with patch.dict(os.environ, {"COLLECTOR_API_HOST": "   "}):
            self.assertEqual(api_bind_host(), "127.0.0.1")


if __name__ == "__main__":
    unittest.main()
