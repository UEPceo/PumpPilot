import unittest

from collector.api import create_app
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
        self.assertIn("/internal/v1/paper/entry", paths)
        self.assertIn("/internal/v1/paper/exit", paths)
        self.assertIn("/internal/v1/paper/local-executions/reconciled", paths)
        self.assertIn("/internal/v1/paper/accounts/{account_id}/edge-history", paths)
        self.assertIn("/internal/v1/paper/freeze", paths)
        self.assertIn("/internal/v1/paper/position-directive", paths)
        self.assertIn("/internal/v1/market/{mint}/context", paths)
        self.assertIn("/internal/v1/market/{mint}/paper-position-exit-quote", paths)
        self.assertIn("/v1/lab/sessions/{session_id}/end", paths)
        self.assertIn("/v1/lab/sessions/{session_id}/ws", paths)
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


if __name__ == "__main__":
    unittest.main()
