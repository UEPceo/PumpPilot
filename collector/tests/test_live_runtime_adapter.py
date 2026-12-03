import hashlib, hmac, unittest
from collector.live_runtime_adapter import _signature

class LiveRuntimeAdapterTests(unittest.TestCase):
    def test_signature_matches_collector_canonical_hmac(self):
        secret, timestamp, nonce = "s" * 40, "1700000000", "nonce_0123456789abcdef"
        path, body = "/internal/v1/market/11111111111111111111111111111111/strategy-input-evidence", b""
        canonical = f"{timestamp}\n{nonce}\nGET\n{path}\n{hashlib.sha256(body).hexdigest()}"
        self.assertEqual(_signature(secret, timestamp, nonce, "GET", path, body),
                         hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest())
    def test_short_secret_rejected(self):
        with self.assertRaisesRegex(ValueError, "internal_secret_too_short"):
            _signature("short", "1", "nonce_0123456789", "GET", "/", b"")

if __name__ == "__main__": unittest.main()
