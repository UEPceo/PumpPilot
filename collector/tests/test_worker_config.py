import unittest
from unittest.mock import patch

from collector.worker import is_slot_regression, load_providers


class ProviderConfigTests(unittest.TestCase):
    def test_requires_exactly_two_providers(self):
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(RuntimeError):
                load_providers()

    def test_rejects_duplicate_provider_hosts(self):
        env = {
            "SOLANA_PROVIDER_A_WS": "wss://rpc.example/a",
            "SOLANA_PROVIDER_A_HTTP": "https://rpc.example/a",
            "SOLANA_PROVIDER_B_WS": "wss://rpc.example/b",
            "SOLANA_PROVIDER_B_HTTP": "https://rpc.example/b",
        }
        with patch.dict("os.environ", env, clear=True):
            with self.assertRaises(RuntimeError):
                load_providers()

    def test_accepts_two_distinct_secure_providers(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "alpha",
            "SOLANA_PROVIDER_A_WS": "wss://alpha.example/ws",
            "SOLANA_PROVIDER_A_HTTP": "https://alpha.example/rpc",
            "SOLANA_PROVIDER_A_BEARER_TOKEN": "secret-a",
            "SOLANA_PROVIDER_B_ID": "beta",
            "SOLANA_PROVIDER_B_WS": "wss://beta.example/ws",
            "SOLANA_PROVIDER_B_HTTP": "https://beta.example/rpc",
            "SOLANA_PROVIDER_B_BEARER_TOKEN": "secret-b",
        }
        with patch.dict("os.environ", env, clear=True):
            providers = load_providers()
        self.assertEqual([p.provider_id for p in providers], ["alpha", "beta"])
        self.assertEqual(providers[0].bearer_token, "secret-a")
        self.assertEqual(providers[1].bearer_token, "secret-b")


    def test_slot_regression_latches_only_when_slot_moves_backwards(self):
        self.assertFalse(is_slot_regression(0, 100))
        self.assertFalse(is_slot_regression(100, 100))
        self.assertFalse(is_slot_regression(100, 101))
        self.assertTrue(is_slot_regression(101, 100))

    def test_rejects_insecure_transport(self):
        env = {
            "SOLANA_PROVIDER_A_WS": "ws://alpha.example/ws",
            "SOLANA_PROVIDER_A_HTTP": "http://alpha.example/rpc",
            "SOLANA_PROVIDER_B_WS": "wss://beta.example/ws",
            "SOLANA_PROVIDER_B_HTTP": "https://beta.example/rpc",
        }
        with patch.dict("os.environ", env, clear=True):
            with self.assertRaises(RuntimeError):
                load_providers()


if __name__ == "__main__":
    unittest.main()
