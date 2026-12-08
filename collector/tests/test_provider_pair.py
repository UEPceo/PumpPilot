import unittest
from datetime import datetime, timedelta, timezone

from collector.provider_pair import (
    configured_provider_ids,
    event_has_configured_pair_quorum,
    provider_pair_healthy,
)


class ConfiguredProviderPairTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)

    def feeds(self):
        return [
            {"provider_id": "chainstack", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": self.now - timedelta(seconds=2)},
            {"provider_id": "solana-public", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": self.now - timedelta(seconds=3)},
        ]

    def test_reads_distinct_configured_ids(self):
        self.assertEqual(configured_provider_ids({
            "SOLANA_PROVIDER_A_ID": "chainstack",
            "SOLANA_PROVIDER_B_ID": "solana-public",
        }), ("chainstack", "solana-public"))

    def test_missing_or_duplicate_ids_fail_closed(self):
        self.assertEqual(configured_provider_ids({}), ())
        self.assertEqual(configured_provider_ids({
            "SOLANA_PROVIDER_A_ID": "chainstack",
            "SOLANA_PROVIDER_B_ID": "chainstack",
        }), ())

    def test_pair_health_ignores_unrelated_historical_feed_rows(self):
        self.assertTrue(provider_pair_healthy(
            self.feeds(), ("chainstack", "solana-public"), now=self.now
        ))

    def test_pair_health_rejects_wrong_provider_identity(self):
        feeds = self.feeds()
        feeds[1]["provider_id"] = "helius"
        self.assertFalse(provider_pair_healthy(
            feeds, ("chainstack", "solana-public"), now=self.now
        ))

    def test_pair_health_rejects_blocked_or_stale_provider(self):
        feeds = self.feeds()
        feeds[1]["integrity_blocked"] = True
        self.assertFalse(provider_pair_healthy(
            feeds, ("chainstack", "solana-public"), now=self.now
        ))
        feeds[1]["integrity_blocked"] = False
        feeds[1]["last_heartbeat_at"] = self.now - timedelta(seconds=31)
        self.assertFalse(provider_pair_healthy(
            feeds, ("chainstack", "solana-public"), now=self.now
        ))

    def test_event_quorum_requires_both_exact_configured_providers(self):
        pair = ("chainstack", "solana-public")
        self.assertTrue(event_has_configured_pair_quorum(pair, pair))
        self.assertFalse(event_has_configured_pair_quorum(pair, ("chainstack", "helius")))
        self.assertFalse(event_has_configured_pair_quorum(pair, ("chainstack",)))
        self.assertFalse(event_has_configured_pair_quorum(pair, ("chainstack", "solana-public", "helius")))


if __name__ == "__main__":
    unittest.main()
