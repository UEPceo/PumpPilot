import unittest
from datetime import datetime, timedelta, timezone

from collector.provider_pair import (
    configured_provider_ids, healthy_provider_ids, provider_pair_healthy,
)


class ConfiguredProviderPairTests(unittest.TestCase):
    def test_reads_distinct_configured_ids(self):
        self.assertEqual(
            configured_provider_ids({
                "SOLANA_PROVIDER_A_ID": "chainstack",
                "SOLANA_PROVIDER_B_ID": "solana-public",
            }),
            ("chainstack", "solana-public"),
        )

    def test_missing_or_duplicate_ids_fail_closed(self):
        self.assertEqual(configured_provider_ids({}), ())
        self.assertEqual(
            configured_provider_ids({
                "SOLANA_PROVIDER_A_ID": "chainstack",
                "SOLANA_PROVIDER_B_ID": "chainstack",
            }),
            (),
        )

    def test_healthy_configured_pair_ignores_unrelated_historical_feed_rows(self):
        now = datetime.now(timezone.utc)
        feeds = [
            {"provider_id": "chainstack", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=2)},
            {"provider_id": "solana-public", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=3)},
        ]
        self.assertTrue(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))

    def test_healthy_provider_ids_lists_only_fresh_healthy_feeds(self):
        now = datetime.now(timezone.utc)
        feeds = [
            {"provider_id": "chainstack", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=2)},
            {"provider_id": "solana-public", "connected": True, "integrity_blocked": True,
             "last_heartbeat_at": now - timedelta(seconds=3)},
        ]
        self.assertEqual(
            healthy_provider_ids(feeds, ("chainstack", "solana-public"), now=now),
            ("chainstack",),
        )
        self.assertEqual(
            healthy_provider_ids([], ("chainstack", "solana-public"), now=now), ()
        )
        now = datetime.now(timezone.utc)
        feeds = [
            {"provider_id": "chainstack", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now},
            {"provider_id": "helius", "connected": False, "integrity_blocked": False,
             "last_heartbeat_at": now},
        ]
        self.assertFalse(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))

    def test_rejects_stale_or_blocked_configured_provider(self):
        now = datetime.now(timezone.utc)
        feeds = [
            {"provider_id": "chainstack", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now},
            {"provider_id": "solana-public", "connected": True, "integrity_blocked": True,
             "last_heartbeat_at": now},
        ]
        self.assertFalse(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))
        feeds[1]["integrity_blocked"] = False
        feeds[1]["last_heartbeat_at"] = now - timedelta(seconds=31)
        self.assertFalse(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))


if __name__ == "__main__":
    unittest.main()
