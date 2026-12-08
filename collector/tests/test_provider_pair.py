import unittest
from datetime import datetime, timedelta, timezone

from collector.provider_pair import configured_provider_ids, provider_quorum_healthy


class ConfiguredProviderQuorumTests(unittest.TestCase):
    def ids(self):
        return ("chainstack", "solana-public", "alchemy")

    def feeds(self, now):
        return [
            {"provider_id": "chainstack", "enabled": True, "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=2)},
            {"provider_id": "solana-public", "enabled": True, "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=3)},
            {"provider_id": "alchemy", "enabled": True, "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=1)},
        ]

    def test_reads_three_distinct_configured_ids(self):
        self.assertEqual(configured_provider_ids({
            "SOLANA_PROVIDER_A_ID": "chainstack",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_C_ID": "alchemy",
        }), self.ids())

    def test_missing_or_duplicate_ids_fail_closed(self):
        self.assertEqual(configured_provider_ids({}), ())
        self.assertEqual(configured_provider_ids({
            "SOLANA_PROVIDER_A_ID": "chainstack",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_C_ID": "chainstack",
        }), ())

    def test_two_healthy_of_three_are_sufficient(self):
        now = datetime.now(timezone.utc)
        feeds = self.feeds(now)
        feeds[0]["connected"] = False
        self.assertTrue(provider_quorum_healthy(feeds, self.ids(), now=now))

    def test_one_healthy_of_three_fails_closed(self):
        now = datetime.now(timezone.utc)
        feeds = self.feeds(now)
        feeds[0]["connected"] = False
        feeds[1]["integrity_blocked"] = True
        self.assertFalse(provider_quorum_healthy(feeds, self.ids(), now=now))

    def test_disabled_provider_does_not_count_toward_quorum(self):
        now = datetime.now(timezone.utc)
        feeds = self.feeds(now)
        feeds[0]["enabled"] = False
        self.assertTrue(provider_quorum_healthy(feeds, self.ids(), now=now))
        feeds[1]["enabled"] = False
        self.assertFalse(provider_quorum_healthy(feeds, self.ids(), now=now))

    def test_requires_exact_configured_feed_set(self):
        now = datetime.now(timezone.utc)
        feeds = self.feeds(now)[:2]
        self.assertFalse(provider_quorum_healthy(feeds, self.ids(), now=now))
        feeds.append({"provider_id": "unconfigured", "enabled": True, "connected": True,
                      "integrity_blocked": False, "last_heartbeat_at": now})
        self.assertTrue(provider_quorum_healthy(feeds, self.ids(), now=now))

    def test_stale_or_blocked_feed_does_not_count_toward_quorum(self):
        now = datetime.now(timezone.utc)
        feeds = self.feeds(now)
        feeds[0]["integrity_blocked"] = True
        self.assertTrue(provider_quorum_healthy(feeds, self.ids(), now=now))
        feeds[1]["last_heartbeat_at"] = now - timedelta(seconds=31)
        self.assertFalse(provider_quorum_healthy(feeds, self.ids(), now=now))


if __name__ == "__main__":
    unittest.main()
