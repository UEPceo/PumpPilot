import unittest
from datetime import datetime, timedelta, timezone

from collector.provider_pair import (
    configured_provider_ids, configured_tiebreaker_id,
    healthy_provider_ids, provider_pair_healthy,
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
             "last_heartbeat_at": now - timedelta(seconds=2), "last_slot": 1000},
            {"provider_id": "solana-public", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=3), "last_slot": 1010},
        ]
        self.assertTrue(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))

    def test_healthy_provider_ids_lists_only_fresh_healthy_feeds(self):
        now = datetime.now(timezone.utc)
        feeds = [
            {"provider_id": "chainstack", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now - timedelta(seconds=2), "last_slot": 1000},
            {"provider_id": "solana-public", "connected": True, "integrity_blocked": True,
             "last_heartbeat_at": now - timedelta(seconds=3), "last_slot": 1010},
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
             "last_heartbeat_at": now, "last_slot": 1000},
            {"provider_id": "helius", "connected": False, "integrity_blocked": False,
             "last_heartbeat_at": now, "last_slot": 1000},
        ]
        self.assertFalse(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))

    def test_rejects_stale_or_blocked_configured_provider(self):
        now = datetime.now(timezone.utc)
        feeds = [
            {"provider_id": "chainstack", "connected": True, "integrity_blocked": False,
             "last_heartbeat_at": now, "last_slot": 1000},
            {"provider_id": "solana-public", "connected": True, "integrity_blocked": True,
             "last_heartbeat_at": now, "last_slot": 1000},
        ]
        self.assertFalse(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))
        feeds[1]["integrity_blocked"] = False
        feeds[1]["last_heartbeat_at"] = now - timedelta(seconds=31)
        self.assertFalse(provider_pair_healthy(feeds, ("chainstack", "solana-public"), now=now))


class ConfiguredTiebreakerTests(unittest.TestCase):
    def test_reads_configured_tiebreaker(self):
        self.assertEqual(
            configured_tiebreaker_id({
                "SOLANA_PROVIDER_A_ID": "publicnode",
                "SOLANA_PROVIDER_B_ID": "solana-public",
                "SOLANA_PROVIDER_C_ID": "alchemy",
                "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/key",
            }),
            ("alchemy", "https://solana-mainnet.g.alchemy.com/v2/key"),
        )

    def test_absent_tiebreaker_is_inert(self):
        self.assertIsNone(configured_tiebreaker_id({}))
        self.assertIsNone(configured_tiebreaker_id({
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
        }))

    def test_empty_id_or_http_fails_closed(self):
        base = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_C_ID": "alchemy",
            "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/key",
        }
        self.assertIsNone(configured_tiebreaker_id({**base, "SOLANA_PROVIDER_C_ID": "  "}))
        self.assertIsNone(configured_tiebreaker_id({**base, "SOLANA_PROVIDER_C_HTTP": ""}))
        self.assertIsNone(configured_tiebreaker_id(
            {**base, "SOLANA_PROVIDER_C_HTTP": "http://solana-mainnet.g.alchemy.com/v2/key"}))
        self.assertIsNone(configured_tiebreaker_id(
            {**base, "SOLANA_PROVIDER_C_HTTP": "wss://solana-mainnet.g.alchemy.com/v2/key"}))

    def test_tiebreaker_colliding_with_the_pair_fails_closed(self):
        base = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/key",
        }
        self.assertIsNone(configured_tiebreaker_id({**base, "SOLANA_PROVIDER_C_ID": "publicnode"}))
        self.assertIsNone(configured_tiebreaker_id({**base, "SOLANA_PROVIDER_C_ID": "solana-public"}))


if __name__ == "__main__":
    unittest.main()
