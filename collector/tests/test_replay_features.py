import unittest
from datetime import datetime, timedelta, timezone

from collector.replay_features import build_replay_features


class ReplayFeatureTests(unittest.TestCase):
    def setUp(self):
        self.as_of = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)

    def event(self, seconds_ago, relation, actor, provider, event_index=0, creator="creator-a"):
        return {
            "mint": "mint-a",
            "signature": f"sig-{event_index}",
            "event_index": event_index,
            "program_id": "pump-program",
            "actor_wallet": actor,
            "relation": relation,
            "provider_id": provider,
            "creator": creator,
            "observed_at": self.as_of - timedelta(seconds=seconds_ago),
        }

    def test_counts_unique_buyers_and_sellers_in_rolling_windows(self):
        events = [
            self.event(10, "bought", "wallet-a", "rpc-a", 1),
            self.event(10, "bought", "wallet-a", "rpc-b", 1),
            self.event(20, "bought", "wallet-b", "rpc-a", 2),
            self.event(40, "sold", "wallet-c", "rpc-a", 3),
            self.event(240, "bought", "wallet-d", "rpc-a", 4),
            self.event(360, "bought", "wallet-e", "rpc-a", 5),
        ]
        features = build_replay_features(events, self.as_of)["mint-a"]
        self.assertEqual(features["unique_buyers_30s"], 2)
        self.assertEqual(features["unique_buyers_5m"], 3)
        self.assertEqual(features["unique_sellers_30s"], 0)
        self.assertEqual(features["sell_events_5m"], 1)
        self.assertEqual(features["provider_agreement_coverage_pct"], 100 / 5 * 100)
        self.assertIsNone(features["quote_volume_usd"])
        self.assertFalse(features["size_specific_sell_quote_available"])

    def test_creator_sale_is_flagged_but_missing_creator_is_unknown(self):
        events = [self.event(30, "sold", "creator-a", "rpc-a", 1)]
        features = build_replay_features(events, self.as_of)["mint-a"]
        self.assertTrue(features["creator_sold_60s"])
        unknown = [self.event(30, "sold", "creator-a", "rpc-a", 1, creator=None)]
        self.assertIsNone(build_replay_features(unknown, self.as_of)["mint-a"]["creator_sold_60s"])

    def test_future_and_older_than_five_minute_events_are_excluded(self):
        events = [
            self.event(10, "bought", "wallet-a", "rpc-a", 1),
            self.event(-10, "bought", "future-wallet", "rpc-a", 2),
            self.event(301, "bought", "old-wallet", "rpc-a", 3),
        ]
        features = build_replay_features(events, self.as_of)["mint-a"]
        self.assertEqual(features["unique_buyers_5m"], 1)

    def test_naive_timestamp_is_rejected(self):
        with self.assertRaises(ValueError):
            build_replay_features([], datetime(2026, 12, 2, 12, 0))


if __name__ == "__main__":
    unittest.main()
