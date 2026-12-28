import unittest
from datetime import datetime, timedelta, timezone

from collector.replay_features import build_replay_features, fetch_replay_event_history


class ReplayFeatureTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.as_of = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)

    def event(self, seconds_ago, relation, actor, provider, event_index=0, creator="creator-a"):
        return {
            "mint": "mint-a", "signature": f"sig-{event_index}",
            "event_index": event_index, "program_id": "pump-program",
            "actor_wallet": actor, "relation": relation, "provider_id": provider,
            "creator": creator, "observed_at": self.as_of - timedelta(seconds=seconds_ago),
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
        self.assertEqual(features["provider_agreement_coverage_pct"], 25.0)
        self.assertIsNone(features["quote_volume_usd"])
        self.assertFalse(features["size_specific_sell_quote_available"])
        self.assertEqual(features["rust_gate_status"]["provider_quorum"], "FAIL")
        self.assertEqual(features["rust_gate_status"]["organic_buyers_30s"], "FAIL")
        self.assertEqual(features["rust_gate_status"]["first_block_external_buyers"], "UNKNOWN")
        self.assertEqual(features["rust_gate_status"]["wash_trade_detection"], "UNKNOWN")
        self.assertFalse(features["rust_entry_eligible"])
        diagnostics = features["rust_gate_diagnostics"]
        self.assertEqual(diagnostics["provider_quorum"]["state"], "FAIL")
        self.assertIn("below_100pct", diagnostics["provider_quorum"]["reason"])
        self.assertIn("launch_slot", diagnostics["first_block_external_buyers"]["reason"])

    def test_unknown_provider_and_creator_evidence_stays_unknown(self):
        events = [self.event(30, "sold", "creator-a", "rpc-a", 1, creator=None)]
        features = build_replay_features(events, self.as_of)["mint-a"]
        self.assertIsNone(features["creator_sold_60s"])
        self.assertEqual(features["rust_gate_status"]["provider_quorum"], "FAIL")
        self.assertEqual(features["rust_gate_status"]["creator_not_selling"], "UNKNOWN")
        self.assertEqual(features["rust_gate_status"]["size_specific_sell_quote"], "UNKNOWN")
        self.assertEqual(features["rust_gate_status"]["all_in_round_trip_cost"], "UNKNOWN")
        diagnostics = features["rust_gate_diagnostics"]
        self.assertIn("not_observable", diagnostics["creator_not_selling"]["reason"])
        self.assertIn("sell_quote", diagnostics["size_specific_sell_quote"]["reason"])
        self.assertIn("cost_provenance", diagnostics["all_in_round_trip_cost"]["reason"])

    def test_fully_corroborated_event_does_not_invent_execution_evidence(self):
        events = [
            self.event(5, "bought", f"wallet-{i}", "rpc-a", i)
            for i in range(25)
        ] + [
            self.event(5, "bought", f"wallet-{i}", "rpc-b", i)
            for i in range(25)
        ]
        features = build_replay_features(events, self.as_of)["mint-a"]
        self.assertEqual(features["rust_gate_status"]["provider_quorum"], "PASS")
        self.assertEqual(features["rust_gate_status"]["organic_buyers_30s"], "PASS")
        self.assertEqual(features["rust_gate_status"]["unique_buyers_5m"], "PASS")
        self.assertEqual(features["rust_gate_status"]["first_block_external_buyers"], "UNKNOWN")
        self.assertFalse(features["rust_entry_eligible"])

    def test_every_gate_diagnostic_carries_a_reason_and_matches_status(self):
        events = [self.event(10, "bought", "wallet-a", "rpc-a", 1)]
        features = build_replay_features(events, self.as_of)["mint-a"]
        diagnostics = features["rust_gate_diagnostics"]
        self.assertEqual(set(diagnostics), set(features["rust_gate_status"]))
        for gate, item in diagnostics.items():
            self.assertEqual(item["state"], features["rust_gate_status"][gate])
            self.assertTrue(item["reason"], gate)
            if item["state"] == "UNKNOWN":
                # An UNKNOWN without the missing piece named would hide
                # ignorance behind a label; every reason must say what
                # evidence is absent.
                self.assertTrue(
                    "absent" in item["reason"] or "not_observable" in item["reason"],
                    f"{gate}: {item['reason']}",
                )

    def test_future_and_older_than_five_minute_events_are_excluded(self):
        events = [
            self.event(10, "bought", "wallet-a", "rpc-a", 1),
            self.event(-10, "bought", "future-wallet", "rpc-a", 2),
            self.event(301, "bought", "old-wallet", "rpc-a", 3),
        ]
        features = build_replay_features(events, self.as_of)["mint-a"]
        self.assertEqual(features["unique_buyers_5m"], 1)

    async def test_history_query_counts_only_exact_provider_event_agreement(self):
        class FakeConnection:
            query = None
            async def fetch(self, query, *args):
                self.query = query
                return [{
                    "mint": "mint-a", "signature": "sig-a", "event_index": 1,
                    "program_id": "pump-program", "actor_wallet": "wallet-a",
                    "relation": "bought", "provider_id": "rpc-a",
                    "observed_at": self.as_of, "creator": "creator-a", "provider_count": 1,
                }]
        conn = FakeConnection()
        conn.as_of = self.as_of
        events = await fetch_replay_event_history(
            conn, ["mint-a"], self.as_of - timedelta(minutes=1), self.as_of,
        )
        self.assertIn("LEFT JOIN LATERAL", conn.query)
        self.assertIn("s.actor_wallet=e.actor_wallet", conn.query)
        self.assertIn("s.relation=e.relation", conn.query)
        self.assertIn("s.instruction_name=e.instruction_name", conn.query)
        self.assertEqual(events[0]["_provider_count"], 1)

    def test_naive_timestamp_is_rejected(self):
        with self.assertRaises(ValueError):
            build_replay_features([], datetime(2026, 12, 2, 12, 0))


if __name__ == "__main__":
    unittest.main()
