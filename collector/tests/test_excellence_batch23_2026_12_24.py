"""Batch 23 (2026-12-24): close the first PAPER trade.

Production: 24 h shadow organic max 6/8 with unique max 92/20 and
1,529 snapshots at unique>=20 -- market exists, coincidence decays.
Hot cycles run 17-26 s, wakeup was disabled and only fired on
discovery, the second hot envelope aged behind the first mint's
decision quote, failover counted attempts instead of completions,
counted_actors was not gate-identical, and the fresh-quote
attestation dropped the tuple import replay needed. Entry bars
organic 8 / unique 20, free ceilings and LIVE-off unchanged.
"""
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class Batch23Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.worker = (ROOT / "collector/worker.py").read_text()
        cls.daemon = (
            ROOT / "engine/src/bin/paper_runtime_daemon.rs").read_text()

    def test_wakeup_after_hot_decode_completion(self):
        self.assertIn("emit_candidate_wakeup(completed)", self.worker)
        self.assertIn("emit_candidate_wakeup,", self.worker)

    def test_failover_counts_completed_not_attempts(self):
        self.assertIn('"decoded_attempts": completed', self.worker)
        # Batch 36: the single reserved graph slot became a batch;
        # slots that finalized nothing (lease_held) still return to
        # the other mint, now counted over every graph result.
        self.assertIn("unused += graph_reserved_count - graph_completed",
                      self.worker)
        self.assertIn("if result is True", self.worker)

    def test_counted_actors_gate_identical_delta(self):
        self.assertIn("d.direction_consistent=TRUE", self.worker)
        self.assertIn(
            "d.balance_status IN ('complete','quote_delta_missing')",
            self.worker)

    def test_hot_envelope_refetch(self):
        self.assertIn("hot_envelope_needs_refetch", self.daemon)
        self.assertIn("HOT_ENVELOPE_REFETCH_AGE_MS: u64 = 3_000",
                      self.daemon)

    def test_attestation_complete_tuple_replay(self):
        for field in ("sell_depth_to_position_ratio",
                      "round_trip_cost_fraction",
                      "buy_price_impact_pct"):
            self.assertGreaterEqual(self.daemon.count(field), 3, field)
        self.assertIn("refresh_rugpull_sell_quote_tuple(\n"
                      "                    sell_output, age_ms, impact, depth)",
                      self.daemon)
        self.assertIn("refresh_execution_fresh_quote(\n"
                      "                    age_ms, depth, cost, buy_impact",
                      self.daemon)


if __name__ == "__main__":
    unittest.main()
