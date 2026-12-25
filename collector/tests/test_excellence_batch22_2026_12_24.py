"""Batch 22 (2026-12-24): sell-quote trio, anchored substitution,
hot_typed_complete WARNING, organic yield.

Production diagnosis: quote_validated 7 in research with 40/48
decision attempts unavailable (daemon fired at stored age 45 s
against a 60/100 s claim), execution quote age p50 51 s vs the
3 s gate, organic max 8 with 1/892 hot pairs over both bars,
hot_typed_complete invisible (api logs WARNING, line was INFO).
Every change reorders/substitutes inside existing free ceilings;
organic 8 / unique 20 entry bars and LIVE-off are unchanged.
"""
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 24, 13, 30, tzinfo=timezone.utc)
NOW_MS = int(NOW.timestamp() * 1000)


def _route(age_s, sell_out="900"):
    return {
        "observed_at": NOW - timedelta(seconds=age_s),
        "sell_out_amount_raw": sell_out,
        "sell_price_impact_pct": "1.0",
        "network_fees_complete": True,
        "transfer_fee_complete": True,
    }


def _curve(age_s):
    return {
        "provider_quorum": True, "fee_schedule_complete": True,
        "curve_complete": False, "quote_mint": None,
        "net_quote_payload": {
            "venue": "pump_bonding_curve",
            "sell_quote_net_lamports": 950},
        "sell_impact_pct_gross": "0.5",
        "observed_at": NOW - timedelta(seconds=age_s),
    }


class VenueTrioTests(unittest.TestCase):
    def test_preferred_curve_beats_stale_jupiter(self):
        from collector.strategy_evidence import _venue_sell_quote
        trio = _venue_sell_quote(
            _route(60), _curve(2), NOW_MS,
            preferred_venue="pump_bonding_curve")
        self.assertEqual(trio["sell_quote_out_raw"], 950)
        self.assertEqual(
            trio["sell_quote_observed_at_ms"], NOW_MS - 2_000)

    def test_preferred_venue_no_fallback(self):
        from collector.strategy_evidence import _venue_sell_quote
        trio = _venue_sell_quote(
            _route(2), _curve(200), NOW_MS,
            preferred_venue="pump_bonding_curve")
        self.assertIsNone(trio["sell_quote_out_raw"])

    def test_legacy_precedence_unchanged(self):
        from collector.strategy_evidence import _venue_sell_quote
        trio = _venue_sell_quote(_route(60), _curve(2), NOW_MS)
        self.assertEqual(trio["sell_quote_out_raw"], "900")


class LogGateTests(unittest.TestCase):
    def test_gate_transitions_cooldown_reminder(self):
        from collector.hot_coincidence import TypedCompleteLogGate
        gate = TypedCompleteLogGate()
        five = ["a", "b", "c", "d", "e"]
        six = five + ["f"]
        self.assertEqual(gate.observe("m", five[:4],
                                      generated_at_ms=0), (False, 0))
        self.assertEqual(gate.observe("m", five,
                                      generated_at_ms=1_000), (True, 0))
        # Repetition and set change inside cooldown suppress.
        self.assertEqual(gate.observe("m", five,
                                      generated_at_ms=16_000), (False, 1))
        self.assertEqual(gate.observe("m", six,
                                      generated_at_ms=31_000), (False, 2))
        # Change after cooldown emits with suppressed count.
        self.assertEqual(gate.observe("m", six,
                                      generated_at_ms=62_000), (True, 2))
        # Reminder at 300 s even without change.
        self.assertEqual(gate.observe("m", six,
                                      generated_at_ms=362_000), (True, 0))

    def test_gate_flap_bounded(self):
        from collector.hot_coincidence import TypedCompleteLogGate
        gate = TypedCompleteLogGate()
        five = ["a", "b", "c", "d", "e"]
        emits = 0
        for step in range(20):
            components = five if step % 2 == 0 else five[:4]
            emit, _ = gate.observe(
                "m", components, generated_at_ms=step * 15_000)
            emits += emit
        self.assertLessEqual(emits, 5)

    def test_warning_source(self):
        source = (ROOT / "collector" / "api.py").read_text()
        self.assertIn("TypedCompleteLogGate", source)
        self.assertIn('LOG.warning(\n                "hot_typed_complete',
                      source)
        self.assertNotIn('LOG.info(\n            "hot_typed_complete',
                         source)


class TypedDepthTests(unittest.TestCase):
    def test_execution_without_depth_not_complete(self):
        from collector.hot_coincidence import typed_complete_components
        generated = NOW_MS
        components = {
            name: {"status": "partial",
                   "observed_at_ms": generated - 1_000, "data": {}}
            for name in (
                "token_snapshot", "launch_behaviour",
                "token_control_and_ownership_risk",
                "execution_readiness")}
        components["onchain_graph"] = {
            "status": "partial", "observed_at_ms": generated - 1_000,
            "data": {"provider_agreement_coverage_pct": 100.0,
                     "latest_event_age_ms": 1_000}}
        components["ohlcv_history"] = {
            "status": "available",
            "observed_at_ms": generated - 1_000, "data": {}}
        complete = typed_complete_components(
            components, generated_at_ms=generated)
        self.assertNotIn("execution_readiness", complete)
        components["execution_readiness"]["data"][
            "sell_depth_to_position_ratio"] = 2.5
        complete = typed_complete_components(
            components, generated_at_ms=generated)
        self.assertIn("execution_readiness", complete)


class YieldTests(unittest.TestCase):
    def test_latest_buy_and_quarantine(self):
        from collector.worker import hot_decode_yield_rank, hot_known_yield
        rows = [
            {"signature": "old", "relation": "bought",
             "actor_wallet": "a", "event_index": 0,
             "program_id": "p"},
            {"signature": "fresh", "relation": "bought",
             "actor_wallet": "a", "event_index": 0,
             "program_id": "p"},
            # Provider duplicate of the fresh event.
            {"signature": "fresh", "relation": "bought",
             "actor_wallet": "a", "event_index": 0,
             "program_id": "p"},
            {"signature": "wash", "relation": "bought",
             "actor_wallet": "w", "event_index": 0,
             "program_id": "p"},
            {"signature": "wash", "relation": "sold",
             "actor_wallet": "w", "event_index": 1,
             "program_id": "p"},
            {"signature": "wash", "relation": "bought",
             "actor_wallet": "new", "event_index": 2,
             "program_id": "p"},
        ]
        known = hot_known_yield(rows, set(), set())
        self.assertEqual(hot_decode_yield_rank(known["old"]), 2)
        self.assertEqual(hot_decode_yield_rank(known["fresh"]), 0)
        # Quarantined actor does not penalize the new buyer.
        self.assertEqual(hot_decode_yield_rank(known["wash"]), 0)

    def test_counted_window_source(self):
        source = (ROOT / "collector" / "worker.py").read_text()
        self.assertIn("counted means counted in the 30 s organic",
                      source)


class AnchoredClaimSourceTests(unittest.TestCase):
    def test_claim_anchor_and_record(self):
        quotes = (ROOT / "collector" / "pumpfun_curve_quotes.py"
                  ).read_text()
        self.assertIn("substitution_period_seconds", quotes)
        self.assertIn("GREATEST(pump_quote_poll_state.next_attempt_at",
                      quotes)
        self.assertIn("anchored substitution: success keeps", quotes)
        api = (ROOT / "collector" / "api.py").read_text()
        self.assertIn("substitution_next, substitution_advance = 105, 55",
                      api)
        self.assertIn("substitution_next, substitution_advance = 60, 15",
                      api)
        self.assertIn('"quote_not_due" if substitution', api)
        # Preparation does not arm the decision throttle.
        self.assertEqual(api.count("if not substitution:"), 3)

    def test_route_quote_limit8_selection(self):
        api = (ROOT / "collector" / "api.py").read_text()
        self.assertIn("ORDER BY observed_at DESC,quote_id DESC LIMIT 8",
                      api)
        self.assertIn("first admissible row wins", api)
        self.assertIn("preferred_venue=execution_venue", api)


if __name__ == "__main__":
    unittest.main()
