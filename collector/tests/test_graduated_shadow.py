"""Graduated-token shadow queue (M3) unit tests.

The shadow's contract, pinned here without a database:

* the verdict on a graduated evidence row is the UNMODIFIED
  discovery router's (assess_candidate) -- a complete row hands off,
  a bare row misses exactly the pieces the curve route would miss;
* insert args always carry the inseparable shadow labels
  (cohort 'graduated_shadow', shadow_authorizes false in the
  payload, venue 'pumpswap');
* the 7-day measurement window opens only while the mode singleton
  is enabled and unelapsed, and an elapsed-but-enabled row is the
  self-disable signal;
* env configuration is bounded and fails closed with the module's
  stable error names;
* the evidence SQL selects its universe from PumpSwap snapshots at
  or above the flow floor and reuses the discovery aggregates
  (dual-provider flow proof, sticky-pair candle suffix, wallet
  graph) instead of inventing parallel definitions.
"""
import unittest
from datetime import datetime, timedelta, timezone

from collector import graduated_shadow as gs

NOW = datetime(2026, 12, 27, 22, 0, tzinfo=timezone.utc)


def _complete_row(**overrides):
    row = {
        "mint": "GraduatedMint1111111111111111111111111111111",
        "pair_address": "PumpSwapPair11111111111111111111111111111111",
        "universe_volume_h1_usd": "25000.00",
        "snapshot_id": 123,
        "price_usd": "0.0042",
        "liquidity_usd": "85000.00",
        "market_data_age_ms": 12_000,
        "dual_provider_flow_events": 21,
        "unique_buyers_5m": 9,
        "unique_sellers_5m": 6,
        "candles_1m_count": 44,
        "graph_edge_count": 31,
        "graph_connected_wallets": 18,
        "graph_event_count": 57,
        "graph_relation_types": 3,
        "graph_evidence_count": 1,
        "graph_latest_event_age_ms": 30_000,
        "launch_completeness": "complete",
        "checkpoint_completeness": "partial",
        "sell_quote_available": None,
        "sell_quote_age_ms": None,
        "sell_depth_to_position_ratio": None,
        "sell_price_impact_pct": None,
        "creator_sold_supply_pct": None,
        "related_wallet_sold_supply_pct": None,
        "top1_holder_pct": None,
        "top5_holder_pct": None,
        "top10_holder_pct": None,
    }
    row.update(overrides)
    return row


class WindowTests(unittest.TestCase):
    def _mode(self, **overrides):
        mode = {
            "enabled": True,
            "window_started_at": NOW,
            "window_days": 7,
            "disabled_at": None,
            "disabled_reason": None,
        }
        mode.update(overrides)
        return mode

    def test_open_inside_window(self):
        self.assertTrue(gs.shadow_window_open(
            self._mode(), now=NOW + timedelta(days=6, hours=23)))

    def test_closed_at_window_end(self):
        self.assertFalse(gs.shadow_window_open(
            self._mode(), now=NOW + timedelta(days=7)))

    def test_closed_when_disabled_or_missing(self):
        self.assertFalse(gs.shadow_window_open(
            self._mode(enabled=False), now=NOW))
        self.assertFalse(gs.shadow_window_open(None, now=NOW))
        self.assertFalse(gs.shadow_window_open({}, now=NOW))

    def test_closed_without_window_start(self):
        self.assertFalse(gs.shadow_window_open(
            self._mode(window_started_at=None), now=NOW))

    def test_elapsed_latches_only_when_still_enabled(self):
        self.assertTrue(gs.shadow_window_elapsed(
            self._mode(), now=NOW + timedelta(days=8)))
        self.assertFalse(gs.shadow_window_elapsed(
            self._mode(enabled=False), now=NOW + timedelta(days=8)))
        self.assertFalse(gs.shadow_window_elapsed(
            self._mode(), now=NOW + timedelta(days=1)))


class EnvConfigTests(unittest.TestCase):
    def test_enabled_defaults_on_and_honours_explicit_off(self):
        self.assertTrue(gs.graduated_shadow_enabled({}))
        self.assertTrue(gs.graduated_shadow_enabled(
            {"COLLECTOR_GRADUATED_SHADOW_ENABLED": "true"}))
        for raw in ("false", "0", "no", "off", "FALSE"):
            self.assertFalse(gs.graduated_shadow_enabled(
                {"COLLECTOR_GRADUATED_SHADOW_ENABLED": raw}))

    def test_interval_bounds(self):
        self.assertEqual(gs.cycle_interval_seconds({}), 300.0)
        self.assertEqual(gs.cycle_interval_seconds(
            {"COLLECTOR_GRADUATED_SHADOW_INTERVAL_SECONDS": "120"}), 120.0)
        for raw in ("30", "3600", "abc"):
            with self.assertRaises(RuntimeError):
                gs.cycle_interval_seconds(
                    {"COLLECTOR_GRADUATED_SHADOW_INTERVAL_SECONDS": raw})

    def test_limit_and_reevaluation_bounds(self):
        self.assertEqual(gs.cycle_limit({}), gs.CYCLE_LIMIT)
        self.assertEqual(gs.reevaluation_minutes({}),
                         gs.REEVALUATION_MINUTES)
        with self.assertRaises(RuntimeError):
            gs.cycle_limit({"COLLECTOR_GRADUATED_SHADOW_CYCLE_LIMIT": "0"})
        with self.assertRaises(RuntimeError):
            gs.reevaluation_minutes(
                {"COLLECTOR_GRADUATED_SHADOW_REEVALUATION_MINUTES": "2"})

    def test_volume_floor_default_and_validation(self):
        self.assertEqual(gs.min_volume_h1_usd({}), gs.MIN_VOLUME_H1_USD)
        self.assertEqual(str(gs.min_volume_h1_usd(
            {"COLLECTOR_GRADUATED_SHADOW_MIN_VOLUME_H1_USD": "5000"})),
            "5000")
        with self.assertRaises(RuntimeError):
            gs.min_volume_h1_usd(
                {"COLLECTOR_GRADUATED_SHADOW_MIN_VOLUME_H1_USD": "-1"})


class InsertArgsTests(unittest.TestCase):
    def test_complete_row_hands_off_in_shadow(self):
        (args,) = gs.shadow_insert_args([_complete_row()])
        (mint, pair, state, handoff, score, missing_json, age_ms,
         flow, buyers, sellers, candles, edges, graph_evidence,
         launch_completeness, volume, liquidity, evidence_json) = args
        self.assertEqual(state, "awaiting_engine_input")
        self.assertTrue(handoff)
        self.assertEqual(missing_json, "[]")
        self.assertEqual(buyers, 9)
        self.assertEqual(candles, 44)
        self.assertEqual(launch_completeness, "complete")
        self.assertEqual(volume, "25000.00")

    def test_bare_row_misses_the_curve_pieces(self):
        (args,) = gs.shadow_insert_args([_complete_row(
            market_data_age_ms=None, price_usd=None, liquidity_usd=None,
            dual_provider_flow_events=0, unique_buyers_5m=0,
            candles_1m_count=0, launch_completeness="partial",
            graph_edge_count=0, graph_evidence_count=0)])
        state, handoff = args[2], args[3]
        missing = set(__import__("json").loads(args[5]))
        self.assertEqual(state, "awaiting_evidence")
        self.assertFalse(handoff)
        self.assertEqual(missing, {
            "fresh_market_snapshot",
            "dual_provider_reconciled_flow",
            "minimum_unique_buyers",
            "one_minute_candle_history",
            "complete_launch_metadata",
            "fresh_onchain_wallet_graph",
        })

    def test_risk_blockers_stay_blocked_in_shadow(self):
        (args,) = gs.shadow_insert_args([_complete_row(
            creator_sold_supply_pct="4.5",
            related_wallet_sold_supply_pct="0.5",
            top1_holder_pct="10", top5_holder_pct="30",
            top10_holder_pct="50")])
        self.assertEqual(args[2], "blocked")
        self.assertFalse(args[3])
        self.assertIn("creator_distribution_detected", args[5])

    def test_payload_is_labelled_shadow_and_json_safe(self):
        import json
        (args,) = gs.shadow_insert_args([_complete_row()])
        payload = json.loads(args[16])
        self.assertEqual(payload["cohort_source"], "graduated_shadow")
        self.assertIs(payload["shadow_authorizes"], False)
        self.assertEqual(payload["source"], "collector_graduated_shadow")
        # Decimal-typed values were serialized as strings, never floats.
        self.assertIsInstance(payload["universe_volume_h1_usd"], str)


class EvidenceSqlTests(unittest.TestCase):
    def test_universe_is_pumpswap_above_flow_floor(self):
        sql = gs.EVIDENCE_SQL
        self.assertIn("dex_id='pumpswap'", sql)
        self.assertIn("volume_h1_usd >= $1", sql)
        self.assertIn("paper_graduated_shadow_observations", sql)

    def test_evidence_aggregates_match_discovery(self):
        sql = gs.EVIDENCE_SQL
        for fragment in (
            "collector_decoded_event_sources",
            "direction_consistent=TRUE",
            "collector_ohlcv_candles",
            "wallet_graph_edges",
            "token_launches",
            "launch_checkpoints",
        ):
            self.assertIn(fragment, sql)

    def test_selection_prefers_judgeable_mints(self):
        # Batch 60: within the due set, complete launches and the
        # freshest universe snapshot are judged first; the
        # least-recently-evaluated rotation remains as tiebreak.
        sql = gs.EVIDENCE_SQL
        self.assertIn("(t.completeness='complete') DESC", sql)
        self.assertIn("u.observed_at DESC", sql)
        self.assertIn("last_eval_at ASC NULLS FIRST", sql)

    def test_insert_never_authorizes(self):
        self.assertIn("'graduated_shadow',FALSE", gs.INSERT_SQL)
        self.assertIn("'pumpswap'", gs.INSERT_SQL)


if __name__ == "__main__":
    unittest.main()
