import json
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

from collector.market_replay import Candidate, build_candidates, filter_candidates_by_onchain_evidence, load_series, simulate_tier, write_trace


class MarketReplayTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 12, 1, tzinfo=timezone.utc)

    def rows(self, prices, *, mint="mint-a", pair="pair-a", liquidity="50000"):
        return [
            {
                "token_mint": mint,
                "pair_address": pair,
                "target_is_base": True,
                "price_usd": str(price),
                "liquidity_usd": liquidity,
                "observed_at": self.start + timedelta(seconds=60 * i),
            }
            for i, price in enumerate(prices)
        ]

    def test_only_valid_base_token_snapshots_are_loaded(self):
        rows = self.rows(["1", "1.1"])
        rows[1]["target_is_base"] = False
        rows.append({**self.rows(["0"], mint="mint-b")[0], "price_usd": "NaN"})
        series = load_series(rows)
        self.assertEqual(len(series[("mint-a", "pair-a")]), 1)
        self.assertNotIn(("mint-b", "pair-a"), series)

    def test_signal_uses_past_observations_and_exit_uses_later_snapshot(self):
        series = load_series(self.rows(["1", "1", "1", "1.02", "1.03", "1.04", "1.05", "1.06"]))
        candidates = build_candidates(series, lookback=3, holding_snapshots=3,
                                      momentum_threshold_bps=D("150"))
        self.assertEqual(len(candidates), 1)
        trade = candidates[0]
        self.assertEqual(trade.entry_at, self.start + timedelta(seconds=180))
        self.assertEqual(trade.exit_at, self.start + timedelta(seconds=360))
        self.assertGreaterEqual(trade.momentum_bps, D("150"))

    def test_future_exit_liquidity_cannot_filter_an_entry(self):
        rows = self.rows(["1", "1", "1", "1.02", "1.03", "1.04", "1.05", "1.06"])
        # Entry is liquid enough; liquidity collapses only after the entry decision.
        rows[6]["liquidity_usd"] = "100"
        rows[7]["liquidity_usd"] = "100"
        series = load_series(rows)
        candidates = build_candidates(
            series, lookback=3, holding_snapshots=3,
            momentum_threshold_bps=D("150"), min_liquidity_usd=D("10000")
        )
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].entry_liquidity, D("50000"))
        self.assertEqual(candidates[0].exit_liquidity, D("100"))

    def test_stale_gap_and_low_liquidity_do_not_generate_candidate(self):
        rows = self.rows(["1", "1", "1", "1.1", "1.2", "1.3", "1.4", "1.5"])
        rows[4]["observed_at"] += timedelta(hours=1)
        rows[5]["observed_at"] += timedelta(minutes=10)
        series = load_series(rows)
        candidates = build_candidates(series, lookback=3, holding_snapshots=3,
                                      momentum_threshold_bps=D("100"), max_gap_seconds=180)
        self.assertEqual(len(candidates), 1)
        self.assertFalse(candidates[0].exit_path_complete)
        low = load_series(self.rows(["1", "1", "1", "1.1", "1.2", "1.3", "1.4", "1.5"], liquidity="100"))
        self.assertEqual(build_candidates(low, min_liquidity_usd=D("10000")), [])

    def test_simulator_does_not_turn_incomplete_exit_path_into_a_fill(self):
        candidate = Candidate(
            1, 2, "mint-gap", "pair-gap", self.start,
            self.start + timedelta(minutes=5), D("1"), D("1.5"),
            D("50000"), D("100"), D("5000"),
            exit_path_complete=False,
        )
        report = simulate_tier([candidate], 1)
        self.assertEqual(report["completed_round_trips"], 0)
        self.assertEqual(report["skipped_unresolved_exit_data"], 1)
        self.assertFalse(report["data_sufficient"])
        self.assertEqual(report["net_pnl_usd"], "0")
        # Nothing was demonstrated: unresolved exit data is UNKNOWN with
        # the missing piece named, never a "fail" verdict.
        self.assertEqual(report["profitability_gate"], "UNKNOWN")
        self.assertIn("exit_data_unresolved_for_1_candidates",
                      report["profitability_gate_reason"])

    def test_portfolio_simulator_allows_bounded_concurrency_and_blocks_overflow(self):
        candidates = [
            Candidate(i, i + 10, f"mint-{i}", f"pair-{i}", self.start,
                      self.start + timedelta(minutes=5), D("1"), D("1.1"),
                      D("50000"), D("50000"), D("100"))
            for i in range(6)
        ]
        report = simulate_tier(candidates, 6, starting_balance_usd=D("10000"),
                               position_fraction=D("0.01"), max_open_positions=2)
        self.assertEqual(report["completed_round_trips"], 2)
        self.assertEqual(report["max_open_positions_observed"], 2)
        self.assertEqual(report["skipped_open_position_limit"], 4)
        self.assertEqual(report["assumptions"]["max_open_positions"], 2)

    def test_portfolio_simulator_rejects_duplicate_mint_and_preserves_reserve(self):
        candidates = [
            Candidate(1, 2, "same-mint", "pair-a", self.start,
                      self.start + timedelta(minutes=5), D("1"), D("1.1"),
                      D("50000"), D("50000"), D("100")),
            Candidate(3, 4, "same-mint", "pair-b", self.start + timedelta(seconds=1),
                      self.start + timedelta(minutes=5), D("1"), D("1.1"),
                      D("50000"), D("50000"), D("100")),
        ]
        report = simulate_tier(candidates, 2, starting_balance_usd=D("10000"),
                               position_fraction=D("0.01"), max_open_positions=5)
        self.assertEqual(report["completed_round_trips"], 1)
        self.assertEqual(report["skipped_same_mint_already_open"], 1)
        self.assertEqual(report["max_open_positions_observed"], 1)

    def test_onchain_gate_requires_provider_quorum_buyers_and_known_creator_state(self):
        entry_at = self.start + timedelta(minutes=3)
        candidate = Candidate(1, 2, "mint-a", "pair-a", entry_at,
                              entry_at + timedelta(minutes=3), D("1"), D("1.1"),
                              D("50000"), D("50000"), D("200"))
        events = []
        for event_index, relation, actor in [
            (1, "bought", "wallet-a"),
            (2, "bought", "wallet-b"),
            (3, "created", "creator-a"),
        ]:
            for provider in ("rpc-a", "rpc-b"):
                events.append({
                    "mint": "mint-a", "signature": f"sig-{event_index}",
                    "event_index": event_index, "program_id": "pump",
                    "actor_wallet": actor, "relation": relation,
                    "provider_id": provider, "_provider_count": 2,
                    "creator": "creator-a",
                    "observed_at": entry_at - timedelta(seconds=10),
                })
        accepted, stats = filter_candidates_by_onchain_evidence([candidate], events)
        self.assertEqual(len(accepted), 1)
        self.assertEqual(accepted[0].unique_buyers_30s, 2)
        self.assertEqual(accepted[0].unique_buyers_5m, 2)
        self.assertEqual(accepted[0].provider_agreement_coverage_pct, D("100"))
        self.assertEqual(stats["accepted_candidates"], 1)

        uncorroborated = [dict(event, provider_id="rpc-a", _provider_count=1) for event in events if event["provider_id"] == "rpc-a"]
        accepted, stats = filter_candidates_by_onchain_evidence([candidate], uncorroborated)
        self.assertEqual(accepted, [])
        self.assertEqual(stats["rejected_by_onchain_signal"], 1)

        unknown_creator = [dict(event, creator=None) for event in events]
        accepted, stats = filter_candidates_by_onchain_evidence([candidate], unknown_creator)
        self.assertEqual(accepted, [])
        self.assertEqual(stats["insufficient_onchain_evidence"], 1)

    def test_replay_drawdown_marks_interim_adverse_price_before_recovery(self):
        path = (
            (self.start, D("1.0")),
            (self.start + timedelta(minutes=1), D("0.80")),
            (self.start + timedelta(minutes=2), D("1.10")),
        )
        candidate = Candidate(
            1, 3, "mint-drawdown", "pair-drawdown", self.start,
            self.start + timedelta(minutes=2), D("1.0"), D("1.10"),
            D("50000"), D("50000"), D("200"), mark_path=path,
        )
        report = simulate_tier(
            [candidate], 1, starting_balance_usd=D("10000"),
            position_fraction=D("0.01"), base_slippage_bps=D("0"),
            fee_bps=D("0"), impact_multiplier=D("0"),
        )
        self.assertEqual(report["completed_round_trips"], 1)
        self.assertGreater(D(report["max_drawdown_usd"]), D("10"))
        self.assertGreater(D(report["net_pnl_usd"]), D("0"))

    def test_paper_balance_charges_both_sides_and_records_net_pnl(self):
        candidate = build_candidates(
            load_series(self.rows(["1", "1", "1", "1.02", "1.03", "1.04", "1.05", "1.06"])),
            lookback=3, holding_snapshots=3, momentum_threshold_bps=D("150"),
        )[0]
        report = simulate_tier([candidate], 1, starting_balance_usd=D("10000"))
        self.assertEqual(report["completed_round_trips"], 1)
        self.assertTrue(report["data_sufficient"])
        self.assertEqual(report["starting_balance_usd"], "10000")
        self.assertNotEqual(report["ending_balance_usd"], "10000")
        self.assertEqual(len(report["trace"]), 1)
        self.assertFalse(report["execution_quote"])
        self.assertEqual(report["replay_semantics"], "indicative_snapshot_counterfactual_not_executable")
        self.assertEqual(report["profitability_gate_scope"], "snapshot_model_only_not_execution_profitability")
        self.assertEqual(report["execution_readiness"], "not_executable_missing_size_specific_quotes_and_onchain_cost_provenance")
        self.assertFalse(report["rust_entry_authorized"])
        self.assertFalse(report["live_orders"])
        self.assertFalse(report["synthetic_market_returns"])

    def test_trace_hash_chain_is_stable_and_line_delimited(self):
        records = [{"sequence": 1, "pnl": "0.1"}, {"sequence": 2, "pnl": "-0.2"}]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "trace.jsonl"
            head = write_trace(path, records)
            lines = path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 2)
        first, second = [json.loads(line) for line in lines]
        self.assertEqual(first["previous_hash"], "0" * 64)
        self.assertEqual(second["previous_hash"], first["hash"])
        self.assertEqual(second["hash"], head)

    def test_insufficient_real_candidates_are_not_fabricated(self):
        report = simulate_tier([], 10, starting_balance_usd=D("10000"))
        self.assertEqual(report["completed_round_trips"], 0)
        self.assertFalse(report["data_sufficient"])
        self.assertEqual(report["ending_balance_usd"], "10000")
        self.assertEqual(report["net_pnl_usd"], "0")
        self.assertEqual(report["profitability_gate"], "UNKNOWN")
        self.assertIn("round_trips_incomplete_0_of_10_requested",
                      report["profitability_gate_reason"])

    def test_completed_winning_replay_passes_and_losing_replay_fails(self):
        def run(exit_price):
            candidate = Candidate(
                1, 2, "mint-verdict", "pair-verdict", self.start,
                self.start + timedelta(minutes=5), D("1"), D(exit_price),
                D("50000"), D("50000"), D("200"),
            )
            return simulate_tier(
                [candidate], 1, starting_balance_usd=D("10000"),
                position_fraction=D("0.01"), base_slippage_bps=D("0"),
                fee_bps=D("0"), impact_multiplier=D("0"),
            )

        winning = run("1.10")
        self.assertEqual(winning["completed_round_trips"], 1)
        self.assertTrue(winning["data_sufficient"])
        self.assertEqual(winning["profitability_gate"], "PASS")
        self.assertEqual(winning["profitability_gate_reason"],
                         "no_losing_round_trips_profit_factor_undefined")

        losing = run("0.90")
        self.assertEqual(losing["completed_round_trips"], 1)
        self.assertTrue(losing["data_sufficient"])
        self.assertEqual(losing["profitability_gate"], "FAIL")
        self.assertEqual(losing["profitability_gate_reason"],
                         "net_pnl_not_positive")


if __name__ == "__main__":
    unittest.main()
