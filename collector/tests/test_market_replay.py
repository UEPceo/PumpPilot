import json
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

from collector.market_replay import build_candidates, load_series, simulate_tier, write_trace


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

    def test_stale_gap_and_low_liquidity_do_not_generate_candidate(self):
        rows = self.rows(["1", "1", "1", "1.1", "1.2", "1.3", "1.4", "1.5"])
        rows[4]["observed_at"] += timedelta(hours=1)
        rows[5]["observed_at"] += timedelta(minutes=10)
        series = load_series(rows)
        candidates = build_candidates(series, lookback=3, holding_snapshots=3,
                                      momentum_threshold_bps=D("100"), max_gap_seconds=180)
        self.assertEqual(candidates, [])
        low = load_series(self.rows(["1", "1", "1", "1.1", "1.2", "1.3", "1.4", "1.5"], liquidity="100"))
        self.assertEqual(build_candidates(low, min_liquidity_usd=D("10000")), [])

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


if __name__ == "__main__":
    unittest.main()
