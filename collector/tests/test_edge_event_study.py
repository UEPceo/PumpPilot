import unittest

from collector.edge_event_study import (
    StudyConfig, buy_tokens, group_by_mint, hac_summary, run_study,
    sell_lamports, simulate, verdict,
)

VSOL, VTOK, REAL = 30_000_000_000, 1_073_000_000_000_000, 793_100_000_000_000


def ev(mint, slot, idx, user, is_buy, vsol, vtok, real, ts, sol=10_000_000, tok=1):
    return {"signature": f"{mint}-{slot}-{idx}", "event_index": idx, "slot": slot, "mint": mint,
            "user_wallet": user, "is_buy": is_buy, "sol_amount": sol, "token_amount": tok,
            "virtual_sol_reserves": vsol, "virtual_token_reserves": vtok,
            "real_token_reserves": real, "event_timestamp": ts}


class CurveMathTests(unittest.TestCase):
    def test_round_trip_loses_fees(self):
        t = buy_tokens(VSOL, VTOK, REAL, 100_000_000, 125)
        self.assertGreater(t, 0)
        k = VSOL * VTOK
        new_sol = VSOL + 100_000_000 - 1_250_000
        back = sell_lamports(new_sol, (k + new_sol - 1) // new_sol, t, 125)
        self.assertLess(back, 100_000_000 * (1 - 0.024))
        self.assertGreater(back, 100_000_000 * (1 - 0.026))

    def test_buy_rejects_more_than_real_reserves(self):
        self.assertEqual(buy_tokens(VSOL, VTOK, 1, 100_000_000, 125), 0)


class SimulationTests(unittest.TestCase):
    def test_flat_curve_is_a_net_loss_and_delay_respected(self):
        events = [dict(mint="m", slot=10 + i, event_index=0, user="u", is_buy=True, sol_amount=0,
                       token_amount=0, vsol=VSOL, vtok=VTOK, real_tok=REAL, ts=i) for i in range(5)]
        t = simulate(events, 0, StudyConfig(delay_slots=2))
        self.assertEqual(t["entry_slot"], 12)
        self.assertLess(t["net_return"], -0.02)

    def test_pump_hits_take_profit(self):
        events = [dict(mint="m", slot=1, event_index=0, user="u", is_buy=True, sol_amount=0, token_amount=0,
                       vsol=VSOL, vtok=VTOK, real_tok=REAL, ts=0)]
        k = VSOL * VTOK
        for i in range(1, 20):
            vsol = VSOL + i * 5_000_000_000
            events.append(dict(mint="m", slot=1 + i, event_index=0, user="u", is_buy=True, sol_amount=0,
                               token_amount=0, vsol=vsol, vtok=k // vsol, real_tok=REAL // 2, ts=i))
        t = simulate(events, 0, StudyConfig(delay_slots=1))
        self.assertEqual(t["exit_reason"], "take_profit")
        self.assertGreater(t["net_return"], 0.35)


class StatsTests(unittest.TestCase):
    def test_hac_and_verdicts(self):
        s = hac_summary([0.1, -0.05] * 20, 5, 1.645)
        self.assertEqual(s["n"], 40)
        self.assertAlmostEqual(s["mean"], 0.025)
        cfg = StudyConfig(min_test_trades=30)
        self.assertEqual(verdict({"n": 5, "lcb": 1, "mean": 1}, None, cfg), "insufficient_evidence")
        self.assertEqual(verdict({"n": 40, "lcb": -0.01, "mean": 0.02}, None, cfg), "kill_lcb_not_positive")
        self.assertEqual(verdict({"n": 40, "lcb": 0.01, "mean": 0.02}, 0.03, cfg), "kill_not_better_than_random")
        self.assertEqual(verdict({"n": 40, "lcb": 0.01, "mean": 0.02}, 0.0, cfg), "paper_candidate")

    def test_run_study_report_shape_and_chronological_split(self):
        rows = []
        for m in range(10):
            for i in range(12):
                vsol = VSOL + i * 1_000_000_000
                rows.append(ev(f"m{m}", 100 * m + i, 0, f"w{i}", True, vsol, VSOL * VTOK // vsol, REAL, i))
        rows.append(dict(rows[0]))  # duplicate provider row is deduplicated
        r = run_study(rows, StudyConfig(min_test_trades=1))
        self.assertEqual(r["mints"], {"total": 10, "train": 6, "test": 4})
        self.assertEqual(r["live_trading"], "blocked")
        self.assertIn(r["hypotheses"]["early_buyer_breadth"]["verdict"],
                      {"paper_candidate", "kill_lcb_not_positive", "kill_not_better_than_random", "insufficient_evidence"})
        self.assertEqual(r["hypotheses"]["early_buyer_breadth"]["test"]["n"], 4)


class MainSchemaAdaptationTests(unittest.TestCase):
    """Columns as they exist on main: 076 fees + 077 transaction_index."""

    def test_same_slot_order_uses_transaction_index_then_unindexed_last(self):
        rows = [
            dict(ev("m", 10, 0, "a", True, VSOL, VTOK, REAL, 0), signature="sa", transaction_index=None),
            dict(ev("m", 10, 5, "b", True, VSOL, VTOK, REAL, 0), transaction_index=2),
            dict(ev("m", 10, 0, "c", True, VSOL, VTOK, REAL, 0), signature="sc", transaction_index=1),
            dict(ev("m", 9, 0, "d", True, VSOL, VTOK, REAL, 0), transaction_index=99),
        ]
        order = [e["user"] for e in group_by_mint(rows)["m"]]
        self.assertEqual(order, ["d", "c", "b", "a"])

    def test_observed_fee_bps_override_config_defaults(self):
        base = [dict(mint="m", slot=10 + i, event_index=0, user="u", is_buy=True,
                     sol_amount=0, token_amount=0, vsol=VSOL, vtok=VTOK,
                     real_tok=REAL, ts=i) for i in range(5)]
        default = simulate(base, 0, StudyConfig(delay_slots=1))
        zero_fee = [dict(e, fee_bps=0) for e in base]
        observed = simulate(zero_fee, 0, StudyConfig(delay_slots=1))
        self.assertGreater(observed["net_return"], default["net_return"])

    def test_normalize_sums_observed_fee_columns(self):
        row = dict(ev("m", 10, 0, "a", True, VSOL, VTOK, REAL, 0),
                   fee_basis_points=95, creator_fee_basis_points=30,
                   transaction_index=7)
        (event,) = group_by_mint([row])["m"]
        self.assertEqual(event["fee_bps"], 125)
        self.assertEqual(event["tx_index"], 7)


if __name__ == "__main__":
    unittest.main()
