from datetime import datetime, timezone
from decimal import Decimal
import unittest

from collector.paper_attribution import build_report


class PaperAttributionTests(unittest.TestCase):
    def setUp(self):
        self.account = {
            "account_id": "00000000-0000-0000-0000-000000000001",
            "account_mode": "research",
            "label": "test",
            "starting_capital_sol": Decimal("10"),
            "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "paused": False,
            "entries_frozen": False,
        }

    def test_closed_trade_reconciles_realized_pnl_and_fees(self):
        positions = [{
            "position_id": "p1", "mint": "mint1", "status": "closed",
            "position_mode": "research", "opened_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "closed_at": datetime(2026, 1, 1, 0, 5, tzinfo=timezone.utc),
            "realized_net_pnl_sol": Decimal("-0.02"),
            "decision": {"action": "EnterPaperResearch", "evidence": {"risk": "unknown"}},
        }]
        fills = [
            {"position_id": "p1", "side": "buy", "fill_index": 0, "occurred_at": "1",
             "fee_sol": Decimal("0.001"), "slippage_fraction": Decimal("0.002"),
             "realized_net_pnl_sol": Decimal("0")},
            {"position_id": "p1", "side": "sell", "fill_index": 0, "occurred_at": "2",
             "fee_sol": Decimal("0.001"), "slippage_fraction": Decimal("0.003"),
             "realized_net_pnl_sol": Decimal("-0.02")},
        ]
        report = build_report(self.account, positions, fills, [], [])
        self.assertEqual(report["summary"]["realized_net_pnl_sol"], "-0.02")
        self.assertEqual(report["summary"]["fees_sol"], "0.002")
        self.assertEqual(report["summary"]["closed_position_pnl_reconciliation_failures"], 0)
        self.assertTrue(report["summary"]["realized_metrics_reconciliation_valid"])
        self.assertEqual(report["summary"]["realized_close_sequence_max_drawdown_sol"], "0.02")
        self.assertEqual(report["trades"][0]["loss_attribution_status"], "unclassified_exit_reason_missing")

    def test_exit_intent_is_reported_without_claiming_causal_root_cause(self):
        positions = [{
            "position_id": "p3", "mint": "mint3", "status": "closed",
            "position_mode": "research", "realized_net_pnl_sol": Decimal("-0.02"),
            "decision": {},
        }]
        fills = [{
            "position_id": "p3", "side": "sell", "fill_index": 0, "occurred_at": "2",
            "fee_sol": Decimal("0.001"), "slippage_fraction": Decimal("0.01"),
            "realized_net_pnl_sol": Decimal("-0.02"),
            "exit_reason": "liquidity_risk",
            "exit_context": {"source": "paper_supervisor", "rule_version": "exit-v1"},
        }]
        report = build_report(self.account, positions, fills, [], [])
        trade = report["trades"][0]
        self.assertEqual(trade["loss_attribution_status"], "exit_intent_recorded_not_causal")
        self.assertEqual(trade["exit_reason_breakdown"]["liquidity_risk"]["negative_realized_pnl_sol"], "0.02")
        self.assertEqual(report["summary"]["exit_intent_loss_distribution_sol"]["liquidity_risk"], "0.02")
        self.assertEqual(report["summary"]["loss_cause_attribution"], "not_causal_root_cause_exit_intent_only")

    def test_mismatch_is_reported_not_silently_reconciled(self):
        positions = [{
            "position_id": "p2", "mint": "mint2", "status": "closed",
            "position_mode": "validated", "realized_net_pnl_sol": Decimal("-0.01"),
            "decision": {},
        }]
        fills = [{
            "position_id": "p2", "side": "sell", "fill_index": 0, "occurred_at": "2",
            "fee_sol": Decimal("0"), "slippage_fraction": Decimal("0"),
            "realized_net_pnl_sol": Decimal("-0.009"),
        }]
        report = build_report(self.account, positions, fills, [], [])
        self.assertEqual(report["summary"]["closed_position_pnl_reconciliation_failures"], 1)
        self.assertFalse(report["summary"]["realized_metrics_reconciliation_valid"])
        self.assertEqual(report["trades"][0]["pnl_reconciliation_delta_sol"], "-0.001")

    def test_counterfactual_labels_never_enter_realized_metrics(self):
        shadow = [{
            "horizon_seconds": 300, "decision_action": "Reject",
            "shadow_return_fraction": Decimal("0.50"),
        }]
        report = build_report(self.account, [], [], [], shadow)
        self.assertEqual(report["summary"]["realized_net_pnl_sol"], "0")
        self.assertEqual(report["summary"]["positions_closed"], 0)
        self.assertEqual(report["shadow_outcomes"][0]["label_type"],
                         "counterfactual_snapshot_path_not_executable_pnl")

    def test_opportunity_denominator_includes_reject_watch_and_entry(self):
        decisions = [
            {"action": "Reject"}, {"action": "Reject"}, {"action": "Watch"},
            {"action": "EnterPaperResearch"},
        ]
        report = build_report(self.account, [], [], decisions, [])
        self.assertEqual(report["opportunity_counts"], {
            "EnterPaperResearch": 1, "Reject": 2, "Watch": 1
        })


if __name__ == "__main__":
    unittest.main()
