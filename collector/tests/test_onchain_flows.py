from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from collector.onchain_flows import (aggregate_token_flows, classify_capital_flow_event, classify_flow_regime, trace_funding_paths)

WSOL = "So11111111111111111111111111111111111111112"


def event(signature: str, index: int, wallet: str, relation: str, delta: int, *, mint: str = WSOL):
    return {
        "signature": signature, "event_index": index, "program_id": "pump-program",
        "actor_wallet": wallet, "relation": relation, "quote_mint": mint,
        "quote_delta_raw": -delta if relation == "bought" else delta,
        "quote_decimals": 9, "balance_status": "complete",
        "direction_consistent": True, "quote_direction_consistent": True,
        "quote_delta_attribution": "owner_net_transaction_delta_not_instruction_amount",
    }


class OnchainFlowsTests(unittest.TestCase):
    def test_classifies_only_single_swap_with_supported_reconciled_quote(self):
        balance = {
            "balance_status": "complete", "quote_mint": WSOL,
            "quote_delta_raw": -2_000_000_000, "quote_decimals": 9,
            "quote_delta_attribution": "owner_net_transaction_delta_not_instruction_amount",
            "direction_consistent": True, "quote_direction_consistent": True,
        }
        flow = classify_capital_flow_event("bought", balance, 1)
        self.assertEqual(flow["attribution_status"], "single_swap_quote_reconciled")
        self.assertEqual(flow["quote_amount_raw"], 2_000_000_000)
        self.assertEqual(flow["direction"], "inflow_to_token")

    def test_exact_quote_in_instruction_is_attributed_without_wallet_lamport_delta(self):
        flow = classify_capital_flow_event(
            "bought", None, 1,
            {
                "quote_mint": WSOL,
                "quote_amount_raw": "125000000",
                "quote_decimals": 9,
                "source": "pump_idl_buy_exact_quote_in_v2",
            },
        )
        self.assertEqual(flow["attribution_status"], "single_swap_instruction_quote_exact")
        self.assertEqual(flow["quote_amount_raw"], 125000000)
        self.assertEqual(flow["quote_decimals"], 9)
        self.assertEqual(flow["source_attribution"], "pump_idl_buy_exact_quote_in_v2")

    def test_pumpswap_exact_quote_in_provenance_is_accepted(self):
        flow = classify_capital_flow_event(
            "bought", None, 1,
            {
                "quote_mint": WSOL,
                "quote_amount_raw": "125000000",
                "quote_decimals": 9,
                "source": "pumpswap_idl_buy_exact_quote_in_v2",
            },
        )
        self.assertEqual(flow["attribution_status"], "single_swap_instruction_quote_exact")
        self.assertEqual(flow["quote_amount_raw"], 125000000)
        self.assertEqual(flow["source_attribution"], "pumpswap_idl_buy_exact_quote_in_v2")

    def test_exact_quote_in_is_rejected_for_ambiguous_or_unknown_quote(self):
        instruction_quote = {
            "quote_mint": WSOL, "quote_amount_raw": "125000000",
            "quote_decimals": 9, "source": "pump_idl_buy_exact_quote_in_v2",
        }
        ambiguous = classify_capital_flow_event("bought", None, 2, instruction_quote)
        unknown = classify_capital_flow_event(
            "bought", None, 1, {**instruction_quote, "quote_mint": "unknown-mint"},
        )
        self.assertEqual(ambiguous["attribution_status"], "ambiguous_transaction_quote")
        self.assertEqual(unknown["attribution_status"], "missing_quote")


    def test_multiple_swaps_and_missing_quote_never_create_notional(self):
        balance = {
            "balance_status": "complete", "quote_mint": WSOL,
            "quote_delta_raw": -100, "quote_decimals": 9,
            "quote_delta_attribution": "owner_net_transaction_delta_not_instruction_amount",
            "direction_consistent": True, "quote_direction_consistent": True,
        }
        multiple = classify_capital_flow_event("bought", balance, 2)
        missing = classify_capital_flow_event("bought", None, 1)
        self.assertEqual(multiple["attribution_status"], "ambiguous_transaction_quote")
        self.assertIsNone(multiple["quote_amount_raw"])
        self.assertEqual(missing["attribution_status"], "missing_quote")
        self.assertIsNone(missing["quote_amount_raw"])

    def test_wrong_direction_never_becomes_capital_flow(self):
        balance = {
            "balance_status": "complete", "quote_mint": WSOL,
            "quote_delta_raw": 100, "quote_decimals": 9,
            "quote_delta_attribution": "owner_net_transaction_delta_not_instruction_amount",
            "direction_consistent": False, "quote_direction_consistent": False,
        }
        flow = classify_capital_flow_event("bought", balance, 1)
        self.assertEqual(flow["attribution_status"], "unreconciled_token_delta")
        self.assertIsNone(flow["quote_amount_raw"])

    def test_aggregates_reconciled_buy_and_sell_quote_flows(self):
        report = aggregate_token_flows([
            event("buy-1", 0, "wallet-a", "bought", 2_000_000_000),
            event("buy-2", 0, "wallet-b", "bought", 1_000_000_000),
            event("sell-1", 0, "wallet-c", "sold", 500_000_000),
        ])
        pair = report["pairs"][0]
        self.assertEqual(pair["buy_quote_raw"], "3000000000")
        self.assertEqual(pair["sell_quote_raw"], "500000000")
        self.assertEqual(pair["net_quote_raw"], "2500000000")
        self.assertEqual(pair["unique_buyers"], 2)
        self.assertEqual(pair["unique_sellers"], 1)
        self.assertFalse(report["native_sol_lamport_deltas_used_as_swap_notional"])

    def test_excludes_multiple_swaps_in_one_wallet_transaction(self):
        report = aggregate_token_flows([
            event("multi", 0, "wallet-a", "bought", 2_000_000_000),
            event("multi", 1, "wallet-a", "bought", 1_000_000_000),
        ])
        self.assertEqual(report["pairs"], [])
        self.assertEqual(report["excluded_event_count"], 2)
        self.assertEqual(report["exclusion_reasons"]["multiple_same_actor_swaps_in_transaction"], 2)

    def test_excludes_unreconciled_and_unknown_quote_assets(self):
        bad = event("bad", 0, "wallet-a", "bought", 10)
        bad["balance_status"] = "quote_delta_ambiguous"
        unknown = event("unknown", 0, "wallet-b", "sold", 10, mint="unknown")
        report = aggregate_token_flows([bad, unknown])
        self.assertEqual(report["pairs"], [])
        self.assertEqual(report["excluded_event_count"], 2)

    def test_deduplicates_same_instruction(self):
        row = event("same", 0, "wallet-a", "bought", 100)
        report = aggregate_token_flows([row, dict(row)])
        self.assertEqual(report["pairs"][0]["reconciled_event_count"], 1)

    def test_flow_regime_does_not_ignore_concentration(self):
        self.assertEqual(
            classify_flow_regime(100, 50, 8, 2, __import__("decimal").Decimal("0.7")),
            "positive_net_flow_concentrated",
        )
        self.assertEqual(
            classify_flow_regime(-100, 50, 1, 8, None),
            "negative_net_flow_distribution",
        )

    def test_funding_trace_is_bounded_and_cycle_safe(self):
        now = datetime.now(timezone.utc)
        transfers = [
            {"source_wallet": "a", "destination_wallet": "b", "evidence_status": "direct_transfer", "observed_at": now.isoformat()},
            {"source_wallet": "b", "destination_wallet": "c", "evidence_status": "direct_transfer", "observed_at": now.isoformat()},
            {"source_wallet": "c", "destination_wallet": "a", "evidence_status": "direct_transfer", "observed_at": now.isoformat()},
            {"source_wallet": "a", "destination_wallet": "d", "evidence_status": "associated_account_inference", "observed_at": now.isoformat()},
        ]
        result = trace_funding_paths(transfers, "a", max_hops=3)
        paths = result["paths"]
        self.assertTrue(any(path["wallet_path"] == ["a", "b", "c"] for path in paths))
        self.assertFalse(any(path["wallet_path"][-1] == "a" for path in paths))
        self.assertFalse(any(path["wallet_path"] == ["a", "d"] for path in paths))
        upstream = trace_funding_paths(transfers, "c", max_hops=3, direction="incoming")
        self.assertTrue(any(path["wallet_path"] == ["c", "b", "a"] for path in upstream["paths"]))


if __name__ == "__main__":
    unittest.main()
