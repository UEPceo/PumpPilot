from __future__ import annotations

import unittest
from uuid import uuid4

from solders.pubkey import Pubkey

from collector.devnet_pump_journal import validate_request
from collector.devnet_pump_runner import _validate_plan, reconcile_dual_finalized_pump_swaps


def key() -> str:
    return str(Pubkey.new_unique())


class DevnetPumpRunnerContractTests(unittest.TestCase):
    def setUp(self):
        self.wallet, self.pool, self.mint = key(), key(), key()
        self.quote = "So11111111111111111111111111111111111111112"
        self.request = {
            "execution_id": str(uuid4()), "idempotency_key": "pump-test-idempotency-0001",
            "cluster": "devnet", "venue": "pumpswap", "leg": "buy",
            "wallet": self.wallet, "market_address": self.pool, "mint": self.mint,
            "quote_mint": self.quote, "input_amount_raw": "1000000",
            "minimum_output_raw": "900000", "request_evidence": {"plan": "fixture-v1"},
        }
        self.plan = {
            "status": "unsigned_dual_rpc_simulated_plan", "cluster": "devnet",
            "signed": False, "simulated": True, "broadcast": False,
            "execution_ready": False, "paper_fill_created": False,
            "unsigned_transaction_base64": "AA==", "wallet": self.wallet,
            "market_address": self.pool, "mint": self.mint, "quote_mint": self.quote,
            "venue": "pumpswap", "leg": "buy",
            "instruction_amount_raw": "900000", "instruction_limit_raw": "1000000",
            "input_mint": self.quote, "output_mint": self.mint,
            "input_amount_raw": "1000000", "minimum_output_raw": "900000",
            "unsigned_simulation": {
                "rpc_a": {"slot": 100, "units_consumed": 120000, "err": None},
                "rpc_b": {"slot": 101, "units_consumed": 120000, "err": None},
                "signature_verified": False,
            },
        }

    def _finalized_tx(self, signature, pre_input, post_input, pre_output, post_output,
                      input_mint, output_mint):
        meta = {
            "err": None, "fee": 5000, "preBalances": [1_000_000],
            "postBalances": [995_000],
            "preTokenBalances": [
                {"owner": self.wallet, "mint": input_mint,
                 "uiTokenAmount": {"amount": str(pre_input)}},
                {"owner": self.wallet, "mint": output_mint,
                 "uiTokenAmount": {"amount": str(pre_output)}},
            ],
            "postTokenBalances": [
                {"owner": self.wallet, "mint": input_mint,
                 "uiTokenAmount": {"amount": str(post_input)}},
                {"owner": self.wallet, "mint": output_mint,
                 "uiTokenAmount": {"amount": str(post_output)}},
            ],
        }
        return {"slot": 100, "meta": meta,
                "transaction": {"message": {"accountKeys": [self.wallet]},
                               "signatures": [signature]}}

    def test_buy_reconciliation_accepts_actual_spend_below_max_quote(self):
        signature = "5" * 64
        a = self._finalized_tx(signature, 1000, 500, 0, 100, self.quote, self.mint)
        b = self._finalized_tx(signature, 1000, 500, 0, 100, self.quote, self.mint)
        result = reconcile_dual_finalized_pump_swaps(
            a, b, expected_signature=signature, expected_wallet=self.wallet,
            leg="buy", input_mint=self.quote, output_mint=self.mint,
            input_limit_raw=700, minimum_output_raw=100,
        )
        self.assertEqual(result["input_amount_raw"], 500)
        self.assertEqual(result["input_limit_raw"], 700)
        self.assertEqual(result["actual_output_amount_raw"], 100)

    def test_sell_reconciliation_requires_exact_token_input_and_min_quote_output(self):
        signature = "6" * 64
        a = self._finalized_tx(signature, 200, 100, 500, 700, self.mint, self.quote)
        b = self._finalized_tx(signature, 200, 100, 500, 700, self.mint, self.quote)
        result = reconcile_dual_finalized_pump_swaps(
            a, b, expected_signature=signature, expected_wallet=self.wallet,
            leg="sell", input_mint=self.mint, output_mint=self.quote,
            input_limit_raw=100, minimum_output_raw=150,
        )
        self.assertEqual(result["input_amount_raw"], 100)
        self.assertEqual(result["actual_output_amount_raw"], 200)

    def test_buy_reconciliation_rejects_spend_over_max_quote(self):
        signature = "7" * 64
        a = self._finalized_tx(signature, 1000, 200, 0, 100, self.quote, self.mint)
        b = self._finalized_tx(signature, 1000, 200, 0, 100, self.quote, self.mint)
        with self.assertRaisesRegex(RuntimeError, "buy_input_exceeds_max_quote"):
            reconcile_dual_finalized_pump_swaps(
                a, b, expected_signature=signature, expected_wallet=self.wallet,
                leg="buy", input_mint=self.quote, output_mint=self.mint,
                input_limit_raw=700, minimum_output_raw=100,
            )

    def test_valid_devnet_buy_plan_binds_all_trade_fields(self):
        validate_request(self.request)
        _validate_plan(self.request, self.plan)

    def test_sell_plan_binds_input_token_and_minimum_quote_output(self):
        request = dict(self.request, leg="sell", input_amount_raw="700000",
                       minimum_output_raw="800000")
        plan = dict(self.plan, leg="sell", input_mint=self.mint, output_mint=self.quote,
                    instruction_amount_raw="700000", instruction_limit_raw="800000",
                    input_amount_raw="700000", minimum_output_raw="800000")
        validate_request(request)
        _validate_plan(request, plan)

    def test_rejects_sell_instruction_with_buy_amount_order(self):
        request = dict(self.request, leg="sell", input_amount_raw="700000",
                       minimum_output_raw="800000")
        plan = dict(self.plan, leg="sell", input_mint=self.mint, output_mint=self.quote,
                    instruction_amount_raw="800000", instruction_limit_raw="700000",
                    input_amount_raw="700000", minimum_output_raw="800000")
        with self.assertRaisesRegex(ValueError, "sell_instruction_amount_binding"):
            _validate_plan(request, plan)

    def test_rejects_mainnet_or_wrong_state(self):
        self.plan["cluster"] = "mainnet-beta"
        with self.assertRaisesRegex(ValueError, "plan_state_contract"):
            _validate_plan(self.request, self.plan)

    def test_rejects_direction_or_market_mismatch(self):
        self.plan["input_mint"] = self.mint
        with self.assertRaisesRegex(ValueError, "trade_direction"):
            _validate_plan(self.request, self.plan)
        self.plan["input_mint"] = self.quote
        self.plan["market_address"] = key()
        with self.assertRaisesRegex(ValueError, "request_binding"):
            _validate_plan(self.request, self.plan)

    def test_rejects_secret_bearing_plan_fields(self):
        plan = dict(self.plan, private_key="never-accept")
        with self.assertRaisesRegex(ValueError, "sensitive_plan_fields"):
            _validate_plan(self.request, plan)

    def test_rejects_unconfirmed_execution_readiness(self):
        self.plan["execution_ready"] = True
        with self.assertRaisesRegex(ValueError, "plan_state_contract"):
            _validate_plan(self.request, self.plan)

    def test_rejects_sensitive_journal_evidence_and_bad_idempotency(self):
        bad = dict(self.request, request_evidence={"private_key": "not-allowed"})
        with self.assertRaisesRegex(ValueError, "sensitive"):
            validate_request(bad)
        bad = dict(self.request, idempotency_key="short")
        with self.assertRaisesRegex(ValueError, "idempotency"):
            validate_request(bad)


if __name__ == "__main__":
    unittest.main()
