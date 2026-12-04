from __future__ import annotations

import unittest
from uuid import uuid4

from solders.pubkey import Pubkey

from collector.devnet_pump_journal import validate_request
from collector.devnet_pump_runner import _validate_plan


def key() -> str:
    return str(Pubkey.new_unique())


class DevnetPumpRunnerContractTests(unittest.TestCase):
    def setUp(self):
        self.wallet, self.pool, self.mint, self.quote = key(), key(), key(), key()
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
