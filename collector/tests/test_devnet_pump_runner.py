from __future__ import annotations

import unittest
from uuid import uuid4

from collector.devnet_pump_journal import validate_execution_request, validate_status_transition
from collector.devnet_pump_runner import execute_devnet_pump_swap


def _request():
    return {
        "execution_id": str(uuid4()),
        "idempotency_key": "devnet-pump-test-key-0001",
        "cluster": "devnet",
        "wallet": "11111111111111111111111111111111",
        "pool": "So11111111111111111111111111111111111111112",
        "input_mint": "So11111111111111111111111111111111111111112",
        "output_mint": "11111111111111111111111111111111",
        "input_amount_raw": "1000",
        "minimum_output_raw": "900",
        "request_evidence": {"venue": "pump", "leg": "buy"},
    }


class DevnetPumpJournalTests(unittest.TestCase):
    def test_journal_is_devnet_only_and_requires_exact_request_shape(self):
        request = _request()
        self.assertIs(validate_execution_request(request), request)
        request["cluster"] = "mainnet-beta"
        with self.assertRaisesRegex(ValueError, "cluster_must_be_devnet"):
            validate_execution_request(request)

    def test_journal_rejects_secret_bearing_evidence(self):
        request = _request()
        request["request_evidence"] = {"private_key": "never-store"}
        with self.assertRaisesRegex(ValueError, "sensitive_request_evidence"):
            validate_execution_request(request)

    def test_transition_graph_has_no_rebroadcast_path(self):
        validate_status_transition("simulated", "broadcast")
        validate_status_transition("broadcast", "unknown")
        with self.assertRaisesRegex(ValueError, "transition_not_allowed"):
            validate_status_transition("unknown", "broadcast")


class DevnetPumpRunnerTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_incomplete_plan_before_journal_or_signer(self):
        with self.assertRaisesRegex(ValueError, "unsigned_plan_incomplete"):
            await execute_devnet_pump_swap(
                None, request=_request(), unsigned_plan={},
                expected_account_id="test-account", rpc_a="https://a.example",
                rpc_b="https://b.example", confirm_devnet_execution=False,
            )

    async def test_rejects_quote_only_plan_before_journal_or_signer(self):
        plan = {
            "status": "unsigned_dual_rpc_simulated_plan",
            "cluster": "devnet",
            "signed": True,
            "simulated": True,
            "broadcast": False,
            "execution_ready": False,
            "paper_fill_created": False,
            "unsigned_transaction_base64": "AA==",
            "wallet": "11111111111111111111111111111111",
            "mint": "So11111111111111111111111111111111111111112",
            "quote_mint": "11111111111111111111111111111111",
            "curve_or_pool": "So11111111111111111111111111111111111111112",
            "venue": "pump",
            "leg": "buy",
            "amount_raw": "1000",
            "limit_amount_raw": "900",
            "input_mint": "11111111111111111111111111111111",
            "output_mint": "So11111111111111111111111111111111111111112",
            "input_amount_raw": "1000",
            "minimum_output_raw": "900",
        }
        with self.assertRaisesRegex(ValueError, "plan_state_invalid"):
            await execute_devnet_pump_swap(
                None, request=_request(), unsigned_plan=plan,
                expected_account_id="test-account", rpc_a="https://a.example",
                rpc_b="https://b.example", confirm_devnet_execution=False,
            )
