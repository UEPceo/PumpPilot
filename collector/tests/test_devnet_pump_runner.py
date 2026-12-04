from __future__ import annotations

import base64
import hashlib
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from collector.devnet_pump_journal import validate_execution_request, validate_status_transition
from collector.devnet_pump_runner import (
    _account_evidence_entries, execute_devnet_pump_swap,
    verify_pump_devnet_accounts_on_two_rpcs,
)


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


class DevnetPumpAccountEvidenceTests(unittest.TestCase):
    def test_requires_curve_pool_mint_global_and_fee_accounts(self):
        plan = {
            "venue": "pump",
            "mint": "So11111111111111111111111111111111111111112",
            "curve_or_pool": "11111111111111111111111111111111",
            "account_evidence": {
                role: {
                    "address": address,
                    "owner": owner,
                    "sha256": "a" * 64,
                }
                for role, address, owner in [
                    ("mint", "So11111111111111111111111111111111111111112", "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"),
                    ("curve_or_pool", "11111111111111111111111111111111", "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"),
                    ("global_or_global_config", "SysvarRent111111111111111111111111111111111", "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"),
                    ("fee_config", "SysvarC1ock11111111111111111111111111111111", "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV"),
                ]
            },
        }
        entries = _account_evidence_entries(plan)
        self.assertEqual({item["role"] for item in entries}, {
            "mint", "curve_or_pool", "global_or_global_config", "fee_config",
        })

    def test_pumpswap_requires_both_vault_evidence_records(self):
        plan = {
            "venue": "pumpswap",
            "mint": "So11111111111111111111111111111111111111112",
            "curve_or_pool": "11111111111111111111111111111111",
            "account_evidence": {},
        }
        with self.assertRaisesRegex(ValueError, "required_account_evidence_missing"):
            _account_evidence_entries(plan)


class DevnetPumpAccountQuorumTests(unittest.IsolatedAsyncioTestCase):
    async def test_dual_rpc_quorum_requires_identical_owner_and_account_bytes(self):
        plan = {
            "venue": "pump",
            "mint": "So11111111111111111111111111111111111111112",
            "curve_or_pool": "11111111111111111111111111111111",
        }
        account_specs = sorted([
            ("mint", plan["mint"], "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA", b"mint-bytes"),
            ("curve_or_pool", plan["curve_or_pool"], "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P", b"curve-bytes"),
            ("global_or_global_config", "SysvarRent111111111111111111111111111111111", "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P", b"global-bytes"),
            ("fee_config", "SysvarC1ock11111111111111111111111111111111", "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV", b"fee-bytes"),
        ], key=lambda item: item[0])
        plan["account_evidence"] = {
            role: {"address": address, "owner": owner, "sha256": hashlib.sha256(raw).hexdigest()}
            for role, address, owner, raw in account_specs
        }
        values = [
            {"owner": owner, "data": [base64.b64encode(raw).decode(), "base64"]}
            for _, _, owner, raw in account_specs
        ]
        response = {"context": {"slot": 100}, "value": values}
        with patch("collector.devnet_pump_runner._rpc", new=AsyncMock(side_effect=[response, response])):
            result = await verify_pump_devnet_accounts_on_two_rpcs(
                object(), "https://a.example", "https://b.example", plan,
            )
        self.assertTrue(result["dual_rpc_account_quorum"])
        self.assertEqual(len(result["accounts"]), 4)

    async def test_dual_rpc_quorum_rejects_different_account_bytes(self):
        plan = {
            "venue": "pump",
            "mint": "So11111111111111111111111111111111111111112",
            "curve_or_pool": "11111111111111111111111111111111",
        }
        account_specs = sorted([
            ("mint", plan["mint"], "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA", b"mint-bytes"),
            ("curve_or_pool", plan["curve_or_pool"], "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P", b"curve-bytes"),
            ("global_or_global_config", "SysvarRent111111111111111111111111111111111", "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P", b"global-bytes"),
            ("fee_config", "SysvarC1ock11111111111111111111111111111111", "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV", b"fee-bytes"),
        ]
        plan["account_evidence"] = {
            role: {"address": address, "owner": owner, "sha256": hashlib.sha256(raw).hexdigest()}
            for role, address, owner, raw in account_specs
        }
        values_a = [
            {"owner": owner, "data": [base64.b64encode(raw).decode(), "base64"]}
            for _, _, owner, raw in account_specs
        ]
        values_b = [dict(value) for value in values_a]
        values_b[0] = {"owner": values_b[0]["owner"], "data": [base64.b64encode(b"tampered").decode(), "base64"]}
        response_a = {"context": {"slot": 100}, "value": values_a}
        response_b = {"context": {"slot": 101}, "value": values_b}
        with patch("collector.devnet_pump_runner._rpc", new=AsyncMock(side_effect=[response_a, response_b])):
            with self.assertRaisesRegex(Exception, "account_data_disagreement"):
                await verify_pump_devnet_accounts_on_two_rpcs(
                    object(), "https://a.example", "https://b.example", plan,
                )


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
            "account_evidence": {},
        }
        with self.assertRaisesRegex(ValueError, "plan_state_invalid"):
            await execute_devnet_pump_swap(
                None, request=_request(), unsigned_plan=plan,
                expected_account_id="test-account", rpc_a="https://a.example",
                rpc_b="https://b.example", confirm_devnet_execution=False,
            )
