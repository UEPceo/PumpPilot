from __future__ import annotations

import base64
import hashlib
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from collector.devnet_pump_journal import validate_execution_request, validate_status_transition
from collector.devnet_pump_runner import (
    _account_evidence_entries, execute_devnet_pump_swap,
    verify_pump_devnet_accounts_on_two_rpcs, _require_pump_broadcast_approval,
    recover_devnet_pump_execution, validate_devnet_pump_submission_receipt,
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


def _pump_account_fixture():
    from solders.pubkey import Pubkey
    from collector.devnet_pump_signer_guard import (
        BUYBACK_FEE_RECIPIENTS, PUMP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID,
        SYSTEM_PROGRAM_ID, TOKEN_PROGRAM_ID, _ata,
    )
    mint = str(Pubkey.new_unique())
    quote_mint = "So11111111111111111111111111111111111111112"
    curve = str(Pubkey.new_unique())
    wallet = str(Pubkey.new_unique())
    global_address = str(Pubkey.new_unique())
    fee_address = str(Pubkey.new_unique())
    token_program = TOKEN_PROGRAM_ID
    specs = sorted([
        ("mint", mint, token_program, b"mint-bytes"),
        ("quote_mint", quote_mint, token_program, b"quote-bytes"),
        ("curve_or_pool", curve, PUMP_PROGRAM_ID, b"curve-bytes"),
        ("global_or_global_config", global_address, PUMP_PROGRAM_ID, b"global-bytes"),
        ("fee_config", fee_address, PUMP_FEE_PROGRAM_ID, b"fee-bytes"),
        ("curve_base_vault", _ata(curve, mint, token_program), token_program, b"curve-vault"),
        ("user_base_token_account", _ata(wallet, mint, token_program), token_program, b"user-vault"),
        ("buyback_fee_recipient", BUYBACK_FEE_RECIPIENTS[0], SYSTEM_PROGRAM_ID, b"buyback-wallet"),
    ], key=lambda item: item[0])
    plan = {
        "venue": "pump", "mint": mint, "quote_mint": quote_mint,
        "curve_or_pool": curve, "wallet": wallet,
        "base_token_program": token_program, "quote_token_program": token_program,
        "account_evidence": {
            role: {"address": address, "owner": owner, "sha256": hashlib.sha256(raw).hexdigest()}
            for role, address, owner, raw in specs
        },
    }
    return plan, specs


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
    def test_requires_curve_pool_mint_global_fee_user_and_buyback_accounts(self):
        plan, specs = _pump_account_fixture()
        entries = _account_evidence_entries(plan)
        self.assertEqual({item["role"] for item in entries}, {item[0] for item in specs})

    def test_pumpswap_requires_both_vaults_and_user_accounts(self):
        plan = {
            "venue": "pumpswap",
            "mint": "So11111111111111111111111111111111111111112",
            "quote_mint": "11111111111111111111111111111111",
            "curve_or_pool": "11111111111111111111111111111111",
            "pool_base_vault": "SysvarRent111111111111111111111111111111111",
            "pool_quote_vault": "SysvarC1ock11111111111111111111111111111111",
            "account_evidence": {},
        }
        with self.assertRaisesRegex(ValueError, "required_account_evidence_missing"):
            _account_evidence_entries(plan)


class DevnetPumpAccountQuorumTests(unittest.IsolatedAsyncioTestCase):
    async def test_dual_rpc_quorum_requires_identical_owner_and_account_bytes(self):
        plan, specs = _pump_account_fixture()
        values = [
            {"owner": owner, "data": [base64.b64encode(raw).decode(), "base64"]}
            for _, _, owner, raw in specs
        ]
        response = {"context": {"slot": 100}, "value": values}
        with patch("collector.devnet_pump_runner._rpc", new=AsyncMock(side_effect=[response, response])):
            with patch("collector.pump_account_decoders.decode_pumpswap_vault"), patch("collector.pump_account_decoders.decode_pump_fee_config"), patch("collector.pump_account_decoders.decode_pump_global_fees"):
                result = await verify_pump_devnet_accounts_on_two_rpcs(
                    object(), "https://a.example", "https://b.example", plan,
                )
        self.assertTrue(result["dual_rpc_account_quorum"])
        self.assertEqual(len(result["accounts"]), len(specs))

    async def test_dual_rpc_quorum_rejects_different_account_bytes(self):
        plan, specs = _pump_account_fixture()
        values_a = [
            {"owner": owner, "data": [base64.b64encode(raw).decode(), "base64"]}
            for _, _, owner, raw in specs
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
            "base_token_program": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
            "quote_token_program": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        }
        with self.assertRaisesRegex(ValueError, "plan_state_invalid"):
            await execute_devnet_pump_swap(
                None, request=_request(), unsigned_plan=plan,
                expected_account_id="test-account", rpc_a="https://a.example",
                rpc_b="https://b.example", confirm_devnet_execution=False,
            )


class DevnetPumpBroadcastGateTests(unittest.IsolatedAsyncioTestCase):
    async def test_broadcast_requires_per_call_confirmation(self):
        from collector.devnet_orca_execution import DevnetOrcaExecutionError
        with self.assertRaisesRegex(DevnetOrcaExecutionError, "explicit_confirmation_required"):
            _require_pump_broadcast_approval(False)

    async def test_broadcast_requires_server_side_approval_flag(self):
        from collector.devnet_orca_execution import DevnetOrcaExecutionError
        with patch.dict("os.environ", {"PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED": "false"}):
            with self.assertRaisesRegex(DevnetOrcaExecutionError, "broadcast_not_approved"):
                _require_pump_broadcast_approval(True)

    async def test_recovery_of_unobserved_signature_never_rebroadcasts(self):
        execution_id = uuid4()
        execution = {
            "execution_id": str(execution_id), "status": "unknown",
            "signature": "1" * 64, "wallet": "11111111111111111111111111111111",
            "input_mint": "So11111111111111111111111111111111111111112",
            "output_mint": "11111111111111111111111111111111",
            "input_amount_raw": "1000", "minimum_output_raw": "900",
        }
        with patch("collector.devnet_pump_runner.load_execution", new=AsyncMock(return_value=execution)):
            with patch("collector.devnet_pump_runner.observe_signature_on_two_rpcs",
                       new=AsyncMock(return_value={"rpc_a_observed": False, "rpc_b_observed": False})):
                result = await recover_devnet_pump_execution(
                    object(), execution_id, rpc_a="https://a.example", rpc_b="https://b.example",
                )
        self.assertEqual(result["status"], "not_observed_no_rebroadcast")
        self.assertFalse(result["rebroadcasted"])




class DevnetPumpTypedReceiptConformanceTests(unittest.TestCase):
    def setUp(self):
        self.digest = "a" * 64
        self.signature = "1" * 64
        self.simulation = {
            "signature": self.signature, "signature_verified": True,
            "rpc_a": {"slot": 100}, "rpc_b": {"slot": 101},
        }
        self.receipt = {
            "cluster": "devnet", "message_digest": self.digest,
            "signature": self.signature, "accepted": True, "finalized": False,
        }

    def test_pump_runner_receipt_matches_rust_devnet_submission_contract(self):
        validate_devnet_pump_submission_receipt(
            self.receipt, expected_message_digest=self.digest,
            expected_signature=self.signature, simulation=self.simulation,
            devnet_permit_approved=True,
        )

    def test_rejects_digest_mismatch_and_premature_finality(self):
        bad_digest = dict(self.receipt, message_digest="b" * 64)
        with self.assertRaisesRegex(ValueError, "receipt_contract_invalid"):
            validate_devnet_pump_submission_receipt(
                bad_digest, expected_message_digest=self.digest,
                expected_signature=self.signature, simulation=self.simulation,
                devnet_permit_approved=True,
            )
        premature = dict(self.receipt, finalized=True)
        with self.assertRaisesRegex(ValueError, "receipt_contract_invalid"):
            validate_devnet_pump_submission_receipt(
                premature, expected_message_digest=self.digest,
                expected_signature=self.signature, simulation=self.simulation,
                devnet_permit_approved=True,
            )

    def test_rejects_unapproved_or_unverified_simulation(self):
        with self.assertRaisesRegex(ValueError, "receipt_contract_invalid"):
            validate_devnet_pump_submission_receipt(
                self.receipt, expected_message_digest=self.digest,
                expected_signature=self.signature, simulation=self.simulation,
                devnet_permit_approved=False,
            )
        invalid_simulation = dict(self.simulation, signature_verified=False)
        with self.assertRaisesRegex(ValueError, "receipt_simulation_invalid"):
            validate_devnet_pump_submission_receipt(
                self.receipt, expected_message_digest=self.digest,
                expected_signature=self.signature, simulation=invalid_simulation,
                devnet_permit_approved=True,
            )

