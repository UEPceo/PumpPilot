import base64
import hashlib
import os
import unittest
from unittest.mock import patch

from solders.hash import Hash
from solders.instruction import Instruction
from solders.keypair import Keypair
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.live_rpc import (
    MAINNET_GENESIS_HASH,
    LiveExecutionError,
    RpcEndpoint,
    _validate_rpc_pair,
    broadcast_idempotently,
    confirm_not_landed_on_two_rpcs,
    reconcile_dual_finalized_attempts,
    reconcile_dual_finalized_swaps,
    reconcile_finalized_attempt,
    reconcile_rent_account_history,
    reconcile_finalized_swap,
    resolve_mainnet_rpc_endpoints,
    simulate_signed_on_two_rpcs,
    simulate_unsigned_on_two_rpcs,
    _inner_instruction_evidence,
    verify_signed_transaction_pair,
)

WALLET = "Wallet111111111111111111111111111111111111"
WSOL = "So11111111111111111111111111111111111111112"
TOKEN = "Token1111111111111111111111111111111111111"
RPC_A = RpcEndpoint(url="https://a.example", bearer="")
RPC_B = RpcEndpoint(url="https://b.example", bearer="")


def _tx(meta, signature="signature-1", slot=123):
    return {
        "slot": slot,
        "transaction": {
            "signatures": [signature],
            "message": {"accountKeys": [WALLET], "instructions": []},
        },
        "meta": meta,
    }


def _b58(raw):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(raw, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = alphabet[remainder] + encoded
    leading = len(raw) - len(raw.lstrip(b"\x00"))
    return ("1" * leading) + encoded


class LiveRpcPairTests(unittest.TestCase):
    def test_requires_two_https_endpoints_with_distinct_hosts(self):
        _validate_rpc_pair("https://a.example", "https://b.example")
        with self.assertRaisesRegex(LiveExecutionError, "https_required"):
            _validate_rpc_pair("http://a.example", "https://b.example")
        with self.assertRaisesRegex(LiveExecutionError, "two_independent"):
            _validate_rpc_pair("https://a.example", "https://a.example/x")

    def test_resolve_requires_both_mainnet_providers(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(LiveExecutionError, "provider_missing"):
                resolve_mainnet_rpc_endpoints()
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_HTTP": "https://a.example",
            "SOLANA_PROVIDER_B_HTTP": "https://a.example",
        }, clear=True):
            with self.assertRaisesRegex(LiveExecutionError, "two_independent"):
                resolve_mainnet_rpc_endpoints()
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_HTTP": "https://a.example",
            "SOLANA_PROVIDER_A_BEARER_TOKEN": "token-a",
            "SOLANA_PROVIDER_B_HTTP": "https://b.example",
        }, clear=True):
            a, b = resolve_mainnet_rpc_endpoints()
            self.assertEqual(a, RpcEndpoint(url="https://a.example", bearer="token-a"))
            self.assertEqual(b, RpcEndpoint(url="https://b.example", bearer=""))

    def test_mainnet_genesis_hash_is_the_well_known_value(self):
        self.assertEqual(
            MAINNET_GENESIS_HASH, "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2"
        )


class LiveSignedTransactionTests(unittest.TestCase):
    def _signed_pair(self, memo_data=b"live-test"):
        keypair = Keypair()
        memo_program = Pubkey.from_string("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr")
        message = MessageV0.try_compile(
            keypair.pubkey(), [Instruction(memo_program, memo_data, [])], [], Hash.default()
        )
        unsigned = VersionedTransaction.populate(message, [Signature.default()])
        signed = VersionedTransaction(message, [keypair])
        return (
            base64.b64encode(bytes(unsigned)).decode("ascii"),
            base64.b64encode(bytes(signed)).decode("ascii"),
            str(keypair.pubkey()),
        )

    def test_accepts_turnkey_signature_over_exact_unsigned_message(self):
        unsigned, signed, wallet = self._signed_pair()
        signature = verify_signed_transaction_pair(unsigned, signed, wallet)
        self.assertTrue(signature)

    def test_rejects_changed_message_after_signing(self):
        unsigned, _signed, wallet = self._signed_pair()
        other = VersionedTransaction.populate(
            MessageV0.try_compile(
                Pubkey.from_string(wallet),
                [Instruction(
                    Pubkey.from_string("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"),
                    b"other", [],
                )],
                [], Hash.default(),
            ),
            [Signature.default()],
        )
        with self.assertRaisesRegex(LiveExecutionError, "signed_message_changed"):
            verify_signed_transaction_pair(
                base64.b64encode(bytes(other)).decode("ascii"), _signed, wallet
            )


class LiveUnsignedSimulationTests(unittest.IsolatedAsyncioTestCase):
    async def test_unsigned_transaction_is_dual_simulated_without_signature_verification(self):
        unsigned, _signed, _wallet = LiveSignedTransactionTests()._signed_pair()
        session = _FakeRpcSession(signature="unused")
        result = await simulate_unsigned_on_two_rpcs(session, RPC_A, RPC_B, unsigned)
        self.assertTrue(result["passed"])
        self.assertFalse(result["signature_verified"])
        self.assertFalse(result["execution_ready"])
        self.assertEqual(result["slot_delta"], 0)
        self.assertEqual(len(result["message_sha256"]), 64)
        self.assertEqual(
            result["transaction_sha256"],
            hashlib.sha256(base64.b64decode(unsigned, validate=True)).hexdigest(),
        )

    async def test_unsigned_simulation_rejects_already_signed_transaction(self):
        _unsigned, signed, _wallet = LiveSignedTransactionTests()._signed_pair()
        session = _FakeRpcSession(signature="unused")
        with self.assertRaisesRegex(LiveExecutionError, "unsigned_transaction_invalid_or_signed"):
            await simulate_unsigned_on_two_rpcs(session, RPC_A, RPC_B, signed)

    async def test_unsigned_simulation_rejects_provider_slot_disagreement(self):
        unsigned, _signed, _wallet = LiveSignedTransactionTests()._signed_pair()
        session = _FakeRpcSession(signature="unused", slot_a=100, slot_b=103)
        with self.assertRaisesRegex(LiveExecutionError, "unsigned_simulation_slot_disagreement"):
            await simulate_unsigned_on_two_rpcs(session, RPC_A, RPC_B, unsigned)


    async def test_unsigned_simulation_captures_exact_pre_post_token_and_lamport_deltas(self):
        unsigned, _signed, _wallet = LiveSignedTransactionTests()._signed_pair()
        wallet = str(Pubkey.new_unique())
        mint = str(Pubkey.new_unique())
        token_account = str(Pubkey.new_unique())
        pre = [
            _account_info("11111111111111111111111111111111", 10_000_000_000, b""),
            _token_account_info(mint, wallet, 100, 2_039_280),
        ]
        post = [
            _account_info("11111111111111111111111111111111", 9_999_995_000, b""),
            _token_account_info(mint, wallet, 150, 2_039_280),
        ]
        session = _FakeSnapshotRpcSession(pre, post)
        result = await simulate_unsigned_on_two_rpcs(
            session, RPC_A, RPC_B, unsigned,
            account_addresses=[wallet, token_account],
        )
        snapshots = result["account_snapshots"]
        self.assertTrue(snapshots["provider_state_agreement"])
        self.assertFalse(snapshots["exact_delta_ready"])
        self.assertEqual(snapshots["delta_scope"], "observed_pre_snapshot_to_simulated_post_snapshot")
        self.assertEqual(snapshots["deltas"][0]["lamports_delta"], -5000)
        self.assertEqual(snapshots["deltas"][1]["token_amount_delta_raw"], 50)
        self.assertEqual(len(snapshots["state_digest_sha256"]), 64)

    async def test_unsigned_simulation_rejects_pre_or_post_account_state_disagreement(self):
        unsigned, _signed, _wallet = LiveSignedTransactionTests()._signed_pair()
        wallet = str(Pubkey.new_unique())
        mint = str(Pubkey.new_unique())
        token_account = str(Pubkey.new_unique())
        pre = [
            _account_info("11111111111111111111111111111111", 10_000, b""),
            _token_account_info(mint, wallet, 100, 2_039_280),
        ]
        post = [
            _account_info("11111111111111111111111111111111", 9_000, b""),
            _token_account_info(mint, wallet, 150, 2_039_280),
        ]
        with self.assertRaisesRegex(LiveExecutionError, "pre_state_provider_disagreement"):
            await simulate_unsigned_on_two_rpcs(
                _FakeSnapshotRpcSession(pre, post, disagree_pre=True),
                RPC_A, RPC_B, unsigned, account_addresses=[wallet, token_account],
            )
        with self.assertRaisesRegex(LiveExecutionError, "post_state_provider_disagreement"):
            await simulate_unsigned_on_two_rpcs(
                _FakeSnapshotRpcSession(pre, post, disagree_post=True),
                RPC_A, RPC_B, unsigned, account_addresses=[wallet, token_account],
            )

    def test_decodes_cpi_program_and_account_indexes_from_simulation(self):
        program = str(Pubkey.new_unique())
        pool = str(Pubkey.new_unique())
        keys = [str(Pubkey.new_unique()), program, pool]
        result = {
            "value": {
                "innerInstructions": [{
                    "index": 0,
                    "instructions": [{
                        "programIdIndex": 1,
                        "accounts": "3",
                        "data": "Ldp",
                    }],
                }],
            },
        }
        evidence = _inner_instruction_evidence(result, keys, outer_instruction_count=1)
        self.assertEqual(len(evidence), 1)
        self.assertEqual(evidence[0]["program_id"], program)
        self.assertEqual(evidence[0]["account_addresses"], [pool])
        self.assertEqual(evidence[0]["account_indexes"], [2])
        self.assertEqual(evidence[0]["data_hex"], "010203")

    def test_rejects_cpi_account_indexes_outside_transaction_keyspace(self):
        keys = [str(Pubkey.new_unique())]
        result = {
            "value": {
                "innerInstructions": [{
                    "index": 0,
                    "instructions": [{
                        "programIdIndex": 0,
                        "accounts": "2",
                        "data": "",
                    }],
                }],
            },
        }
        with self.assertRaisesRegex(
            LiveExecutionError, "live_unsigned_inner_instruction_account_index_invalid"
        ):
            _inner_instruction_evidence(result, keys, outer_instruction_count=1)

    def test_missing_cpi_metadata_is_not_fabricated(self):
        self.assertEqual(_inner_instruction_evidence({"value": {}}, [str(Pubkey.new_unique())], outer_instruction_count=1), [])

    async def test_unsigned_simulation_requires_matching_dual_rpc_cpi_evidence(self):
        unsigned, _signed, _wallet = LiveSignedTransactionTests()._signed_pair()
        tx = VersionedTransaction.from_bytes(base64.b64decode(unsigned, validate=True))
        keys = [str(key) for key in tx.message.account_keys]
        inner = [{
            "index": 0,
            "instructions": [{
                "programIdIndex": 1,
                "accounts": "1",
                "data": "Ldp",
            }],
        }]
        session = _FakeRpcSession(signature="unused", inner_instructions=inner)
        result = await simulate_unsigned_on_two_rpcs(
            session, RPC_A, RPC_B, unsigned, transaction_account_keys=keys,
        )
        self.assertEqual(result["inner_instruction_evidence"][0]["program_id"], keys[1])
        self.assertEqual(result["inner_instruction_evidence"][0]["account_addresses"], [keys[0]])

        disagree = _FakeRpcSession(
            signature="unused", inner_instructions=inner,
            inner_instructions_b=[{
                "index": 0,
                "instructions": [{
                    "programIdIndex": 1,
                    "accounts": "",
                    "data": "Ldp",
                }],
            }],
        )
        with self.assertRaisesRegex(
            LiveExecutionError, "live_unsigned_inner_instruction_provider_disagreement"
        ):
            await simulate_unsigned_on_two_rpcs(
                disagree, RPC_A, RPC_B, unsigned, transaction_account_keys=keys,
            )


class LiveReconciliationTests(unittest.TestCase):
    def test_finalized_failed_attempt_records_network_fee_without_claiming_all_in(self):
        tx = _tx({
            "err": {"InstructionError": [2, "Custom"]},
            "fee": 7_500,
            "preBalances": [10_000_000_000],
            "postBalances": [9_999_992_500],
            "preTokenBalances": [],
            "postTokenBalances": [],
        })
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["attempt_status"], "confirmed_failure")
        self.assertEqual(result["network_fee_lamports"], 7_500)
        self.assertEqual(result["priority_fee_lamports"], 0)
        self.assertEqual(result["jito_tip_paid_lamports"], 0)
        self.assertEqual(result["rent_deposit_lamports"], 0)
        self.assertEqual(result["rent_refund_lamports"], 0)
        self.assertEqual(result["jito_tip_source"], "finalized_failed_transaction_atomic_rollback")
        self.assertEqual(result["rent_source"], "finalized_failed_transaction_atomic_rollback")
        self.assertTrue(result["jito_tip_evidence_complete"])
        self.assertTrue(result["rent_evidence_complete"])
        self.assertTrue(result["attempt_cost_evidence_complete"])

    def test_failed_attempt_uses_atomic_rollback_without_parsing_attempted_tip(self):
        system = "11111111111111111111111111111111"
        tip = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"
        tx = _tx({
            "err": {"InstructionError": [0, "Custom"]},
            "fee": 7_500,
            "preBalances": [1_000_000, 0, 0],
            "postBalances": [992_500, 0, 0],
            "preTokenBalances": [], "postTokenBalances": [],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, system, tip],
            "instructions": [{
                "programIdIndex": 1, "accounts": [0, 2], "data": "not-valid-base58",
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["jito_tip_paid_lamports"], 0)
        self.assertEqual(result["rent_deposit_lamports"], 0)
        self.assertEqual(result["rent_refund_lamports"], 0)
        self.assertEqual(result["jito_tip_source"], "finalized_failed_transaction_atomic_rollback")
        self.assertEqual(result["rent_source"], "finalized_failed_transaction_atomic_rollback")
        self.assertTrue(result["attempt_cost_evidence_complete"])

    def test_priority_fee_uses_exact_finalized_compute_budget_instructions(self):
        compute_budget = "ComputeBudget111111111111111111111111111111"
        system_program = "11111111111111111111111111111111"
        limit = (2).to_bytes(1, "little") + (1_400_000).to_bytes(4, "little")
        price = (3).to_bytes(1, "little") + (5_000).to_bytes(8, "little")
        tx = {
            "slot": 123,
            "blockTime": 1_797_000_000,
            "transaction": {
                "signatures": ["signature-1"],
                "message": {
                    "accountKeys": [WALLET, compute_budget, system_program],
                    "instructions": [
                        {"programIdIndex": 1, "data": _b58(limit)},
                        {"programIdIndex": 1, "data": _b58(price)},
                        {"programIdIndex": 2, "data": "1"},
                    ],
                },
            },
            "meta": {
                "err": None, "fee": 12_000,
                "preBalances": [10_000_000_000, 0, 0],
                "postBalances": [9_999_988_000, 0, 0],
                "preTokenBalances": [], "postTokenBalances": [],
                "computeUnitsConsumed": 1_000_000,
            },
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["priority_fee_lamports"], 7_000)
        self.assertEqual(result["compute_unit_price_micro_lamports"], 5_000)
        self.assertEqual(result["compute_unit_limit"], 1_400_000)
        self.assertEqual(result["network_fee_lamports"], 12_000)

    def test_finalized_attempt_accounts_for_versioned_loaded_addresses(self):
        tx = {
            "slot": 123,
            "transaction": {
                "signatures": ["signature-1"],
                "message": {"accountKeys": [WALLET], "instructions": []},
            },
            "meta": {
                "err": None, "fee": 5_000,
                "preBalances": [10_000_000, 0, 0],
                "postBalances": [9_995_000, 0, 0],
                "preTokenBalances": [], "postTokenBalances": [],
                "loadedAddresses": {
                    "writable": ["LoadedWritable111111111111111111111111111"],
                    "readonly": ["LoadedReadonly1111111111111111111111111"],
                },
            },
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["network_fee_lamports"], 5_000)
        self.assertEqual(result["priority_fee_lamports"], 0)

    def test_priority_fee_must_not_exceed_meta_fee(self):
        compute_budget = "ComputeBudget111111111111111111111111111111"
        limit = (2).to_bytes(1, "little") + (1_400_000).to_bytes(4, "little")
        price = (3).to_bytes(1, "little") + (5_000).to_bytes(8, "little")
        tx = {
            "slot": 123,
            "transaction": {
                "signatures": ["signature-1"],
                "message": {
                    "accountKeys": [WALLET, compute_budget],
                    "instructions": [
                        {"programIdIndex": 1, "data": _b58(limit)},
                        {"programIdIndex": 1, "data": _b58(price)},
                    ],
                },
            },
            "meta": {
                "err": None, "fee": 1_000,
                "preBalances": [10_000_000, 0], "postBalances": [9_999_000, 0],
                "preTokenBalances": [], "postTokenBalances": [],
            },
        }
        with self.assertRaisesRegex(LiveExecutionError, "priority_fee_exceeds_meta_fee"):
            reconcile_finalized_attempt(
                tx, expected_signature="signature-1", expected_wallet=WALLET,
            )

    def test_dual_finalized_attempts_require_matching_provider_metadata(self):
        meta = {
            "err": {"InstructionError": [0, "Custom"]},
            "fee": 8_000,
            "preBalances": [10_000_000_000],
            "postBalances": [9_999_992_000],
            "preTokenBalances": [], "postTokenBalances": [],
        }
        tx_a, tx_b = _tx(meta), _tx(dict(meta))
        result = reconcile_dual_finalized_attempts(
            tx_a, tx_b, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertTrue(result["dual_rpc_reconciled"])
        self.assertEqual(result["attempt_status"], "confirmed_failure")
        tx_b["meta"]["fee"] = 9_000
        with self.assertRaisesRegex(LiveExecutionError, "provider_metadata_disagreement"):
            reconcile_dual_finalized_attempts(
                tx_a, tx_b, expected_signature="signature-1", expected_wallet=WALLET,
            )

    def test_finalized_attempt_sums_outer_and_inner_jito_tips_with_complete_cost_evidence(self):
        tip_a = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"
        tip_b = "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe"
        system = "11111111111111111111111111111111"
        transfer_outer = (2).to_bytes(4, "little") + (12_000).to_bytes(8, "little")
        transfer_inner = (2).to_bytes(4, "little") + (8_000).to_bytes(8, "little")
        tx = _tx({
            "err": None, "fee": 10_000,
            "preBalances": [1_000_000, 0, 0, 0],
            "postBalances": [970_000, 0, 0, 0],
            "preTokenBalances": [], "postTokenBalances": [],
            "innerInstructions": [{
                "index": 0,
                "instructions": [{
                    "programIdIndex": 1, "accounts": [0, 3],
                    "data": _b58(transfer_inner),
                }],
            }],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, system, tip_a, tip_b],
            "instructions": [{
                "programIdIndex": 1, "accounts": [0, 2],
                "data": _b58(transfer_outer),
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["jito_tip_paid_lamports"], 20_000)
        self.assertEqual(result["jito_tip_transfer_count"], 2)
        self.assertTrue(result["jito_tip_evidence_complete"])
        self.assertEqual(result["jito_tip_source"], "finalized_system_program_transfer_instructions")
        # Both outer/inner instructions and the empty token-balance evidence are
        # complete, so this fixture proves zero rent rather than unknown rent.
        self.assertEqual(result["rent_deposit_lamports"], 0)
        self.assertEqual(result["rent_refund_lamports"], 0)
        self.assertTrue(result["rent_evidence_complete"])
        self.assertTrue(result["attempt_cost_evidence_complete"])

    def test_jito_tip_uses_loaded_addresses_and_missing_inner_evidence_is_unknown(self):
        tip = "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT"
        system = "11111111111111111111111111111111"
        transfer = (2).to_bytes(4, "little") + (5_500).to_bytes(8, "little")
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [100_000, 0, 0],
            "postBalances": [89_500, 0, 5_500],
            "preTokenBalances": [], "postTokenBalances": [],
            "loadedAddresses": {"writable": [tip], "readonly": []},
            "innerInstructions": [],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, system],
            "instructions": [{
                "programIdIndex": 1, "accounts": [0, 2],
                "data": _b58(transfer),
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["jito_tip_paid_lamports"], 5_500)

        tx["meta"].pop("innerInstructions")
        incomplete = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertIsNone(incomplete["jito_tip_paid_lamports"])
        self.assertFalse(incomplete["jito_tip_evidence_complete"])

    def test_jito_tip_from_unexpected_source_fails_closed(self):
        tip = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"
        system = "11111111111111111111111111111111"
        other_wallet = "OtherWallet111111111111111111111111111111"
        transfer = (2).to_bytes(4, "little") + (1_000).to_bytes(8, "little")
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [100_000, 10_000, 0, 0],
            "postBalances": [95_000, 9_000, 0, 1_000],
            "preTokenBalances": [], "postTokenBalances": [],
            "innerInstructions": [],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, system, other_wallet, tip],
            "instructions": [{
                "programIdIndex": 1, "accounts": [2, 3],
                "data": _b58(transfer),
            }],
        }
        with self.assertRaisesRegex(LiveExecutionError, "jito_tip_transfer_source_or_amount_ambiguous"):
            reconcile_finalized_attempt(
                tx, expected_signature="signature-1", expected_wallet=WALLET,
            )

    def test_finalized_attempt_accounts_for_new_ata_rent_deposit(self):
        associated = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
        system = "11111111111111111111111111111111"
        token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        ata = "AssociatedToken111111111111111111111111111"
        mint = "Mint111111111111111111111111111111111111"
        rent = 2_039_280
        create_data = (
            (0).to_bytes(4, "little") + rent.to_bytes(8, "little")
            + (165).to_bytes(8, "little") + bytes(Pubkey.from_string(token_program))
        )
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [10_000_000, 0, 0, 0, 0, 0],
            "postBalances": [10_000_000 - rent - 5_000, 0, 0, 0, rent, 0],
            "preTokenBalances": [],
            "postTokenBalances": [{
                "accountIndex": 4, "owner": WALLET, "mint": mint,
                "uiTokenAmount": {"amount": "0"},
            }],
            "innerInstructions": [{
                "index": 0,
                "instructions": [{
                    "programIdIndex": 2, "accounts": [0, 4],
                    "data": _b58(create_data),
                }],
            }],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, associated, system, token_program, ata, mint],
            "instructions": [{
                "programIdIndex": 1, "accounts": [0, 4, 0, 5, 2, 3], "data": "",
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["rent_deposit_lamports"], rent)
        self.assertEqual(result["rent_refund_lamports"], 0)
        self.assertEqual(result["rent_still_locked_lamports"], rent)
        self.assertTrue(result["rent_evidence_complete"])
        self.assertEqual(result["jito_tip_paid_lamports"], 0)
        self.assertTrue(result["attempt_cost_evidence_complete"])

    def test_locked_rent_does_not_net_unrelated_account_refund(self):
        associated = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
        system = "11111111111111111111111111111111"
        token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        ata = "AssociatedToken111111111111111111111111111"
        mint = "Mint111111111111111111111111111111111111"
        rent = 2_039_280
        create_data = (
            (0).to_bytes(4, "little") + rent.to_bytes(8, "little")
            + (165).to_bytes(8, "little") + bytes(Pubkey.from_string(token_program))
        )
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [10_000_000, 0, 0, 0, 0, 0, rent],
            "postBalances": [9_995_000, 0, 0, 0, rent, 0, 0],
            "preTokenBalances": [{
                "accountIndex": 6, "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "0"},
            }],
            "postTokenBalances": [{
                "accountIndex": 4, "owner": WALLET, "mint": mint,
                "uiTokenAmount": {"amount": "0"},
            }],
            "innerInstructions": [{
                "index": 0,
                "instructions": [{
                    "programIdIndex": 2, "accounts": [0, 4],
                    "data": _b58(create_data),
                }],
            }],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, associated, system, token_program, ata, mint, "OldTokenAccount111111111111111111111111111"],
            "instructions": [
                {"programIdIndex": 1, "accounts": [0, 4, 0, 5, 2, 3], "data": ""},
                {"programIdIndex": 3, "accounts": [6, 0, 0], "data": _b58(bytes([9]))},
            ],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["rent_deposit_lamports"], rent)
        self.assertEqual(result["rent_refund_lamports"], rent)
        self.assertEqual(result["rent_still_locked_lamports"], rent)

    def test_finalized_attempt_accounts_for_wallet_funded_create_account_with_seed(self):
        token_program = Pubkey.from_string("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
        wallet = WSOL
        base = Pubkey.from_string(wallet)
        seed = "pumppilot-wsol"
        account = Pubkey.create_with_seed(base, seed, token_program)
        rent = 2_039_280
        seed_bytes = seed.encode("utf-8")
        create_data = (
            (3).to_bytes(4, "little") + bytes(base)
            + len(seed_bytes).to_bytes(8, "little") + seed_bytes
            + rent.to_bytes(8, "little") + (165).to_bytes(8, "little")
            + bytes(token_program)
        )
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [10_000_000, 0, 0],
            "postBalances": [10_000_000 - rent - 5_000, rent, 0],
            "preTokenBalances": [],
            "postTokenBalances": [{
                "accountIndex": 1, "owner": wallet, "mint": WSOL,
                "uiTokenAmount": {"amount": "0"},
            }],
            "innerInstructions": [],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [wallet, str(account), "11111111111111111111111111111111"],
            "instructions": [{
                "programIdIndex": 2, "accounts": [0, 1, 0],
                "data": _b58(create_data),
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=wallet,
        )
        self.assertEqual(result["rent_deposit_lamports"], rent)
        self.assertEqual(result["rent_still_locked_lamports"], rent)
        self.assertEqual(result["rent_deposit_accounts"][0]["account"], str(account))
        self.assertTrue(result["rent_evidence_complete"])

    def test_create_account_with_seed_wrong_derived_address_keeps_rent_unknown(self):
        token_program = Pubkey.from_string("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
        wallet = WSOL
        base = Pubkey.from_string(wallet)
        seed = "pumppilot-wsol"
        rent = 2_039_280
        seed_bytes = seed.encode("utf-8")
        create_data = (
            (3).to_bytes(4, "little") + bytes(base)
            + len(seed_bytes).to_bytes(8, "little") + seed_bytes
            + rent.to_bytes(8, "little") + (165).to_bytes(8, "little")
            + bytes(token_program)
        )
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [10_000_000, 0, 0],
            "postBalances": [10_000_000 - rent - 5_000, rent, 0],
            "preTokenBalances": [],
            "postTokenBalances": [{
                "accountIndex": 1, "owner": wallet, "mint": WSOL,
                "uiTokenAmount": {"amount": "0"},
            }],
            "innerInstructions": [],
        })
        wrong_account = str(Pubkey.new_unique())
        tx["transaction"]["message"] = {
            "accountKeys": [wallet, wrong_account, "11111111111111111111111111111111"],
            "instructions": [{
                "programIdIndex": 2, "accounts": [0, 1, 0],
                "data": _b58(create_data),
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=wallet,
        )
        self.assertIsNone(result["rent_deposit_lamports"])
        self.assertFalse(result["rent_evidence_complete"])

    def test_created_and_closed_token_account_in_one_attempt_is_unknown(self):
        system = "11111111111111111111111111111111"
        token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        rent = 2_039_280
        create_data = (
            (0).to_bytes(4, "little") + rent.to_bytes(8, "little")
            + (165).to_bytes(8, "little") + bytes(Pubkey.from_string(token_program))
        )
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [10_000_000, 0, 0, 0],
            "postBalances": [9_995_000, 0, 0, 0],
            "preTokenBalances": [], "postTokenBalances": [],
            "innerInstructions": [{
                "index": 0,
                "instructions": [{
                    "programIdIndex": 1, "accounts": [0, 2],
                    "data": _b58(create_data),
                }],
            }],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, system, "NewTokenAccount1111111111111111111111111111", token_program],
            "instructions": [{
                "programIdIndex": 3, "accounts": [2, 0, 0],
                "data": _b58(bytes([9])),
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertIsNone(result["rent_deposit_lamports"])
        self.assertFalse(result["rent_evidence_complete"])
        self.assertFalse(result["attempt_cost_evidence_complete"])

    def test_finalized_attempt_records_actual_token_account_rent_refund(self):
        token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        ata = "TokenAccount111111111111111111111111111111"
        rent = 2_039_280
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [10_000_000, 0, rent],
            "postBalances": [10_000_000 + rent - 5_000, 0, 0],
            "preTokenBalances": [{
                "accountIndex": 2, "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "0"},
            }],
            "postTokenBalances": [],
            "innerInstructions": [],
        })
        tx["transaction"]["message"] = {
            "accountKeys": [WALLET, token_program, ata],
            "instructions": [{
                "programIdIndex": 1, "accounts": [2, 0, 0],
                "data": _b58(bytes([9])),
            }],
        }
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertEqual(result["rent_deposit_lamports"], 0)
        self.assertEqual(result["rent_refund_lamports"], rent)
        self.assertEqual(result["rent_still_locked_lamports"], 0)
        self.assertTrue(result["rent_evidence_complete"])
        self.assertTrue(result["attempt_cost_evidence_complete"])

    def test_rent_evidence_stays_unknown_when_inner_instructions_are_missing(self):
        tx = _tx({
            "err": None, "fee": 5_000,
            "preBalances": [10_000_000], "postBalances": [9_995_000],
            "preTokenBalances": [], "postTokenBalances": [],
        })
        result = reconcile_finalized_attempt(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
        )
        self.assertIsNone(result["rent_deposit_lamports"])
        self.assertIsNone(result["rent_refund_lamports"])
        self.assertFalse(result["rent_evidence_complete"])
        self.assertFalse(result["attempt_cost_evidence_complete"])

    def test_reconciles_buy_using_native_debit_when_wsol_ata_is_closed(self):
        tx = _tx({
            "err": None,
            "fee": 5000,
            "preBalances": [10_000_000_000],
            "postBalances": [9_998_995_000],
            "preTokenBalances": [],
            "postTokenBalances": [{
                "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "950000"},
            }],
        })
        result = reconcile_finalized_swap(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
            input_mint=WSOL, output_mint=TOKEN,
            input_amount_raw="1000000", minimum_output_raw="900000",
        )
        self.assertTrue(result["reconciled"])
        self.assertEqual(result["actual_output_amount_raw"], 950000)
        self.assertFalse(result["paper_fill_created"])

    def test_reconciles_sell_using_native_credit_when_wsol_ata_is_closed(self):
        tx = _tx({
            "err": None,
            "fee": 5000,
            "preBalances": [10_000_000_000],
            "postBalances": [10_000_905_000],
            "preTokenBalances": [{
                "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "1000000"},
            }],
            "postTokenBalances": [{
                "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "0"},
            }],
        })
        result = reconcile_finalized_swap(
            tx, expected_signature="signature-1", expected_wallet=WALLET,
            input_mint=TOKEN, output_mint=WSOL,
            input_amount_raw="1000000", minimum_output_raw="900000",
        )
        self.assertTrue(result["reconciled"])
        self.assertEqual(result["actual_output_amount_raw"], 910000)

    def test_rejects_token_input_amount_mismatch(self):
        tx = _tx({
            "err": None, "fee": 5000,
            "preBalances": [10_000_000], "postBalances": [10_000_000],
            "preTokenBalances": [{
                "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "1000000"},
            }],
            "postTokenBalances": [{
                "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "1"},
            }],
        })
        with self.assertRaisesRegex(LiveExecutionError, "exact_token_input_delta_mismatch"):
            reconcile_finalized_swap(
                tx, expected_signature="signature-1", expected_wallet=WALLET,
                input_mint=TOKEN, output_mint=WSOL,
                input_amount_raw="1000000", minimum_output_raw="100",
            )

    def test_requires_two_rpc_metadata_agreement(self):
        meta = {
            "err": None, "fee": 5000,
            "preBalances": [10_000_000_000],
            "postBalances": [9_998_995_000],
            "preTokenBalances": [],
            "postTokenBalances": [{
                "owner": WALLET, "mint": TOKEN,
                "uiTokenAmount": {"amount": "950000"},
            }],
        }
        tx_a = _tx(meta, slot=123)
        tx_b = _tx({**meta}, slot=123)
        result = reconcile_dual_finalized_swaps(
            tx_a, tx_b, expected_signature="signature-1", expected_wallet=WALLET,
            input_mint=WSOL, output_mint=TOKEN,
            input_amount_raw="1000000", minimum_output_raw="900000",
        )
        self.assertTrue(result["dual_rpc_reconciled"])
        tx_b["meta"]["fee"] = 6000
        with self.assertRaisesRegex(LiveExecutionError, "provider_metadata_disagreement"):
            reconcile_dual_finalized_swaps(
                tx_a, tx_b, expected_signature="signature-1", expected_wallet=WALLET,
                input_mint=WSOL, output_mint=TOKEN,
                input_amount_raw="1000000", minimum_output_raw="900000",
            )


class _FakeRpcResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self, content_type=None):
        return self._payload


class _FakeRpcSession:
    """Deterministic Mainnet RPC pair. Genesis is mainnet; signatures finalize once sent."""

    def __init__(self, *, signature, fail_send=False, genesis=MAINNET_GENESIS_HASH,
                 slot_a=100, slot_b=100, inner_instructions=None,
                 inner_instructions_b=None):
        self.signature = signature
        self.fail_send = fail_send
        self.genesis = genesis
        self.slot_a = slot_a
        self.slot_b = slot_b
        self.inner_instructions = inner_instructions
        self.inner_instructions_b = inner_instructions_b
        self.sent = False

    def post(self, url, json=None, headers=None):
        method = (json or {}).get("method")
        params = (json or {}).get("params") or []
        if method == "getGenesisHash":
            result = self.genesis
        elif method == "simulateTransaction":
            is_b = url.endswith("b.example")
            slot = self.slot_b if is_b else self.slot_a
            inner = (
                self.inner_instructions_b if is_b and self.inner_instructions_b is not None
                else self.inner_instructions
            )
            value = {"err": None, "unitsConsumed": 1000}
            if inner is not None:
                value["innerInstructions"] = inner
            result = {"context": {"slot": slot}, "value": value}
        elif method == "isBlockhashValid":
            result = {"value": True}
        elif method == "getSignatureStatuses":
            if self.sent:
                result = {"value": [{"confirmationStatus": "finalized", "slot": 123, "err": None}]}
            else:
                result = {"value": [None]}
        elif method == "sendTransaction":
            if self.fail_send:
                raise RuntimeError("transport down")
            self.sent = True
            result = self.signature
        else:
            raise AssertionError(f"unexpected method {method}")
        return _FakeRpcResponse({"jsonrpc": "2.0", "id": 1, "result": result})


def _signed_memo_pair():
    keypair = Keypair()
    memo_program = Pubkey.from_string("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr")
    message = MessageV0.try_compile(
        keypair.pubkey(), [Instruction(memo_program, b"live-test", [])], [], Hash.default()
    )
    unsigned = VersionedTransaction.populate(message, [Signature.default()])
    signed = VersionedTransaction(message, [keypair])
    return (
        base64.b64encode(bytes(unsigned)).decode("ascii"),
        base64.b64encode(bytes(signed)).decode("ascii"),
        str(keypair.pubkey()),
        str(signed.signatures[0]),
    )


def _account_info(owner: str, lamports: int, data: bytes) -> dict:
    return {
        "owner": owner, "lamports": lamports, "executable": False,
        "data": [base64.b64encode(data).decode("ascii"), "base64"],
    }


def _token_account_info(mint: str, owner: str, amount: int, lamports: int) -> dict:
    raw = bytearray(165)
    raw[0:32] = bytes(Pubkey.from_string(mint))
    raw[32:64] = bytes(Pubkey.from_string(owner))
    raw[64:72] = amount.to_bytes(8, "little")
    return _account_info("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA", lamports, bytes(raw))


class _FakeSnapshotRpcSession:
    def __init__(self, pre_accounts, post_accounts, *, disagree_pre=False, disagree_post=False):
        self.pre_accounts = pre_accounts
        self.post_accounts = post_accounts
        self.disagree_pre = disagree_pre
        self.disagree_post = disagree_post

    def post(self, url, json=None, headers=None):
        method = (json or {}).get("method")
        params = (json or {}).get("params") or []
        is_b = url.endswith("b.example")
        if method == "getGenesisHash":
            result = MAINNET_GENESIS_HASH
        elif method == "getMultipleAccounts":
            values = list(self.pre_accounts)
            if is_b and self.disagree_pre:
                values[1] = _token_account_info(
                    str(Pubkey.from_bytes(base64.b64decode(values[1]["data"][0])[0:32])),
                    str(Pubkey.from_bytes(base64.b64decode(values[1]["data"][0])[32:64])),
                    101, values[1]["lamports"],
                )
            result = {"context": {"slot": 100 if not is_b else 101}, "value": values}
        elif method == "simulateTransaction":
            values = list(self.post_accounts)
            if is_b and self.disagree_post:
                values[1] = _token_account_info(
                    str(Pubkey.from_bytes(base64.b64decode(values[1]["data"][0])[0:32])),
                    str(Pubkey.from_bytes(base64.b64decode(values[1]["data"][0])[32:64])),
                    151, values[1]["lamports"],
                )
            slot = 101 if not is_b else 102
            result = {
                "context": {"slot": slot},
                "value": {"err": None, "unitsConsumed": 1200, "accounts": values},
            }
        else:
            raise AssertionError(f"unexpected method {method}")
        return _FakeRpcResponse({"jsonrpc": "2.0", "id": 1, "result": result})


class NotLandedProofTests(unittest.IsolatedAsyncioTestCase):
    class Session:
        def __init__(self, *, status_a=None, status_b=None, height_a=501,
                     height_b=502, slot_a=600, slot_b=601):
            self.status_a, self.status_b = status_a, status_b
            self.height_a, self.height_b = height_a, height_b
            self.slot_a, self.slot_b = slot_a, slot_b

        def post(self, url, json=None, headers=None):
            method = (json or {}).get("method")
            is_b = url.endswith("b.example")
            if method == "getGenesisHash":
                result = MAINNET_GENESIS_HASH
            elif method == "getSignatureStatuses":
                result = {"value": [self.status_b if is_b else self.status_a]}
            elif method == "getBlockHeight":
                result = {"value": self.height_b if is_b else self.height_a}
            elif method == "getSlot":
                result = {"value": self.slot_b if is_b else self.slot_a}
            else:
                raise AssertionError(f"unexpected method {method}")
            return _FakeRpcResponse({"jsonrpc": "2.0", "id": 1, "result": result})

    async def test_confirms_not_landed_only_after_both_finalized_heights_pass_expiry(self):
        result = await confirm_not_landed_on_two_rpcs(
            self.Session(), RPC_A, RPC_B, "sig-not-landed",
            last_valid_block_height=500,
        )
        self.assertEqual(result["attempt_status"], "confirmed_not_landed")
        self.assertEqual(result["provider_count"], 2)
        self.assertEqual(result["slot"], 600)
        self.assertIsNone(result["not_landed_proof"]["status_a"])
        self.assertEqual(result["not_landed_proof"]["finalized_block_height_a"], 501)
        self.assertFalse(result["rebroadcasted"])

    async def test_rejects_status_observed_by_either_provider(self):
        session = self.Session(status_b={"confirmationStatus": "processed", "err": None})
        with self.assertRaisesRegex(LiveExecutionError, "not_landed_signature_observed"):
            await confirm_not_landed_on_two_rpcs(
                session, RPC_A, RPC_B, "sig-observed", last_valid_block_height=500)

    async def test_rejects_until_both_finalized_heights_exceed_expiry(self):
        session = self.Session(height_a=501, height_b=500)
        with self.assertRaisesRegex(LiveExecutionError, "not_landed_blockhash_not_expired_on_both_rpcs"):
            await confirm_not_landed_on_two_rpcs(
                session, RPC_A, RPC_B, "sig-pending", last_valid_block_height=500)


class LiveBroadcastTests(unittest.IsolatedAsyncioTestCase):
    async def test_broadcasts_once_after_dual_mainnet_simulation(self):
        _unsigned, signed_b64, wallet, signature = _signed_memo_pair()
        session = _FakeRpcSession(signature=signature)
        simulation = await simulate_signed_on_two_rpcs(session, RPC_A, RPC_B, signed_b64)
        self.assertTrue(simulation["signature_verified"])
        with patch.dict(os.environ, {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}, clear=False):
            result = await broadcast_idempotently(
                session, RPC_A, RPC_B, signed_b64, signature,
                expected_wallet=wallet, simulation_evidence=simulation,
                execution_status="simulated", confirm_live_execution=True,
            )
        self.assertEqual(result["status"], "broadcast_accepted")
        self.assertTrue(result["broadcasted_now"])

    async def test_broadcast_refuses_without_explicit_confirmation_and_flag(self):
        _unsigned, signed_b64, wallet, signature = _signed_memo_pair()
        session = _FakeRpcSession(signature=signature)
        simulation = await simulate_signed_on_two_rpcs(session, RPC_A, RPC_B, signed_b64)
        with patch.dict(os.environ, {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}, clear=False):
            with self.assertRaisesRegex(LiveExecutionError, "explicit_execution_confirmation_required"):
                await broadcast_idempotently(
                    session, RPC_A, RPC_B, signed_b64, signature,
                    expected_wallet=wallet, simulation_evidence=simulation,
                    execution_status="simulated", confirm_live_execution=False,
                )
        with patch.dict(os.environ, {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "false"}, clear=False):
            with self.assertRaisesRegex(LiveExecutionError, "broadcast_not_approved"):
                await broadcast_idempotently(
                    session, RPC_A, RPC_B, signed_b64, signature,
                    expected_wallet=wallet, simulation_evidence=simulation,
                    execution_status="simulated", confirm_live_execution=True,
                )

    async def test_broadcast_rejects_devnet_genesis(self):
        _unsigned, signed_b64, _wallet, _signature = _signed_memo_pair()
        session = _FakeRpcSession(
            signature="1" * 64,
            genesis="EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG",
        )
        with self.assertRaisesRegex(LiveExecutionError, "genesis_mismatch"):
            await simulate_signed_on_two_rpcs(session, RPC_A, RPC_B, signed_b64)

    async def test_ambiguous_transport_becomes_unknown_never_retried(self):
        _unsigned, signed_b64, wallet, signature = _signed_memo_pair()
        session = _FakeRpcSession(signature=signature, fail_send=True)
        simulation = await simulate_signed_on_two_rpcs(session, RPC_A, RPC_B, signed_b64)
        with patch.dict(os.environ, {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}, clear=False):
            with self.assertRaisesRegex(LiveExecutionError, "broadcast_unknown_do_not_retry"):
                await broadcast_idempotently(
                    session, RPC_A, RPC_B, signed_b64, signature,
                    expected_wallet=wallet, simulation_evidence=simulation,
                    execution_status="simulated", confirm_live_execution=True,
                )
        self.assertFalse(session.sent)


class RentAccountHistoryTests(unittest.TestCase):
    def setUp(self):
        self.wallet = str(Pubkey.new_unique())

    def _attempt(self, signature, slot, deposits=None, refunds=None):
        return {
            "signature": signature, "slot": slot, "finalized_slot": slot,
            "wallet_address": self.wallet,
            "attempt_status": "confirmed_success", "dual_rpc_reconciled": True,
            "rent_evidence_complete": True,
            "rent_deposit_accounts": deposits or [],
            "rent_refund_accounts": refunds or [],
        }

    def _coverage(self, attempts):
        unique = {item["signature"]: item for item in attempts}
        signatures = sorted(unique)
        digest = hashlib.sha256("\n".join(signatures).encode("utf-8")).hexdigest()
        first_seen = min(item["finalized_slot"] for item in unique.values())
        through = max(item["finalized_slot"] for item in unique.values())
        providers = [
            {"provider_id": "rpc-provider-a.example", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2",
             "pagination_complete": True, "first_seen_slot": first_seen,
             "finalized_through_slot": through, "signature_count": len(signatures), "signature_digest": digest},
            {"provider_id": "rpc-provider-b.example", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2",
             "pagination_complete": True, "first_seen_slot": first_seen,
             "finalized_through_slot": through, "signature_count": len(signatures), "signature_digest": digest},
        ]
        return {"schema_version": 1, "wallet_address": self.wallet,
                "source": "getSignaturesForAddress_full_pagination", "pagination_complete": True,
                "first_seen_slot": first_seen, "finalized_through_slot": through,
                "signatures": signatures, "signature_digest": digest, "providers": providers}

    def _reconcile(self, attempts):
        return reconcile_rent_account_history(attempts, history_coverage=self._coverage(attempts))

    def test_create_then_close_across_transactions_reconciles_by_address(self):
        account = str(Pubkey.new_unique())
        result = self._reconcile([
            self._attempt("create-signature", 100, deposits=[
                {"account": account, "lamports": 2_039_280, "account_index": 3},
            ]),
            self._attempt("close-signature", 120, refunds=[
                {"account": account, "lamports": 2_039_280, "account_index": 9},
            ]),
        ])
        self.assertEqual(result["rent_deposit_lamports"], 2_039_280)
        self.assertEqual(result["rent_refund_lamports"], 2_039_280)
        self.assertEqual(result["rent_still_locked_lamports"], 0)
        self.assertTrue(result["rent_history_manifest_consistent"])
        self.assertFalse(result["rent_history_complete"])

    def test_replayed_signature_is_idempotent(self):
        account = str(Pubkey.new_unique())
        attempt = self._attempt("create-signature", 100, deposits=[
            {"account": account, "lamports": 2_039_280, "account_index": 3},
        ])
        result = self._reconcile([attempt, dict(attempt)])
        self.assertEqual(result["attempt_count"], 1)
        self.assertEqual(result["duplicate_replay_count"], 1)
        self.assertEqual(result["rent_deposit_lamports"], 2_039_280)
        self.assertEqual(result["rent_still_locked_lamports"], 2_039_280)

    def test_history_without_coverage_attestation_fails_closed(self):
        with self.assertRaisesRegex(LiveExecutionError, "coverage_unproven"):
            reconcile_rent_account_history([self._attempt("signature", 100)])

    def test_refund_without_observed_creation_fails_closed(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "refund_without_deposit"):
            self._reconcile([
                self._attempt("close-signature", 120, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
            ])

    def test_duplicate_close_fails_closed(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "refund_without_deposit"):
            self._reconcile([
                self._attempt("create-signature", 100, deposits=[
                    {"account": account, "lamports": 2_039_280, "account_index": 3},
                ]),
                self._attempt("close-signature", 120, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
                self._attempt("duplicate-close", 130, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
            ])

    def test_same_slot_cross_transaction_order_is_ambiguous(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "same_slot_order_ambiguous"):
            self._reconcile([
                self._attempt("create-signature", 100, deposits=[
                    {"account": account, "lamports": 2_039_280, "account_index": 3},
                ]),
                self._attempt("close-signature", 100, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
            ])

    def test_conflicting_duplicate_signature_fails_closed(self):
        account = str(Pubkey.new_unique())
        first = self._attempt("same-signature", 100, deposits=[
            {"account": account, "lamports": 2_039_280, "account_index": 3},
        ])
        conflicting = self._attempt("same-signature", 100, deposits=[
            {"account": account, "lamports": 2_000_000, "account_index": 3},
        ])
        with self.assertRaisesRegex(LiveExecutionError, "duplicate_signature_conflict"):
            self._reconcile([first, conflicting])

    def test_account_can_be_recreated_after_a_fully_reconciled_close(self):
        account = str(Pubkey.new_unique())
        result = self._reconcile([
            self._attempt("create-1", 100, deposits=[
                {"account": account, "lamports": 2_039_280, "account_index": 3},
            ]),
            self._attempt("close-1", 110, refunds=[
                {"account": account, "lamports": 2_039_280, "account_index": 8},
            ]),
            self._attempt("create-2", 120, deposits=[
                {"account": account, "lamports": 2_050_000, "account_index": 4},
            ]),
        ])
        self.assertEqual(result["rent_deposit_lamports"], 4_089_280)
        self.assertEqual(result["rent_refund_lamports"], 2_039_280)
        self.assertEqual(result["rent_still_locked_lamports"], 2_050_000)

    def test_same_transaction_create_close_must_bind_same_account_index(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "same_transaction_account_index_disagreement"):
            self._reconcile([
                self._attempt("same-tx", 100, deposits=[
                    {"account": account, "lamports": 2_039_280, "account_index": 3},
                ], refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 4},
                ]),
            ])

    def test_failed_attempt_cannot_claim_committed_rent_events(self):
        account = str(Pubkey.new_unique())
        attempt = self._attempt("failed-tx", 100, deposits=[
            {"account": account, "lamports": 2_039_280, "account_index": 3},
        ])
        attempt["attempt_status"] = "confirmed_failure"
        with self.assertRaisesRegex(LiveExecutionError, "failed_attempt_has_rent_events"):
            self._reconcile([attempt])

    def test_invalid_account_address_fails_closed(self):
        with self.assertRaisesRegex(LiveExecutionError, "account_address_invalid"):
            self._reconcile([
                self._attempt("bad-address", 100, deposits=[
                    {"account": "not-a-solana-address", "lamports": 2_039_280, "account_index": 3},
                ]),
            ])

    def test_coverage_requires_two_distinct_providers(self):
        attempts = [self._attempt("coverage-signature", 100)]
        coverage = self._coverage(attempts)
        coverage["providers"][1]["provider_id"] = coverage["providers"][0]["provider_id"]
        with self.assertRaisesRegex(LiveExecutionError, "provider_identity_not_independent"):
            reconcile_rent_account_history(attempts, history_coverage=coverage)

    def test_coverage_signature_set_must_match_hydrated_attempts(self):
        attempts = [self._attempt("coverage-signature", 100)]
        coverage = self._coverage(attempts)
        coverage["signatures"] = ["unhydrated-signature"]
        coverage["signature_digest"] = hashlib.sha256(b"unhydrated-signature").hexdigest()
        for provider in coverage["providers"]:
            provider["signature_digest"] = coverage["signature_digest"]
            provider["signature_count"] = 1
        with self.assertRaisesRegex(LiveExecutionError, "coverage_signature_set_mismatch"):
            reconcile_rent_account_history(attempts, history_coverage=coverage)

    def test_coverage_requires_complete_pagination_on_both_providers(self):
        attempts = [self._attempt("coverage-signature", 100)]
        coverage = self._coverage(attempts)
        coverage["providers"][1]["pagination_complete"] = False
        with self.assertRaisesRegex(LiveExecutionError, "provider_pagination_incomplete"):
            reconcile_rent_account_history(attempts, history_coverage=coverage)


if __name__ == "__main__":
    unittest.main()