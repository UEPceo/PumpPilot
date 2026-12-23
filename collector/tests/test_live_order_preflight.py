import base64
import hashlib
import json
import os
import unittest
from unittest.mock import AsyncMock, patch

# LIVE RPC calls claim shared pacing slots (batch 4); floor interval
# keeps the fake-RPC suite fast without changing the ceiling logic.
os.environ.setdefault("COLLECTOR_RPC_MIN_INTERVAL_SECONDS", "0.05")

from solders.hash import Hash
from solders.instruction import AccountMeta, CompiledInstruction, Instruction
from solders.message import MessageAddressTableLookup, MessageHeader, MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.live_order_preflight import (
    LiveOrderPreflightError, check_dual_rpc_blockhash_expiry,
    derive_jupiter_user_token_accounts, fetch_jupiter_mint_evidence,
    parse_execution_order, run_live_order_preflight,
    validate_jupiter_route_pool_owner_evidence,
)
from collector.live_rpc import RpcEndpoint
from collector.pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID,
)
from collector.live_jupiter_transaction_guard import JupiterTransactionGuardError, validate_jupiter_unsigned_transaction

MEMO_PROGRAM = Pubkey.from_string("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr")
TAKER = str(Pubkey.new_unique())
OUTPUT_MINT = str(Pubkey.new_unique())


def _unsigned_jupiter_transaction(*, payer=None, extra_signer=None, signature=None, program=None):
    payer = payer or Pubkey.from_string(TAKER)
    accounts = [AccountMeta(extra_signer, True, False)] if extra_signer else []
    instruction = Instruction(program or MEMO_PROGRAM, b"jupiter structural preflight fixture", accounts)
    message = MessageV0.try_compile(payer, [instruction], [], Hash.default())
    signatures = [Signature.default()] * message.header.num_required_signatures
    if signature is not None:
        signatures[0] = signature
    transaction = VersionedTransaction.populate(message, signatures)
    return base64.b64encode(bytes(transaction)).decode("ascii")


class JupiterMintAndAtaEvidenceTests(unittest.IsolatedAsyncioTestCase):
    def _mint_account(self, decimals, owner):
        raw = bytearray(82)
        raw[36:44] = (1_000_000).to_bytes(8, "little")
        raw[44] = decimals
        raw[45] = 1
        return {
            "owner": str(owner), "lamports": 1_461_600,
            "data": [base64.b64encode(raw).decode("ascii"), "base64"],
        }

    async def test_mint_owner_decimals_and_state_are_verified_on_both_rpcs(self):
        mint, wsol = str(Pubkey.new_unique()), "So11111111111111111111111111111111111111112"
        values = [
            self._mint_account(6, TOKEN_PROGRAM_ID),
            self._mint_account(9, TOKEN_PROGRAM_ID),
        ]
        async def rpc(_session, endpoint, method, _params):
            self.assertEqual(method, "getMultipleAccounts")
            return {
                "context": {"slot": 100 if endpoint.url.endswith("a.example") else 101},
                "value": values,
            }
        with patch("collector.live_order_preflight._rpc", side_effect=rpc):
            result = await fetch_jupiter_mint_evidence(
                None, mint=mint, rpc_a=RpcEndpoint("https://a.example"),
                rpc_b=RpcEndpoint("https://b.example"),
            )
        self.assertEqual(result["decimals"], 6)
        self.assertEqual(result["token_program"], str(TOKEN_PROGRAM_ID))
        self.assertEqual(result["slot_delta"], 1)
        self.assertTrue(result["dual_rpc_account_state_agreement"])
        self.assertFalse(result["token_2022"])

    async def test_token2022_mint_is_identified_and_provider_state_mismatch_fails(self):
        mint = str(Pubkey.new_unique())
        values_a = [
            self._mint_account(6, TOKEN_2022_PROGRAM_ID),
            self._mint_account(9, TOKEN_PROGRAM_ID),
        ]
        values_b = [
            self._mint_account(7, TOKEN_2022_PROGRAM_ID),
            self._mint_account(9, TOKEN_PROGRAM_ID),
        ]
        async def rpc(_session, endpoint, _method, _params):
            return {
                "context": {"slot": 200 if endpoint.url.endswith("a.example") else 201},
                "value": values_a if endpoint.url.endswith("a.example") else values_b,
            }
        with patch("collector.live_order_preflight._rpc", side_effect=rpc):
            with self.assertRaisesRegex(LiveOrderPreflightError, "mint_account_dual_rpc_state_disagreement"):
                await fetch_jupiter_mint_evidence(
                    None, mint=mint, rpc_a=RpcEndpoint("https://a.example"),
                    rpc_b=RpcEndpoint("https://b.example"),
                )

    def test_user_token_accounts_are_derived_from_wallet_mint_and_token_program(self):
        taker, mint = str(Pubkey.new_unique()), str(Pubkey.new_unique())
        result = derive_jupiter_user_token_accounts(
            taker=taker, mint=mint, token_program=str(TOKEN_2022_PROGRAM_ID),
        )
        expected_output = Pubkey.find_program_address(
            [bytes(Pubkey.from_string(taker)), bytes(TOKEN_2022_PROGRAM_ID),
             bytes(Pubkey.from_string(mint))],
            ASSOCIATED_TOKEN_PROGRAM_ID,
        )[0]
        self.assertEqual(result["output_token_ata"], str(expected_output))
        self.assertEqual(result["wallet"], taker)

    async def test_preflight_fails_closed_for_amm_without_pinned_semantic_decoder(self):
        mint, taker = str(Pubkey.new_unique()), str(Pubkey.new_unique())
        route_account = str(Pubkey.new_unique())
        buy = {
            "out_amount": "500", "transaction": _unsigned_jupiter_transaction(),
            "last_valid_block_height": 1000, "request_id": "jup-test",
            "in_amount": 10_000_000, "router": "jupiter", "route_labels": ["Raydium"],
            "price_impact": "0.01", "fee_bps": 5, "fee_mint": mint,
            "network_fees": {}, "missing_network_fees": [],
            "observed_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc),
            "route_pools": [route_account],
            "route_hops": [{
                "amm_key": route_account,
                "input_mint": "So11111111111111111111111111111111111111112",
                "output_mint": mint,
            }],
            "allowed_amm_program_ids": [str(MEMO_PROGRAM)],
            "transaction_integrity": {
                "valid": True, "all_account_keys": [taker, route_account],
                "invoked_program_ids": [str(MEMO_PROGRAM)],
                "account_identity_sha256": "d" * 64,
                "instruction_account_evidence": [{
                    "program_id": str(MEMO_PROGRAM),
                    "account_addresses": [route_account],
                }],
            }, "lookup_table_evidence": [],
        }
        sell = {
            "in_amount": "500", "out_amount": 9_000_000, "router": "jupiter",
            "route_labels": ["Raydium"], "price_impact_pct": "0.01",
            "fee_bps": 5, "fee_mint": "So11111111111111111111111111111111111111112",
            "signature_fee_lamports": 5000, "priority_fee_lamports": 1000,
            "rent_fee_lamports": 0,
        }
        mint_evidence = {
            "token_program": str(TOKEN_PROGRAM_ID), "decimals": 6,
            "token_2022": False, "dual_rpc_account_state_agreement": True,
        }
        user_accounts = {
            "wallet": taker, "input_wsol_ata": str(Pubkey.new_unique()),
            "output_token_ata": str(Pubkey.new_unique()),
        }
        simulation = {
            "passed": True, "rpc_a": {"slot": 100, "units_consumed": 1000},
            "rpc_b": {"slot": 101, "units_consumed": 1000}, "slot_delta": 1,
            "transaction_sha256": "a" * 64, "message_sha256": "b" * 64,
            "inner_instruction_evidence": [{
                "outer_instruction_index": 0, "program_id": str(MEMO_PROGRAM),
                "account_addresses": [route_account], "account_indexes": [1],
                "data_sha256": "c" * 64,
            }],
            "account_snapshots": {
                "exact_delta_ready": False, "state_digest_sha256": hashlib.sha256(json.dumps({
                    "addresses": [route_account],
                    "pre": [{"owner": str(MEMO_PROGRAM), "executable": False}],
                    "post": [{"owner": str(MEMO_PROGRAM), "executable": False}],
                }, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                "provider_state_agreement": True,
                "pre_state_slot_a": 98, "pre_state_slot_b": 99,
                "post_state_slot_a": 100, "post_state_slot_b": 101,
                "accounts": [{
                    "address": route_account,
                    "pre": {"owner": str(MEMO_PROGRAM), "executable": False},
                    "post": {"owner": str(MEMO_PROGRAM), "executable": False},
                }],
            },
        }
        simulation_mock = AsyncMock(return_value=simulation)
        with patch("collector.live_order_preflight.fetch_execution_order", new=AsyncMock(return_value=buy)), \
             patch("collector.live_order_preflight.fetch_order_quote", new=AsyncMock(return_value=sell)), \
             patch("collector.live_order_preflight.resolve_mainnet_rpc_endpoints", return_value=(
                 RpcEndpoint("https://a.example"), RpcEndpoint("https://b.example"),
             )), \
             patch("collector.live_order_preflight.fetch_jupiter_mint_evidence", new=AsyncMock(return_value=mint_evidence)), \
             patch("collector.live_order_preflight.derive_jupiter_user_token_accounts", return_value=user_accounts), \
             patch("collector.live_order_preflight.simulate_unsigned_on_two_rpcs", new=simulation_mock), \
             patch("collector.live_order_preflight.check_dual_rpc_blockhash_expiry", new=AsyncMock(return_value={"valid": True})):
            with self.assertRaisesRegex(
                LiveOrderPreflightError, "amm_program_has_no_pinned_semantic_decoder"
            ):
                await run_live_order_preflight(
                    None, mint=mint, amount_lamports=10_000_000, taker=taker,
                )


class JupiterRoutePoolOwnerEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.pool = str(Pubkey.new_unique())
        self.program = str(MEMO_PROGRAM)
        self.accounts = [{
            "address": self.pool,
            "pre": {"owner": self.program, "executable": False},
            "post": {"owner": self.program, "executable": False},
        }]
        self.snapshot = {
            "accounts": self.accounts,
            "provider_state_agreement": True,
            "state_digest_sha256": hashlib.sha256(json.dumps({
                "addresses": [self.pool],
                "pre": [self.accounts[0]["pre"]],
                "post": [self.accounts[0]["post"]],
            }, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
            "pre_state_slot_a": 100, "pre_state_slot_b": 101,
            "post_state_slot_a": 102, "post_state_slot_b": 103,
        }
        self.instructions = [{
            "program_id": self.program, "account_addresses": [self.pool],
        }]
        self.cpi_instructions = [{
            "outer_instruction_index": 0, "program_id": self.program,
            "account_addresses": [self.pool], "account_indexes": [1],
            "data_sha256": "a" * 64,
        }]

    def test_pool_must_be_instruction_account_owned_by_allowlisted_amm_program(self):
        evidence = validate_jupiter_route_pool_owner_evidence(
            route_pools=[self.pool],
            instruction_account_evidence=self.instructions,
            inner_instruction_evidence=self.cpi_instructions,
            allowed_amm_program_ids=[self.program],
            account_snapshots=self.snapshot,
        )
        self.assertEqual(evidence[0]["pool"], self.pool)
        self.assertEqual(evidence[0]["owner_program"], self.program)
        self.assertTrue(evidence[0]["owner_is_allowlisted_amm_program"])

    def test_pool_not_referenced_by_instruction_is_rejected(self):
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_not_bound_to_instruction_accounts"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool],
                instruction_account_evidence=[{"program_id": self.program, "account_addresses": []}],
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program],
                account_snapshots=self.snapshot,
            )

    def test_snapshot_requires_dual_provider_state_agreement(self):
        bad = {**self.snapshot, "provider_state_agreement": False}
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_snapshot_provider_disagreement"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool], instruction_account_evidence=self.instructions,
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program], account_snapshots=bad,
            )

    def test_snapshot_digest_must_match_exact_account_states(self):
        bad = {**self.snapshot, "state_digest_sha256": "b" * 64}
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_snapshot_state_digest_mismatch"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool], instruction_account_evidence=self.instructions,
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program], account_snapshots=bad,
            )

    def test_snapshot_requires_aligned_provider_slots_and_digest(self):
        bad_slots = {**self.snapshot, "post_state_slot_b": 110}
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_snapshot_slot_disagreement"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool], instruction_account_evidence=self.instructions,
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program], account_snapshots=bad_slots,
            )
        bad_digest = {**self.snapshot, "state_digest_sha256": "invalid"}
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_snapshot_state_digest_invalid"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool], instruction_account_evidence=self.instructions,
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program], account_snapshots=bad_digest,
            )

    def test_duplicate_account_snapshots_are_rejected(self):
        bad = {**self.snapshot, "accounts": [*self.accounts, *self.accounts]}
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_account_snapshot_duplicate"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool], instruction_account_evidence=self.instructions,
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program], account_snapshots=bad,
            )

    def test_pool_with_unallowlisted_owner_or_executable_flag_is_rejected(self):
        def snapshot_with_accounts(accounts):
            snapshot = {**self.snapshot, "accounts": accounts}
            state_blob = json.dumps({
                "addresses": [item["address"] for item in accounts],
                "pre": [item.get("pre") for item in accounts],
                "post": [item.get("post") for item in accounts],
            }, sort_keys=True, separators=(",", ":")).encode()
            snapshot["state_digest_sha256"] = hashlib.sha256(state_blob).hexdigest()
            return snapshot

        bad = [{
            "address": self.pool,
            "pre": {"owner": str(Pubkey.new_unique()), "executable": False},
            "post": {"owner": str(Pubkey.new_unique()), "executable": False},
        }]
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_owner_not_allowlisted_or_stable"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool], instruction_account_evidence=self.instructions,
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program], account_snapshots=snapshot_with_accounts(bad),
            )
        executable = [{
            "address": self.pool,
            "pre": {"owner": self.program, "executable": True},
            "post": {"owner": self.program, "executable": True},
        }]
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_owner_not_allowlisted_or_stable"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool], instruction_account_evidence=self.instructions,
                inner_instruction_evidence=self.cpi_instructions,
                allowed_amm_program_ids=[self.program], account_snapshots=snapshot_with_accounts(executable),
            )

    def test_pool_must_be_referenced_by_cpi_invoked_by_its_snapshot_owner(self):
        wrong_program = str(Pubkey.new_unique())
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_route_pool_not_bound_to_owner_cpi"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool],
                instruction_account_evidence=self.instructions,
                inner_instruction_evidence=[{
                    "program_id": wrong_program, "account_addresses": [self.pool],
                }],
                allowed_amm_program_ids=[self.program],
                account_snapshots=self.snapshot,
            )

    def test_missing_cpi_evidence_fails_closed(self):
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "jupiter_amm_cpi_instruction_evidence_missing"
        ):
            validate_jupiter_route_pool_owner_evidence(
                route_pools=[self.pool],
                instruction_account_evidence=self.instructions,
                inner_instruction_evidence=[],
                allowed_amm_program_ids=[self.program],
                account_snapshots=self.snapshot,
            )


class LiveOrderPreflightParserTests(unittest.TestCase):
    def setUp(self):
        self.allowlist = patch.dict(os.environ, {
            "PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS": str(MEMO_PROGRAM),
            "PUMPPILOT_LIVE_ALLOWED_AMM_PROGRAM_IDS": str(MEMO_PROGRAM),
        })
        self.allowlist.start()
        self.addCleanup(self.allowlist.stop)

    def payload(self):
        return {
            "inputMint": "So11111111111111111111111111111111111111112",
            "outputMint": OUTPUT_MINT,
            "taker": TAKER,
            "inAmount": "10000000",
            "outAmount": "987654321",
            "otherAmountThreshold": "983000000",
            "lastValidBlockHeight": 123456,
            "router": "metis",
            "requestId": "req-123",
            "transaction": _unsigned_jupiter_transaction(),
            "transactionVersion": 0,
            "priceImpact": 0.75,
            "feeBps": 50,
            "feeMint": "So11111111111111111111111111111111111111112",
            "signatureFeeLamports": 5000,
            "prioritizationFeeLamports": 0,
            "rentFeeLamports": 2039280,
            "routePlan": [{"swapInfo": {
                "label": "PumpSwap", "ammKey": str(Pubkey.new_unique()),
                "inputMint": "So11111111111111111111111111111111111111112",
                "outputMint": OUTPUT_MINT,
            }}],
        }

    def parse(self, payload):
        return parse_execution_order(
            payload,
            input_mint="So11111111111111111111111111111111111111112",
            output_mint=OUTPUT_MINT,
            amount=10_000_000,
            taker=TAKER,
        )

    def test_accepts_exact_size_unsigned_order_and_keeps_transaction_out_of_report(self):
        parsed = self.parse(self.payload())
        self.assertEqual(parsed["in_amount"], 10_000_000)
        self.assertEqual(parsed["out_amount"], 987654321)
        self.assertEqual(parsed["min_out_amount"], 983000000)
        self.assertEqual(parsed["transaction_version"], 0)
        self.assertEqual(parsed["network_fees"]["prioritizationFeeLamports"], 0)
        self.assertEqual(parsed["missing_network_fees"], [])
        self.assertEqual(parsed["route_labels"], ["PumpSwap"])
        self.assertEqual(len(parsed["route_pools"]), 1)
        self.assertEqual(parsed["route_hops"], [{
            "amm_key": parsed["route_pools"][0],
            "input_mint": "So11111111111111111111111111111111111111112",
            "output_mint": OUTPUT_MINT,
        }])
        self.assertTrue(parsed["transaction_bytes"])
        self.assertTrue(parsed["transaction_integrity"]["unsigned"])
        self.assertFalse(parsed["transaction_integrity"]["signing_permitted"])
        self.assertIn(TAKER, parsed["transaction_integrity"]["all_account_keys"])
        self.assertIn(str(MEMO_PROGRAM), parsed["transaction_integrity"]["all_account_keys"])

    def test_transaction_guard_reports_allowlisted_program_identity(self):
        raw = base64.b64decode(_unsigned_jupiter_transaction())
        report = validate_jupiter_unsigned_transaction(
            raw, expected_taker=TAKER, allowed_program_ids={str(MEMO_PROGRAM)},
        )
        self.assertEqual(report["invoked_program_ids"], [str(MEMO_PROGRAM)])
        self.assertIn(TAKER, report["all_account_keys"])
        self.assertIn(str(MEMO_PROGRAM), report["all_account_keys"])
        self.assertEqual(report["instruction_account_evidence"][0]["program_id"], str(MEMO_PROGRAM))
        self.assertFalse(report["instruction_account_evidence"][0]["program_account"]["is_writable"])
        self.assertTrue(report["account_identity_bound_to_unsigned_message"])
        self.assertEqual(len(report["account_identity_sha256"]), 64)
        self.assertTrue(report["program_allowlist_enforced"])

    def test_transaction_guard_rejects_unlisted_program(self):
        raw = base64.b64decode(_unsigned_jupiter_transaction(program=Pubkey.new_unique()))
        with self.assertRaisesRegex(
            JupiterTransactionGuardError, "jupiter_instruction_program_not_allowlisted"
        ):
            validate_jupiter_unsigned_transaction(
                raw, expected_taker=TAKER, allowed_program_ids={str(MEMO_PROGRAM)},
            )

    def test_route_plan_requires_a_valid_amm_pool_address(self):
        payload = self.payload()
        payload["routePlan"][0]["swapInfo"].pop("ammKey")
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "route_amm_pool_address_invalid_or_missing"
        ):
            self.parse(payload)

    def test_order_preflight_requires_explicit_program_allowlist(self):
        os.environ.pop("PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS", None)
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_program_allowlist_missing"):
            self.parse(self.payload())

    def test_order_preflight_requires_explicit_amm_owner_allowlist(self):
        os.environ.pop("PUMPPILOT_LIVE_ALLOWED_AMM_PROGRAM_IDS", None)
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_amm_owner_allowlist_missing"):
            self.parse(self.payload())

    def test_transaction_guard_accepts_only_resolved_lookup_table_accounts(self):
        payer = Pubkey.from_string(TAKER)
        table_key = Pubkey.new_unique()
        loaded_account = Pubkey.new_unique()
        message = MessageV0(
            MessageHeader(1, 0, 1),
            [payer, MEMO_PROGRAM],
            Hash.default(),
            [CompiledInstruction(program_id_index=1, accounts=bytes([2]), data=b"lookup-table-test")],
            [MessageAddressTableLookup(table_key, bytes([0]), bytes([]))],
        )
        raw = bytes(VersionedTransaction.populate(message, [Signature.default()]))
        report = validate_jupiter_unsigned_transaction(
            raw,
            expected_taker=TAKER,
            allowed_program_ids={str(MEMO_PROGRAM)},
            resolved_lookup_tables={str(table_key): [str(loaded_account)]},
        )
        self.assertEqual(report["resolved_lookup_table_count"], 1)
        self.assertEqual(report["loaded_writable_account_count"], 1)
        self.assertEqual(
            report["instruction_account_evidence"][0]["accounts"][0],
            {"address": str(loaded_account), "is_signer": False, "is_writable": True},
        )
        self.assertFalse(report["instruction_account_evidence"][0]["program_account"]["is_writable"])
        self.assertFalse(report["instruction_account_evidence"][0]["program_account"]["is_signer"])

    def test_transaction_guard_rejects_unresolved_lookup_table_accounts(self):
        payer = Pubkey.from_string(TAKER)
        table_key = Pubkey.new_unique()
        message = MessageV0(
            MessageHeader(1, 0, 0),
            [payer, MEMO_PROGRAM],
            Hash.default(),
            [CompiledInstruction(1, bytes([2]), b"lookup-table-test")],
            [MessageAddressTableLookup(table_key, bytes([0]), bytes([]))],
        )
        raw = bytes(VersionedTransaction.populate(message, [Signature.default()]))
        with self.assertRaisesRegex(
            JupiterTransactionGuardError, "jupiter_address_lookup_table_not_resolved"
        ):
            validate_jupiter_unsigned_transaction(
                raw, expected_taker=TAKER, allowed_program_ids={str(MEMO_PROGRAM)},
            )

    def test_rejects_malformed_serialized_transaction(self):
        payload = self.payload()
        payload["transaction"] = base64.b64encode(b"not-a-solana-transaction").decode()
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_transaction_decode_failed"):
            self.parse(payload)

    def test_rejects_transaction_for_different_fee_payer(self):
        payload = self.payload()
        payload["transaction"] = _unsigned_jupiter_transaction(payer=Pubkey.new_unique())
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_fee_payer_mismatch"):
            self.parse(payload)

    def test_rejects_transaction_with_existing_signature(self):
        payload = self.payload()
        payload["transaction"] = _unsigned_jupiter_transaction(
            signature=Signature.from_bytes(bytes([1]) * 64)
        )
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_transaction_must_be_unsigned"):
            self.parse(payload)

    def test_rejects_transaction_with_multiple_required_signers(self):
        payload = self.payload()
        payload["transaction"] = _unsigned_jupiter_transaction(extra_signer=Pubkey.new_unique())
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_signer_count_invalid"):
            self.parse(payload)

    def test_rejects_input_mint_mismatch(self):
        payload = self.payload()
        payload["inputMint"] = "UnexpectedInputMint"
        with self.assertRaisesRegex(LiveOrderPreflightError, "order_input_mint_mismatch"):
            self.parse(payload)

    def test_rejects_output_mint_mismatch(self):
        payload = self.payload()
        payload["outputMint"] = "UnexpectedOutputMint"
        with self.assertRaisesRegex(LiveOrderPreflightError, "order_output_mint_mismatch"):
            self.parse(payload)

    def test_rejects_taker_mismatch(self):
        payload = self.payload()
        payload["taker"] = "UnexpectedTaker"
        with self.assertRaisesRegex(LiveOrderPreflightError, "order_taker_mismatch"):
            self.parse(payload)

    def test_rejects_missing_request_identity_fields(self):
        for field, reason in (
            ("inputMint", "order_input_mint_mismatch"),
            ("outputMint", "order_output_mint_mismatch"),
            ("taker", "order_taker_mismatch"),
        ):
            payload = self.payload()
            payload.pop(field)
            with self.subTest(field=field):
                with self.assertRaisesRegex(LiveOrderPreflightError, reason):
                    self.parse(payload)

    def test_rejects_missing_or_invalid_minimum_output(self):
        for value in (None, "0", "987654322", 100):
            payload = self.payload()
            if value is None:
                payload.pop("otherAmountThreshold")
            else:
                payload["otherAmountThreshold"] = value
            with self.subTest(value=value):
                with self.assertRaisesRegex(LiveOrderPreflightError, "order_minimum_output_invalid"):
                    self.parse(payload)

    def test_rejects_missing_or_invalid_blockhash_expiry(self):
        for value in (None, 0, -1, "123456", True):
            payload = self.payload()
            if value is None:
                payload.pop("lastValidBlockHeight")
            else:
                payload["lastValidBlockHeight"] = value
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    LiveOrderPreflightError, "order_blockhash_expiry_missing_or_invalid"
                ):
                    self.parse(payload)

    def test_rejects_input_amount_mismatch(self):
        payload = self.payload()
        payload["inAmount"] = "10000001"
        with self.assertRaisesRegex(LiveOrderPreflightError, "order_input_amount_mismatch"):
            self.parse(payload)

    def test_rejects_missing_transaction_and_request_id(self):
        payload = self.payload()
        payload["transaction"] = ""
        with self.assertRaisesRegex(LiveOrderPreflightError, "assembled_transaction_missing"):
            self.parse(payload)
        payload = self.payload()
        payload.pop("requestId")
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_request_id_missing"):
            self.parse(payload)

    def test_rejects_oversized_transaction_and_unsupported_version(self):
        payload = self.payload()
        payload["transaction"] = base64.b64encode(b"x" * 1233).decode()
        with self.assertRaisesRegex(LiveOrderPreflightError, "assembled_transaction_size_invalid"):
            self.parse(payload)
        payload = self.payload()
        payload["transactionVersion"] = 2
        with self.assertRaisesRegex(LiveOrderPreflightError, "unsupported_transaction_version"):
            self.parse(payload)

    def test_rejects_negative_or_fractional_network_fee(self):
        payload = self.payload()
        payload["signatureFeeLamports"] = -1
        with self.assertRaisesRegex(LiveOrderPreflightError, "invalid_signatureFeeLamports"):
            self.parse(payload)
        payload = self.payload()
        payload["signatureFeeLamports"] = 1.5
        with self.assertRaisesRegex(LiveOrderPreflightError, "invalid_signatureFeeLamports"):
            self.parse(payload)

    def test_missing_network_fees_remain_explicitly_missing(self):
        payload = self.payload()
        payload.pop("rentFeeLamports")
        parsed = self.parse(payload)
        self.assertIn("rentFeeLamports", parsed["missing_network_fees"])


class LiveBlockhashExpiryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_HTTP": "https://rpc-a.example",
            "SOLANA_PROVIDER_B_HTTP": "https://rpc-b.example",
            "PUMPPILOT_MIN_BLOCK_HEIGHT_REMAINING": "5",
        })
        self.env.start()
        self.addCleanup(self.env.stop)

    async def test_accepts_fresh_blockhash_only_when_both_providers_agree(self):
        with patch(
            "collector.live_order_preflight._get_block_height",
            new=AsyncMock(side_effect=[1000, 1001]),
        ):
            result = await check_dual_rpc_blockhash_expiry(object(), 1010)
        self.assertEqual(result["remaining_blocks"], 9)
        self.assertEqual(result["provider_delta"], 1)
        self.assertFalse(result["signing_permitted"])

    async def test_execution_can_pin_expiry_check_to_its_exact_rpc_pair(self):
        height = AsyncMock(side_effect=[1000, 1001])
        rpc_a = RpcEndpoint(url="https://execution-a.example", bearer="bearer-a")
        rpc_b = RpcEndpoint(url="https://execution-b.example", bearer="bearer-b")
        with patch("collector.live_order_preflight._get_block_height", new=height):
            await check_dual_rpc_blockhash_expiry(
                object(), 1010, rpc_a=rpc_a, rpc_b=rpc_b,
            )
        self.assertEqual(
            {(call.kwargs["url"], call.kwargs["bearer"])
             for call in height.await_args_list},
            {(rpc_a.url, rpc_a.bearer), (rpc_b.url, rpc_b.bearer)},
        )

    async def test_rejects_expired_blockhash(self):
        with patch(
            "collector.live_order_preflight._get_block_height",
            new=AsyncMock(side_effect=[1010, 1009]),
        ):
            with self.assertRaisesRegex(LiveOrderPreflightError, "order_blockhash_expired"):
                await check_dual_rpc_blockhash_expiry(object(), 1010)

    async def test_rejects_blockhash_inside_safety_margin(self):
        with patch(
            "collector.live_order_preflight._get_block_height",
            new=AsyncMock(side_effect=[1006, 1006]),
        ):
            with self.assertRaisesRegex(
                LiveOrderPreflightError, "order_blockhash_expiry_too_close"
            ):
                await check_dual_rpc_blockhash_expiry(object(), 1010)

    async def test_rejects_provider_disagreement(self):
        with patch(
            "collector.live_order_preflight._get_block_height",
            new=AsyncMock(side_effect=[1000, 1004]),
        ):
            with self.assertRaisesRegex(
                LiveOrderPreflightError, "block_height_provider_disagreement"
            ):
                await check_dual_rpc_blockhash_expiry(object(), 1010)

    async def test_rejects_duplicate_or_missing_rpc_providers(self):
        os.environ["SOLANA_PROVIDER_B_HTTP"] = "https://rpc-a.example"
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "independent_solana_rpc_providers_required"
        ):
            await check_dual_rpc_blockhash_expiry(object(), 1010)

    async def test_rejects_invalid_safety_margin(self):
        os.environ["PUMPPILOT_MIN_BLOCK_HEIGHT_REMAINING"] = "0"
        with self.assertRaisesRegex(
            LiveOrderPreflightError, "block_height_safety_margin_invalid"
        ):
            await check_dual_rpc_blockhash_expiry(object(), 1010)


if __name__ == "__main__":
    unittest.main()


class LiveOrderPreflightGateTests(LiveOrderPreflightParserTests):
    def test_slippage_band_above_50bps_rejected(self):
        payload = self.payload()
        payload["otherAmountThreshold"] = "980000000"  # 77 bps band
        with self.assertRaisesRegex(
                LiveOrderPreflightError, "order_slippage_band_above_50bps"):
            self.parse(payload)

    def test_entry_impact_gate_3pp(self):
        payload = self.payload()
        payload["priceImpact"] = 3.0
        self.parse(payload)
        payload["priceImpact"] = 3.01
        with self.assertRaisesRegex(
                LiveOrderPreflightError, "price_impact_above_gate"):
            self.parse(payload)

    def test_declared_priority_and_all_in_caps(self):
        payload = self.payload()
        payload["prioritizationFeeLamports"] = 1000
        parsed = parse_execution_order(
            payload,
            input_mint="So11111111111111111111111111111111111111112",
            output_mint=OUTPUT_MINT, amount=10_000_000, taker=TAKER,
            max_priority_fee_lamports=1000,
            max_all_in_fee_lamports=5000 + 1000 + 2039280)
        self.assertEqual(
            parsed["network_fees"]["prioritizationFeeLamports"], 1000)
        with self.assertRaisesRegex(
                LiveOrderPreflightError, "priority_fee_above_cap"):
            parse_execution_order(
                payload,
                input_mint="So11111111111111111111111111111111111111112",
                output_mint=OUTPUT_MINT, amount=10_000_000, taker=TAKER,
                max_priority_fee_lamports=999)
        with self.assertRaisesRegex(
                LiveOrderPreflightError, "all_in_fees_above_cap"):
            parse_execution_order(
                payload,
                input_mint="So11111111111111111111111111111111111111112",
                output_mint=OUTPUT_MINT, amount=10_000_000, taker=TAKER,
                max_all_in_fee_lamports=5000 + 1000 + 2039280 - 1)
