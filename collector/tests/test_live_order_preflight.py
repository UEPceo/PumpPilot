import base64
import os
import unittest
from unittest.mock import AsyncMock, patch

from solders.hash import Hash
from solders.instruction import AccountMeta, CompiledInstruction, Instruction
from solders.message import MessageAddressTableLookup, MessageHeader, MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.live_order_preflight import (
    LiveOrderPreflightError, check_dual_rpc_blockhash_expiry, parse_execution_order,
)
from collector.live_jupiter_transaction_guard import JupiterTransactionGuardError, validate_jupiter_unsigned_transaction

MEMO_PROGRAM = Pubkey.from_string("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr")
TAKER = str(Pubkey.new_unique())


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


class LiveOrderPreflightParserTests(unittest.TestCase):
    def setUp(self):
        self.allowlist = patch.dict(os.environ, {
            "PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS": str(MEMO_PROGRAM),
        })
        self.allowlist.start()
        self.addCleanup(self.allowlist.stop)

    def payload(self):
        return {
            "inputMint": "So11111111111111111111111111111111111111112",
            "outputMint": "TokenMint1111111111111111111111111111111111",
            "taker": TAKER,
            "inAmount": "10000000",
            "outAmount": "987654321",
            "otherAmountThreshold": "980000000",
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
            "routePlan": [{"swapInfo": {"label": "PumpSwap"}}],
        }

    def parse(self, payload):
        return parse_execution_order(
            payload,
            input_mint="So11111111111111111111111111111111111111112",
            output_mint="TokenMint1111111111111111111111111111111111",
            amount=10_000_000,
            taker=TAKER,
        )

    def test_accepts_exact_size_unsigned_order_and_keeps_transaction_out_of_report(self):
        parsed = self.parse(self.payload())
        self.assertEqual(parsed["in_amount"], 10_000_000)
        self.assertEqual(parsed["out_amount"], 987654321)
        self.assertEqual(parsed["min_out_amount"], 980000000)
        self.assertEqual(parsed["transaction_version"], 0)
        self.assertEqual(parsed["network_fees"]["prioritizationFeeLamports"], 0)
        self.assertEqual(parsed["missing_network_fees"], [])
        self.assertEqual(parsed["route_labels"], ["PumpSwap"])
        self.assertTrue(parsed["transaction_bytes"])
        self.assertTrue(parsed["transaction_integrity"]["unsigned"])
        self.assertFalse(parsed["transaction_integrity"]["signing_permitted"])

    def test_transaction_guard_reports_allowlisted_program_identity(self):
        raw = base64.b64decode(_unsigned_jupiter_transaction())
        report = validate_jupiter_unsigned_transaction(
            raw, expected_taker=TAKER, allowed_program_ids={str(MEMO_PROGRAM)},
        )
        self.assertEqual(report["invoked_program_ids"], [str(MEMO_PROGRAM)])
        self.assertTrue(report["program_allowlist_enforced"])

    def test_transaction_guard_rejects_unlisted_program(self):
        raw = base64.b64decode(_unsigned_jupiter_transaction(program=Pubkey.new_unique()))
        with self.assertRaisesRegex(
            JupiterTransactionGuardError, "jupiter_instruction_program_not_allowlisted"
        ):
            validate_jupiter_unsigned_transaction(
                raw, expected_taker=TAKER, allowed_program_ids={str(MEMO_PROGRAM)},
            )

    def test_order_preflight_requires_explicit_program_allowlist(self):
        os.environ.pop("PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS", None)
        with self.assertRaisesRegex(LiveOrderPreflightError, "jupiter_program_allowlist_missing"):
            self.parse(self.payload())

    def test_transaction_guard_accepts_only_resolved_lookup_table_accounts(self):
        payer = Pubkey.from_string(TAKER)
        table_key = Pubkey.new_unique()
        loaded_account = Pubkey.new_unique()
        message = MessageV0(
            MessageHeader(1, 0, 0),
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
