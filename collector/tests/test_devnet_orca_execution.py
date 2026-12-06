import base64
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

from collector.devnet_orca_execution import (
    DevnetOrcaExecutionError,
    _rpc,
    verify_signed_transaction_pair,
    reconcile_dual_finalized_swaps,
    reconcile_finalized_swap,
)


WALLET = "Wallet111111111111111111111111111111111111"
WSOL = "So11111111111111111111111111111111111111112"
TOKEN = "TokenMint111111111111111111111111111111111"


def _tx(meta, signature="signature-1", slot=123):
    return {
        "slot": slot,
        "transaction": {
            "signatures": [signature],
            "message": {"accountKeys": [WALLET]},
        },
        "meta": meta,
    }


class DevnetOrcaSignedTransactionTests(unittest.TestCase):
    def _signed_pair(self, memo_data=b"devnet-orca-test"):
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
        _unsigned2, signed2, _wallet2 = self._signed_pair(b"changed")
        with self.assertRaisesRegex(DevnetOrcaExecutionError, "signed_message_changed"):
            verify_signed_transaction_pair(unsigned, signed2, wallet)


class DevnetOrcaReconciliationTests(unittest.TestCase):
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
        with self.assertRaisesRegex(DevnetOrcaExecutionError, "exact_token_input_delta_mismatch"):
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
        with self.assertRaisesRegex(DevnetOrcaExecutionError, "provider_metadata_disagreement"):
            reconcile_dual_finalized_swaps(
                tx_a, tx_b, expected_signature="signature-1", expected_wallet=WALLET,
                input_mint=WSOL, output_mint=TOKEN,
                input_amount_raw="1000000", minimum_output_raw="900000",
            )



class _FakeRpcResponse:
    status = 200

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    async def json(self, content_type=None):
        return {"jsonrpc": "2.0", "id": 1, "result": "devnet-genesis"}


class _FakeRpcSession:
    def __init__(self):
        self.headers = None
        self.url = None

    def post(self, url, *, json, headers):
        self.url = url
        self.headers = headers
        return _FakeRpcResponse()


class DevnetOrcaRpcAuthenticationTests(unittest.IsolatedAsyncioTestCase):
    async def test_tatum_devnet_rpc_uses_x_api_key_header(self):
        session = _FakeRpcSession()
        with patch.dict(os.environ, {"TATUM_API_KEY": "test-key"}):
            result = await _rpc(
                session, "https://solana-devnet.gateway.tatum.io",
                "getGenesisHash", [],
            )
        self.assertEqual(result, "devnet-genesis")
        self.assertEqual(session.headers, {"x-api-key": "test-key"})

    async def test_tatum_devnet_rpc_fails_closed_without_api_key(self):
        session = _FakeRpcSession()
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(DevnetOrcaExecutionError, "tatum_devnet_rpc_api_key_missing"):
                await _rpc(
                    session, "https://solana-devnet.gateway.tatum.io",
                    "getGenesisHash", [],
                )

    async def test_non_tatum_devnet_rpc_does_not_receive_tatum_key(self):
        session = _FakeRpcSession()
        with patch.dict(os.environ, {"TATUM_API_KEY": "test-key"}):
            await _rpc(
                session, "https://api.devnet.solana.com",
                "getGenesisHash", [],
            )
        self.assertEqual(session.headers, {})


if __name__ == "__main__":
    unittest.main()
