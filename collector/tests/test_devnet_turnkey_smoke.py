import base64
import os
import unittest
from unittest.mock import patch

from solders.hash import Hash
from solders.pubkey import Pubkey
from solders.message import to_bytes_versioned

from collector.devnet_turnkey_smoke import (
    DEVNET_GENESIS_HASH,
    DevnetSmokeError,
    _build_unsigned_memo_transaction,
    _decode_signed_transaction,
    _validate_transaction_result,
)


class DevnetTurnkeySmokeTests(unittest.TestCase):
    def setUp(self):
        self.wallet = "11111111111111111111111111111111"
        self.blockhash = str(Hash.default())

    def test_builds_bounded_memo_transaction_for_bound_wallet(self):
        unsigned, encoded = _build_unsigned_memo_transaction(self.wallet, self.blockhash)
        self.assertTrue(encoded)
        self.assertEqual(len(unsigned.signatures), 1)
        self.assertEqual(unsigned.message.account_keys[0], Pubkey.from_string(self.wallet))

    def test_fee_rpc_message_uses_versioned_wire_encoding(self):
        unsigned, _ = _build_unsigned_memo_transaction(self.wallet, self.blockhash)
        encoded_message = base64.b64encode(to_bytes_versioned(unsigned.message)).decode("ascii")
        decoded = base64.b64decode(encoded_message, validate=True)
        self.assertEqual(decoded, to_bytes_versioned(unsigned.message))
        self.assertEqual(decoded[0] & 0x80, 0x80)

    def test_signed_transaction_must_preserve_exact_message_and_signature(self):
        unsigned, _ = _build_unsigned_memo_transaction(self.wallet, self.blockhash)
        fake = {
            "signed_transaction": "not-base64",
            "signature": "invalid",
            "cluster": "devnet",
            "broadcasted": False,
        }
        with self.assertRaisesRegex(DevnetSmokeError, "turnkey_signed_transaction_invalid"):
            _decode_signed_transaction(fake, unsigned, self.wallet)

    def test_reconciles_exact_fee_and_payer_delta(self):
        info = {
            "meta": {"err": None, "fee": 5000, "preBalances": [10000, 1], "postBalances": [5000, 1]},
            "transaction": {"signatures": ["signature"], "message": {"accountKeys": [self.wallet, "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"]}},
        }
        self.assertEqual(_validate_transaction_result(info, 5000, "signature", self.wallet), 5000)

    def test_rejects_fee_or_balance_mismatch(self):
        info = {
            "meta": {"err": None, "fee": 5000, "preBalances": [10000, 1], "postBalances": [1000, 1]},
            "transaction": {"signatures": ["signature"], "message": {"accountKeys": [self.wallet, "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"]}},
        }
        with self.assertRaisesRegex(DevnetSmokeError, "devnet_payer_balance_delta_mismatch"):
            _validate_transaction_result(info, 5000, "signature", self.wallet)

    def test_rejects_non_devnet_or_unapproved_signing_before_rpc(self):
        from collector.devnet_turnkey_smoke import run_turnkey_devnet_smoke
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
        }, clear=False):
            import asyncio
            with self.assertRaisesRegex(DevnetSmokeError, "devnet_signing_not_approved"):
                asyncio.run(run_turnkey_devnet_smoke("account", self.wallet))


if __name__ == "__main__":
    unittest.main()
