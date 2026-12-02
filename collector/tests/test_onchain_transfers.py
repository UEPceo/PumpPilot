from __future__ import annotations

import unittest

from collector.onchain_transfers import decode_direct_transfers, NATIVE_SOL, SYSTEM_PROGRAM

def b58encode(raw: bytes) -> str:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    zeroes = len(raw) - len(raw.lstrip(b"\\x00"))
    number = int.from_bytes(raw, "big")
    out = ""
    while number:
        number, rem = divmod(number, 58)
        out = alphabet[rem] + out
    return "1" * zeroes + out

class OnchainTransferTests(unittest.TestCase):
    def test_decodes_exact_system_sol_transfer(self):
        amount = 2_500_000_000
        data = (2).to_bytes(4, "little") + amount.to_bytes(8, "little")
        tx = {"transaction":{"message":{"accountKeys":["source-wallet","dest-wallet",SYSTEM_PROGRAM],
             "instructions":[{"programIdIndex":2,"accounts":[0,1],"data":b58encode(data)}]}},
             "meta":{"preTokenBalances":[],"postTokenBalances":[]}}
        rows = decode_direct_transfers(tx)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["amount_raw"], str(amount))
        self.assertEqual(rows[0]["asset_mint"], NATIVE_SOL)
        self.assertEqual(rows[0]["transfer_kind"], "system_sol")

    def test_ignores_system_create_account_and_malformed_data(self):
        create = (0).to_bytes(4, "little") + b"\x00" * 8
        tx = {"transaction":{"message":{"accountKeys":["a","b",SYSTEM_PROGRAM],
             "instructions":[{"programIdIndex":2,"accounts":[0,1],"data":b58encode(create)},
                             {"programIdIndex":2,"accounts":[0,1],"data":"invalid0"}]}},
             "meta":{}}
        self.assertEqual(decode_direct_transfers(tx), [])

    def test_decodes_checked_spl_transfer_using_owner_metadata(self):
        token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        mint = "Mint111111111111111111111111111111111111111"
        raw = bytes([12]) + (123456).to_bytes(8, "little") + bytes([6])
        tx = {
          "transaction":{"message":{"accountKeys":["source-ata","mint","dest-ata","authority",token_program],
            "instructions":[{"programIdIndex":4,"accounts":[0,1,2,3],"data":b58encode(raw)}]}},
          "meta":{"preTokenBalances":[
             {"accountIndex":0,"owner":"wallet-a","mint":mint,"uiTokenAmount":{"decimals":6}},
             {"accountIndex":2,"owner":"wallet-b","mint":mint,"uiTokenAmount":{"decimals":6}}],
             "postTokenBalances":[]}
        }
        rows = decode_direct_transfers(tx)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["source_wallet"], "wallet-a")
        self.assertEqual(rows[0]["destination_wallet"], "wallet-b")
        self.assertEqual(rows[0]["amount_raw"], "123456")
        self.assertEqual(rows[0]["decimals"], 6)

    def test_rejects_spl_transfer_without_explicit_owner_metadata(self):
        token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        raw = bytes([3]) + (10).to_bytes(8, "little")
        tx = {"transaction":{"message":{"accountKeys":["a","b",token_program],
             "instructions":[{"programIdIndex":2,"accounts":[0,1],"data":b58encode(raw)}]}},
             "meta":{"preTokenBalances":[],"postTokenBalances":[]}}
        self.assertEqual(decode_direct_transfers(tx), [])

if __name__ == "__main__":
    unittest.main()
