import unittest

from collector.devnet_orca_execution import (
    DevnetOrcaExecutionError,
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


if __name__ == "__main__":
    unittest.main()
