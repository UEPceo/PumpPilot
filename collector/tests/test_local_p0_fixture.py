from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from solders.pubkey import Pubkey

from collector.local_pump_roundtrip import (
    PUMP_BONDING_CURVE_V3_ACCOUNT_SIZE,
    PUMP_USER_VOLUME_ACCOUNT_SIZE,
    PUMPSWAP_POOL_ACCOUNT_SIZE,
    PUMPSWAP_USER_VOLUME_ACCOUNT_SIZE,
    fetch_strategy_input_envelope,
)
from collector.local_validator_paper import LocalValidatorError
from collector.localnet_pump_fixture import _load_manifest
from collector.pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID,
    BUYBACK_FEE_RECIPIENT_WALLETS,
    PUMP_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    SYSTEM_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    WSOL_MINT,
)


def ata(owner: Pubkey, mint: Pubkey, token_program: Pubkey = TOKEN_PROGRAM_ID) -> str:
    return str(Pubkey.find_program_address(
        [bytes(owner), bytes(token_program), bytes(mint)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0])


class LocalP0FixtureTests(unittest.TestCase):
    def _manifest(self, venue: str, accounts: dict[str, str]) -> Path:
        temporary = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False)
        with temporary:
            json.dump({
                "venue": venue,
                "buyback_fee_recipient_wallet": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
                "accounts": accounts,
            }, temporary)
        self.addCleanup(Path(temporary.name).unlink, missing_ok=True)
        return Path(temporary.name)

    def test_pumpswap_manifest_derives_pool_vaults_fee_config_and_buyback_ata(self):
        pool, mint = Pubkey.new_unique(), Pubkey.new_unique()
        venue, accounts, clone_accounts = _load_manifest(self._manifest("pumpswap", {
            "pool": str(pool),
            "base_mint": str(mint),
            "quote_mint": str(WSOL_MINT),
        }))
        wallet = BUYBACK_FEE_RECIPIENT_WALLETS[0]
        self.assertEqual(venue, "pumpswap")
        self.assertEqual(accounts["pool_base_token_account"], ata(pool, mint))
        self.assertEqual(accounts["pool_quote_token_account"], ata(pool, WSOL_MINT))
        self.assertEqual(accounts["buyback_fee_recipient"], ata(wallet, WSOL_MINT))
        self.assertEqual(accounts["program"], str(PUMPSWAP_PROGRAM_ID))
        self.assertIn(accounts["global_config"], clone_accounts)
        self.assertIn(accounts["fee_config"], clone_accounts)
        self.assertNotIn(accounts["buyback_fee_recipient"], clone_accounts)

    def test_pump_v3_manifest_derives_curve_and_keeps_unused_sol_quote_ata_uncloned(self):
        mint = Pubkey.new_unique()
        venue, accounts, clone_accounts = _load_manifest(self._manifest("pump", {
            "base_mint": str(mint),
            "quote_mint": str(WSOL_MINT),
        }))
        self.assertEqual(venue, "pump")
        self.assertEqual(accounts["program"], str(PUMP_PROGRAM_ID))
        self.assertEqual(accounts["buyback_fee_recipient"], str(BUYBACK_FEE_RECIPIENT_WALLETS[0]))
        self.assertEqual(accounts["system_program"], str(SYSTEM_PROGRAM_ID))
        self.assertNotIn(accounts["associated_quote_bonding_curve"], clone_accounts)
        self.assertIn(accounts["associated_base_bonding_curve"], clone_accounts)
        self.assertIn(accounts["buyback_fee_recipient"], clone_accounts)

    def test_pinned_official_idl_account_sizes_match_rent_reconciliation(self):
        layouts_path = Path(__file__).parents[1] / "idl" / "p0_account_layouts.json"
        layouts = json.loads(layouts_path.read_text(encoding="utf-8"))
        self.assertEqual(PUMP_USER_VOLUME_ACCOUNT_SIZE, layouts["pump"]["UserVolumeAccumulator"]["size"])
        self.assertEqual(PUMP_BONDING_CURVE_V3_ACCOUNT_SIZE, layouts["pump"]["BondingCurve"]["size"])
        self.assertEqual(PUMPSWAP_USER_VOLUME_ACCOUNT_SIZE, layouts["pumpswap"]["UserVolumeAccumulator"]["size"])
        self.assertEqual(PUMPSWAP_POOL_ACCOUNT_SIZE, layouts["pumpswap"]["Pool"]["size"])

    def test_strategy_input_fetch_fails_closed_without_internal_hmac_secret(self):
        with self.assertRaisesRegex(LocalValidatorError, "internal_paper_secret_missing"):
            asyncio.run(fetch_strategy_input_envelope(
                str(Pubkey.new_unique()), api_base_url="http://127.0.0.1:1", internal_secret="x",
            ))


if __name__ == "__main__":
    unittest.main()
