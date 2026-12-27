"""Batch 51: Token-2022 localnet policy — allowlist, fee schedule, accounts."""
import unittest

from collector.pump_account_decoders import calculate_transfer_fee
from collector.token2022_localnet_policy import (
    TOKEN_2022_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    evaluate_account_extensions,
    evaluate_mint_localnet_policy,
    expected_transfer_fee,
)

ZERO32 = bytes(32)


def classic_mint(decimals=6):
    raw = bytearray(82)
    raw[44] = decimals
    raw[45] = 1
    return bytes(raw)


def fee_config_payload(older_bps=0, older_max=0, newer_bps=0, newer_max=0,
                       older_epoch=0, newer_epoch=0):
    payload = bytearray(108)
    payload[72:80] = older_epoch.to_bytes(8, "little")
    payload[80:88] = older_max.to_bytes(8, "little")
    payload[88:90] = older_bps.to_bytes(2, "little")
    payload[90:98] = newer_epoch.to_bytes(8, "little")
    payload[98:106] = newer_max.to_bytes(8, "little")
    payload[106:108] = newer_bps.to_bytes(2, "little")
    return bytes(payload)


def token2022_mint(extensions=(), decimals=6):
    raw = bytearray(classic_mint(decimals))
    raw.extend(bytes(165 - 82))
    raw.append(1)  # account type: mint
    for extension_type, payload in extensions:
        raw.extend(extension_type.to_bytes(2, "little"))
        raw.extend(len(payload).to_bytes(2, "little"))
        raw.extend(payload)
    return bytes(raw)


class MintPolicyTests(unittest.TestCase):
    def test_classic_spl_supported(self):
        policy = evaluate_mint_localnet_policy(TOKEN_PROGRAM_ID, classic_mint())
        self.assertTrue(policy.supported)
        self.assertIsNone(policy.transfer_fee_config)
        self.assertIsNone(policy.fee_for_epoch(900))

    def test_classic_spl_bad_layout_rejected(self):
        policy = evaluate_mint_localnet_policy(TOKEN_PROGRAM_ID, b"\x00" * 10)
        self.assertFalse(policy.supported)

    def test_token2022_no_extensions_supported(self):
        policy = evaluate_mint_localnet_policy(TOKEN_2022_PROGRAM_ID, classic_mint())
        self.assertTrue(policy.supported)
        self.assertEqual(policy.reason, "token2022_no_extensions")

    def test_token2022_zero_fee_config_supported(self):
        raw = token2022_mint([(1, fee_config_payload())])
        policy = evaluate_mint_localnet_policy(TOKEN_2022_PROGRAM_ID, raw)
        self.assertTrue(policy.supported)
        fee = policy.fee_for_epoch(0)
        self.assertEqual(expected_transfer_fee(fee, 1_000_000), 0)

    def test_token2022_fee_config_supported_and_epoch_selected(self):
        raw = token2022_mint([(1, fee_config_payload(
            older_bps=100, older_max=50_000, newer_bps=200, newer_max=90_000,
            newer_epoch=500))])
        policy = evaluate_mint_localnet_policy(TOKEN_2022_PROGRAM_ID, raw)
        self.assertTrue(policy.supported)
        # Local fork epochs start low: the older schedule applies.
        older = policy.fee_for_epoch(3)
        self.assertEqual(older.basis_points, 100)
        self.assertEqual(expected_transfer_fee(older, 1_000_000), 10_000)
        self.assertEqual(expected_transfer_fee(older, 10_000_000), 50_000)  # capped
        newer = policy.fee_for_epoch(500)
        self.assertEqual(newer.basis_points, 200)
        self.assertEqual(
            expected_transfer_fee(newer, 1_000_000),
            calculate_transfer_fee(1_000_000, newer))

    def test_inert_extensions_supported(self):
        raw = token2022_mint([
            (3, bytes(32)),          # MintCloseAuthority
            (18, bytes(32) + bytes(32)),  # MetadataPointer
            (19, b"\x00" * 32),      # TokenMetadata (payload shape inert here)
        ])
        policy = evaluate_mint_localnet_policy(TOKEN_2022_PROGRAM_ID, raw)
        self.assertTrue(policy.supported, policy.reason)

    def test_default_account_state_initialized_supported_frozen_rejected(self):
        ok = evaluate_mint_localnet_policy(
            TOKEN_2022_PROGRAM_ID, token2022_mint([(6, bytes([1]))]))
        self.assertTrue(ok.supported)
        frozen = evaluate_mint_localnet_policy(
            TOKEN_2022_PROGRAM_ID, token2022_mint([(6, bytes([2]))]))
        self.assertFalse(frozen.supported)
        self.assertIn("not_initialized", frozen.reason)

    def test_permanent_delegate_zero_supported_set_rejected(self):
        ok = evaluate_mint_localnet_policy(
            TOKEN_2022_PROGRAM_ID, token2022_mint([(12, ZERO32)]))
        self.assertTrue(ok.supported)
        bad = evaluate_mint_localnet_policy(
            TOKEN_2022_PROGRAM_ID, token2022_mint([(12, bytes([7]) * 32)]))
        self.assertFalse(bad.supported)
        self.assertIn("permanent_delegate_present", bad.reason)

    def test_transfer_hook_zero_supported_set_rejected(self):
        ok = evaluate_mint_localnet_policy(
            TOKEN_2022_PROGRAM_ID, token2022_mint([(14, ZERO32 + ZERO32)]))
        self.assertTrue(ok.supported)
        bad = evaluate_mint_localnet_policy(
            TOKEN_2022_PROGRAM_ID,
            token2022_mint([(14, ZERO32 + bytes([9]) * 32)]))
        self.assertFalse(bad.supported)
        self.assertIn("transfer_hook_present", bad.reason)

    def test_always_rejected_extensions(self):
        for extension_type, payload in (
            (9, b""),                # NonTransferable
            (10, bytes(32) + bytes(8) + bytes(2)),  # InterestBearingConfig
            (4, bytes(32) + bytes(1)),              # ConfidentialTransferMint
            (16, bytes(32) + bytes(32)),            # ConfidentialTransferFeeConfig
            (99, bytes(4)),                         # unknown type
        ):
            policy = evaluate_mint_localnet_policy(
                TOKEN_2022_PROGRAM_ID, token2022_mint([(extension_type, payload)]))
            self.assertFalse(policy.supported, (extension_type, policy.reason))

    def test_malformed_tlv_rejected(self):
        raw = bytearray(token2022_mint([(3, bytes(32))]))
        raw.extend(b"\x01\x00")  # truncated header tail (non-zero)
        policy = evaluate_mint_localnet_policy(TOKEN_2022_PROGRAM_ID, bytes(raw))
        self.assertFalse(policy.supported)
        dup = token2022_mint([(3, bytes(32)), (3, bytes(32))])
        self.assertFalse(
            evaluate_mint_localnet_policy(TOKEN_2022_PROGRAM_ID, dup).supported)

    def test_unknown_program_rejected(self):
        policy = evaluate_mint_localnet_policy("SomeOtherProgram", classic_mint())
        self.assertFalse(policy.supported)


class AccountExtensionPolicyTests(unittest.TestCase):
    def test_no_extensions(self):
        self.assertEqual(evaluate_account_extensions(None), (True, "no_extensions", 0))
        self.assertEqual(evaluate_account_extensions([]), (True, "allowlisted_extensions", 0))

    def test_immutable_owner_and_withheld(self):
        supported, _reason, withheld = evaluate_account_extensions([
            {"extension": "immutableOwner", "state": {}},
            {"extension": "transferFeeAmount", "state": {"withheldAmount": "12345"}},
        ])
        self.assertTrue(supported)
        self.assertEqual(withheld, 12345)

    def test_blocking_extensions_rejected(self):
        for extensions in (
            [{"extension": "nonTransferableAccount", "state": {}}],
            [{"extension": "transferHookAccount", "state": {"transferring": False}}],
            [{"extension": "confidentialTransferAccount", "state": {}}],
            [{"extension": "memoTransfer", "state": {"requireIncomingTransferMemos": True}}],
            [{"extension": "cpiGuard", "state": {"lockCpi": True}}],
            [{"extension": "somethingNew", "state": {}}],
        ):
            supported, _reason, _w = evaluate_account_extensions(extensions)
            self.assertFalse(supported, extensions)

    def test_inert_memo_and_cpi_states_allowed(self):
        supported, _r, _w = evaluate_account_extensions([
            {"extension": "memoTransfer", "state": {"requireIncomingTransferMemos": False}},
            {"extension": "cpiGuard", "state": {"lockCpi": False}},
        ])
        self.assertTrue(supported)

    def test_withheld_numeric_shape_accepted(self):
        # Agave 4.4.2's jsonParsed renders withheldAmount as a JSON
        # number, not a string (measured on the local validator with a
        # fabricated fee-mint curve vault, batch 54 synthetic lab).
        supported, _reason, withheld = evaluate_account_extensions([
            {"extension": "immutableOwner"},
            {"extension": "transferFeeAmount", "state": {"withheldAmount": 6789}},
        ])
        self.assertTrue(supported)
        self.assertEqual(withheld, 6789)

    def test_withheld_malformed_rejected(self):
        for bad in ("abc", "-5", -5, 1.5, True, None):
            supported, _r, _w = evaluate_account_extensions([
                {"extension": "transferFeeAmount", "state": {"withheldAmount": bad}},
            ])
            self.assertFalse(supported, bad)


if __name__ == "__main__":
    unittest.main()
