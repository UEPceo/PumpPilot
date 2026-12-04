import unittest

from solders.pubkey import Pubkey

from collector.pump_account_decoders import (
    AccountDecodeError, PUMP_FEE_CONFIG_DISC, PUMP_GLOBAL_DISC, PUMP_FEES_PROGRAM_ID,
    PUMPSWAP_GLOBAL_CONFIG_DISC, PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID, calculate_transfer_fee, decode_pump_fee_config,
    decode_pump_global_fees, decode_pumpswap_global_config,
    decode_token2022_transfer_fee_config,
)


def pk(byte):
    return bytes([byte]) * 32


def u(value, size=8):
    return value.to_bytes(size, "little")


class PumpAccountDecoderTests(unittest.TestCase):
    def test_fee_config_decodes_flat_and_dynamic_tiers(self):
        fees = u(20) + u(30) + u(40)
        data = (PUMP_FEE_CONFIG_DISC + b"\x01" + pk(7) + fees
                + u(2, 4) + u(0, 16) + fees + u(1000, 16) + fees
                + u(0, 4) + fees)
        result = decode_pump_fee_config(data, actual_owner=PUMP_FEES_PROGRAM_ID)
        self.assertEqual(result.flat_fees.protocol_fee_bps, 30)
        self.assertEqual([x.market_cap_lamports_threshold for x in result.fee_tiers], [0, 1000])
        self.assertEqual(result.exotic_flat_fees.creator_fee_bps, 40)

    def test_fee_config_accepts_zero_reserved_capacity_but_rejects_nonzero_tail(self):
        fees = u(20) + u(30) + u(40)
        encoded = (PUMP_FEE_CONFIG_DISC + b"\\x01" + pk(7) + fees
                   + u(0, 4) + u(0, 4) + fees)
        padded = encoded + bytes(256)
        result = decode_pump_fee_config(padded, actual_owner=PUMP_FEES_PROGRAM_ID)
        self.assertEqual(result.flat_fees.protocol_fee_bps, 30)
        with self.assertRaisesRegex(AccountDecodeError, "nonzero_trailing_bytes"):
            decode_pump_fee_config(encoded + b"\\x01", actual_owner=PUMP_FEES_PROGRAM_ID)

    def test_fee_config_owner_discriminator_bounds_and_order_fail_closed(self):
        valid = PUMP_FEE_CONFIG_DISC + b"\x01" + pk(7) + u(1) * 3 + u(0, 4) + u(0, 4) + u(1) * 3
        with self.assertRaisesRegex(AccountDecodeError, "owner_mismatch"):
            decode_pump_fee_config(valid, actual_owner="wrong")
        with self.assertRaisesRegex(AccountDecodeError, "discriminator"):
            decode_pump_fee_config(b"0" * len(valid), actual_owner=PUMP_FEES_PROGRAM_ID)
        malformed = (PUMP_FEE_CONFIG_DISC + b"\x01" + pk(7) + u(1) * 3
                     + u(65, 4) + bytes(40 * 65 + 4 + 24))
        with self.assertRaisesRegex(AccountDecodeError, "exceeds_limit"):
            decode_pump_fee_config(malformed, actual_owner="x", expected_owner="x")

    def test_pump_global_fee_offsets_and_owner(self):
        body = bytearray(1104)
        body[:8] = PUMP_GLOBAL_DISC
        body[105:113] = u(125)
        body[145] = 1
        body[146:154] = u(1_000_000)
        body[154:162] = u(75)
        body[1096:1104] = u(25)
        result = decode_pump_global_fees(bytes(body), actual_owner=PUMP_PROGRAM_ID)
        self.assertEqual(result.fee_basis_points, 125)
        self.assertEqual(result.creator_fee_basis_points, 75)
        self.assertEqual(result.block0_tax_bps, 25)
        self.assertTrue(result.enable_migrate)

    def test_pumpswap_global_fee_fields_and_ranges(self):
        body = bytearray(907)
        body[:8] = PUMPSWAP_GLOBAL_CONFIG_DISC
        body[40:48] = u(20)
        body[48:56] = u(5)
        body[313:321] = u(30)
        body[899:907] = u(0)
        result = decode_pumpswap_global_config(bytes(body), actual_owner=PUMPSWAP_PROGRAM_ID)
        self.assertEqual((result.lp_fee_basis_points, result.protocol_fee_basis_points,
                          result.coin_creator_fee_basis_points), (20, 5, 30))

    def test_token2022_transfer_fee_epoch_selection_and_rounding(self):
        data = bytearray(166 + 4 + 108)
        data[165] = 1
        data[166:168] = u(1, 2)
        data[168:170] = u(108, 2)
        # 64 authority bytes + withheld amount, then older and newer fee structs.
        data[166 + 4 + 72:166 + 4 + 90] = u(10) + u(100) + u(100, 2)
        data[166 + 4 + 90:166 + 4 + 108] = u(20) + u(50) + u(250, 2)
        cfg = decode_token2022_transfer_fee_config(bytes(data), actual_owner=TOKEN_2022_PROGRAM_ID)
        self.assertEqual(cfg.for_epoch(15).basis_points, 100)
        self.assertEqual(cfg.for_epoch(20).basis_points, 250)
        self.assertEqual(calculate_transfer_fee(101, cfg.for_epoch(15)), 2)
        self.assertEqual(calculate_transfer_fee(10_000, cfg.for_epoch(20)), 50)

    def test_token2022_missing_or_malformed_extension_fails_closed(self):
        missing = bytearray(166)
        missing[165] = 1
        with self.assertRaisesRegex(AccountDecodeError, "missing"):
            decode_token2022_transfer_fee_config(bytes(missing), actual_owner=TOKEN_2022_PROGRAM_ID)
        malformed = bytearray(166 + 4 + 10)
        malformed[165] = 1
        malformed[166:168] = u(1, 2)
        malformed[168:170] = u(108, 2)
        with self.assertRaisesRegex(AccountDecodeError, "length_invalid"):
            decode_token2022_transfer_fee_config(bytes(malformed), actual_owner=TOKEN_2022_PROGRAM_ID)


if __name__ == "__main__":
    unittest.main()
