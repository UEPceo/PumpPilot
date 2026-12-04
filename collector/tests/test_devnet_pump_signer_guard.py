import unittest

from collector.devnet_pump_signer_guard import (
    PumpDevnetGuardError, SWAPS, validate_pump_swap_data,
)


class PumpDevnetSignerGuardTests(unittest.TestCase):
    def test_pump_and_pumpswap_data_binds_exact_amount_and_limit(self):
        for venue, leg, tail in (
            ("pump", "buy", b"\x00"),
            ("pump", "sell", b""),
            ("pumpswap", "buy", b""),
            ("pumpswap", "sell", b""),
        ):
            with self.subTest(venue=venue, leg=leg):
                data = (
                    SWAPS[(venue, leg)]
                    + (123_456).to_bytes(8, "little")
                    + (789_012).to_bytes(8, "little")
                    + tail
                )
                result = validate_pump_swap_data(
                    data, venue=venue, leg=leg,
                    expected_amount=123_456, expected_limit_amount=789_012,
                )
                self.assertEqual(result, {
                    "venue": venue, "leg": leg,
                    "amount": 123_456, "limit_amount": 789_012,
                })

    def test_rejects_wrong_discriminator_and_amounts(self):
        data = SWAPS[("pump", "sell")] + (123).to_bytes(8, "little") + (456).to_bytes(8, "little") + b"\x00"
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_swap_instruction_discriminator_mismatch"):
            validate_pump_swap_data(
                data, venue="pump", leg="buy",
                expected_amount=123, expected_limit_amount=456,
            )
        buy_data = SWAPS[("pump", "buy")] + (123).to_bytes(8, "little") + (456).to_bytes(8, "little") + b"\\x00"
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_swap_amount_or_limit_mismatch"):
            validate_pump_swap_data(
                buy_data, venue="pump", leg="buy",
                expected_amount=124, expected_limit_amount=456,
            )

    def test_partial_fill_flag_and_exact_data_length_are_checked(self):
        data = SWAPS[("pump", "buy")] + (123).to_bytes(8, "little") + (456).to_bytes(8, "little") + b"\x02"
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_partial_fill_flag_invalid"):
            validate_pump_swap_data(
                data, venue="pump", leg="buy",
                expected_amount=123, expected_limit_amount=456,
            )
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_swap_instruction_data_length_invalid"):
            validate_pump_swap_data(
                data[:-1], venue="pump", leg="buy",
                expected_amount=123, expected_limit_amount=456,
            )

    def test_rejects_unknown_venue_and_zero_amount(self):
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_swap_venue_or_leg_invalid"):
            validate_pump_swap_data(b"", venue="orca", leg="buy", expected_amount=1, expected_limit_amount=1)
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_expected_amount_invalid"):
            validate_pump_swap_data(
                SWAPS[("pumpswap", "buy")] + b"\x00" * 16,
                venue="pumpswap", leg="buy",
                expected_amount=0, expected_limit_amount=1,
            )


if __name__ == "__main__":
    unittest.main()
