from __future__ import annotations

import pytest

from collector.devnet_pump_signer_guard import (
    PumpDevnetGuardError,
    SWAPS,
    validate_pump_swap_data,
)


@pytest.mark.parametrize(
    ("venue", "leg", "tail"),
    [
        ("pump", "buy", b"\x00"),
        ("pump", "sell", b"\x01"),
        ("pumpswap", "buy", b""),
        ("pumpswap", "sell", b""),
    ],
)
def test_pump_and_pumpswap_swap_data_binds_exact_amount_and_limit(venue, leg, tail):
    data = (
        SWAPS[(venue, leg)]
        + (123_456).to_bytes(8, "little")
        + (789_012).to_bytes(8, "little")
        + tail
    )
    result = validate_pump_swap_data(
        data,
        venue=venue,
        leg=leg,
        expected_amount=123_456,
        expected_limit_amount=789_012,
    )
    assert result == {
        "venue": venue,
        "leg": leg,
        "amount": 123_456,
        "limit_amount": 789_012,
    }


def test_pump_swap_data_rejects_wrong_discriminator_and_amounts():
    data = SWAPS[("pump", "buy")] + (123).to_bytes(8, "little") + (456).to_bytes(8, "little") + b"\x00"
    with pytest.raises(PumpDevnetGuardError, match="pump_swap_instruction_discriminator_mismatch"):
        validate_pump_swap_data(
            data, venue="pump", leg="sell",
            expected_amount=123, expected_limit_amount=456,
        )
    with pytest.raises(PumpDevnetGuardError, match="pump_swap_amount_or_limit_mismatch"):
        validate_pump_swap_data(
            data, venue="pump", leg="buy",
            expected_amount=124, expected_limit_amount=456,
        )


def test_pump_v3_partial_fill_flag_and_exact_data_length_are_checked():
    data = SWAPS[("pump", "buy")] + (123).to_bytes(8, "little") + (456).to_bytes(8, "little") + b"\x02"
    with pytest.raises(PumpDevnetGuardError, match="pump_partial_fill_flag_invalid"):
        validate_pump_swap_data(
            data, venue="pump", leg="buy",
            expected_amount=123, expected_limit_amount=456,
        )
    with pytest.raises(PumpDevnetGuardError, match="pump_swap_instruction_data_length_invalid"):
        validate_pump_swap_data(
            data[:-1], venue="pump", leg="buy",
            expected_amount=123, expected_limit_amount=456,
        )


def test_pump_swap_rejects_unknown_venue_and_zero_amount():
    with pytest.raises(PumpDevnetGuardError, match="pump_swap_venue_or_leg_invalid"):
        validate_pump_swap_data(b"", venue="orca", leg="buy", expected_amount=1, expected_limit_amount=1)
    with pytest.raises(PumpDevnetGuardError, match="pump_expected_amount_invalid"):
        validate_pump_swap_data(
            SWAPS[("pumpswap", "buy")] + b"\x00" * 16,
            venue="pumpswap", leg="buy",
            expected_amount=0, expected_limit_amount=1,
        )
