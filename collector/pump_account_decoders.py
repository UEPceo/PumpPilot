"""Strict, fail-closed decoders for Pump/PumpSwap fee account evidence.

Account owners are supplied by the caller from the pinned deployment manifest; this
module intentionally does not guess the Pump Fees program id. These decoders only
produce account evidence. They do not make a quote executable.
"""
from __future__ import annotations

from dataclasses import dataclass

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
PUMP_FEES_PROGRAM_ID = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ"
PUMP_GLOBAL_DISC = bytes((167, 232, 232, 177, 200, 108, 114, 127))
PUMP_FEE_CONFIG_DISC = bytes((143, 52, 146, 187, 219, 123, 76, 155))
PUMPSWAP_GLOBAL_CONFIG_DISC = bytes((149, 8, 156, 202, 160, 252, 176, 217))
PUMPSWAP_POOL_DISC = bytes((241, 154, 109, 4, 17, 177, 109, 188))
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


class AccountDecodeError(ValueError):
    pass


@dataclass(frozen=True)
class DecodedFees:
    lp_fee_bps: int
    protocol_fee_bps: int
    creator_fee_bps: int


@dataclass(frozen=True)
class DecodedFeeTier:
    market_cap_lamports_threshold: int
    fees: DecodedFees


@dataclass(frozen=True)
class PumpFeeConfig:
    bump: int
    admin: str
    flat_fees: DecodedFees
    fee_tiers: tuple[DecodedFeeTier, ...]
    stable_fee_tiers: tuple[DecodedFeeTier, ...]
    exotic_flat_fees: DecodedFees


@dataclass(frozen=True)
class PumpGlobalFees:
    fee_basis_points: int
    creator_fee_basis_points: int
    block0_tax_bps: int
    enable_migrate: bool
    pool_migration_fee: int


@dataclass(frozen=True)
class PumpSwapGlobalFees:
    lp_fee_basis_points: int
    protocol_fee_basis_points: int
    coin_creator_fee_basis_points: int
    disable_flags: int
    buyback_basis_points: int


@dataclass(frozen=True)
class TransferFee:
    epoch: int
    maximum_fee: int
    basis_points: int


@dataclass(frozen=True)
class Token2022TransferFeeConfig:
    older: TransferFee
    newer: TransferFee

    def for_epoch(self, epoch: int) -> TransferFee:
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise AccountDecodeError("token_2022_epoch_invalid")
        return self.newer if epoch >= self.newer.epoch else self.older


def _owner(data: bytes, actual_owner: str, expected_owner: str) -> None:
    if not expected_owner or actual_owner != expected_owner:
        raise AccountDecodeError("account_owner_mismatch")
    if not isinstance(data, bytes):
        raise AccountDecodeError("account_data_not_bytes")


def _disc(data: bytes, expected: bytes, name: str) -> None:
    if len(data) < 8 or data[:8] != expected:
        raise AccountDecodeError(f"{name}_discriminator_mismatch")


def _u(data: bytes, offset: int, size: int, name: str) -> int:
    if offset < 0 or offset + size > len(data):
        raise AccountDecodeError(f"{name}_truncated")
    return int.from_bytes(data[offset:offset + size], "little")


def _pubkey(data: bytes, offset: int, name: str) -> str:
    if offset < 0 or offset + 32 > len(data):
        raise AccountDecodeError(f"{name}_truncated")
    from solders.pubkey import Pubkey
    return str(Pubkey.from_bytes(data[offset:offset + 32]))


def _bool(data: bytes, offset: int, name: str) -> bool:
    value = _u(data, offset, 1, name)
    if value not in (0, 1):
        raise AccountDecodeError(f"{name}_invalid_bool")
    return bool(value)


def _fees(data: bytes, offset: int) -> tuple[DecodedFees, int]:
    values = tuple(_u(data, offset + i * 8, 8, "fee_rate") for i in range(3))
    if any(v > 10_000 for v in values):
        raise AccountDecodeError("fee_rate_out_of_range")
    return DecodedFees(*values), offset + 24


def _tiers(data: bytes, offset: int, name: str) -> tuple[tuple[DecodedFeeTier, ...], int]:
    count = _u(data, offset, 4, f"{name}_count")
    offset += 4
    if count > 64:
        raise AccountDecodeError(f"{name}_count_exceeds_limit")
    result = []
    previous = -1
    for _ in range(count):
        threshold = _u(data, offset, 16, f"{name}_threshold")
        fees, offset = _fees(data, offset + 16)
        if threshold <= previous:
            raise AccountDecodeError(f"{name}_thresholds_not_increasing")
        previous = threshold
        result.append(DecodedFeeTier(threshold, fees))
    return tuple(result), offset


def decode_pump_fee_config(data: bytes, *, actual_owner: str, expected_owner: str = PUMP_FEES_PROGRAM_ID) -> PumpFeeConfig:
    """Decode the Anchor FeeConfig layout from pump.json, including both tier vectors."""
    _owner(data, actual_owner, expected_owner)
    _disc(data, PUMP_FEE_CONFIG_DISC, "pump_fee_config")
    if len(data) < 8 + 1 + 32 + 24 + 4 + 4 + 24:
        raise AccountDecodeError("pump_fee_config_truncated")
    bump = _u(data, 8, 1, "bump")
    admin = _pubkey(data, 9, "admin")
    flat, offset = _fees(data, 41)
    tiers, offset = _tiers(data, offset, "fee_tiers")
    stable, offset = _tiers(data, offset, "stable_fee_tiers")
    exotic, offset = _fees(data, offset)
    if offset > len(data):
        raise AccountDecodeError("pump_fee_config_truncated")
    # The on-chain FeeConfig account is deliberately over-allocated so the
    # program can add fee tiers without reallocating the PDA. The published
    # SDK ignores this reserved tail; accept zero padding only and fail closed
    # if it contains non-zero, unparsed state.
    if any(data[offset:]):
        raise AccountDecodeError("pump_fee_config_nonzero_trailing_bytes")
    return PumpFeeConfig(bump, admin, flat, tiers, stable, exotic)


def decode_pump_global_fees(data: bytes, *, actual_owner: str) -> PumpGlobalFees:
    """Decode Pump Global fee fields, including Block0 tax, from the current IDL."""
    _owner(data, actual_owner, PUMP_PROGRAM_ID)
    _disc(data, PUMP_GLOBAL_DISC, "pump_global")
    if len(data) < 1104:
        raise AccountDecodeError("pump_global_layout_truncated")
    enable_migrate = _bool(data, 145, "enable_migrate")
    fee_bps = _u(data, 105, 8, "fee_basis_points")
    creator_bps = _u(data, 154, 8, "creator_fee_basis_points")
    if fee_bps > 10_000 or creator_bps > 10_000:
        raise AccountDecodeError("pump_global_fee_rate_out_of_range")
    return PumpGlobalFees(
        fee_basis_points=fee_bps,
        creator_fee_basis_points=creator_bps,
        block0_tax_bps=_u(data, 1096, 8, "block0_tax_bps"),
        enable_migrate=enable_migrate,
        pool_migration_fee=_u(data, 146, 8, "pool_migration_fee"),
    )


def decode_pumpswap_global_config(data: bytes, *, actual_owner: str) -> PumpSwapGlobalFees:
    """Decode the fee-bearing prefix/fields of PumpSwap GlobalConfig from pump_amm.json."""
    _owner(data, actual_owner, PUMPSWAP_PROGRAM_ID)
    _disc(data, PUMPSWAP_GLOBAL_CONFIG_DISC, "pumpswap_global_config")
    lp = _u(data, 40, 8, "lp_fee_basis_points")
    protocol = _u(data, 48, 8, "protocol_fee_basis_points")
    disable_flags = _u(data, 56, 1, "disable_flags")
    creator = _u(data, 313, 8, "coin_creator_fee_basis_points")
    buyback = _u(data, 899, 8, "buyback_basis_points")
    if any(v > 10_000 for v in (lp, protocol, creator, buyback)):
        raise AccountDecodeError("pumpswap_fee_rate_out_of_range")
    return PumpSwapGlobalFees(lp, protocol, creator, disable_flags, buyback)


def decode_token2022_transfer_fee_config(
    data: bytes, *, actual_owner: str
) -> Token2022TransferFeeConfig:
    """Decode Token-2022 mint TLV TransferFeeConfig (extension type 1, length 108)."""
    _owner(data, actual_owner, TOKEN_2022_PROGRAM_ID)
    if len(data) < 166 or data[165] != 1:
        raise AccountDecodeError("token_2022_mint_base_or_account_type_invalid")
    offset = 166
    found = None
    while offset < len(data):
        if offset + 4 > len(data):
            raise AccountDecodeError("token_2022_tlv_header_truncated")
        extension_type = _u(data, offset, 2, "tlv_type")
        length = _u(data, offset + 2, 2, "tlv_length")
        offset += 4
        if extension_type == 0 and length == 0:
            if any(data[offset:]):
                raise AccountDecodeError("token_2022_tlv_nonzero_after_sentinel")
            break
        if length == 0 or offset + length > len(data):
            raise AccountDecodeError("token_2022_tlv_length_invalid")
        if extension_type == 1:
            if found is not None or length != 108:
                raise AccountDecodeError("token_2022_transfer_fee_extension_invalid")
            payload = data[offset:offset + length]
            # authorities (64), withheld amount (8), older and newer fee (18 each)
            def fee(at: int) -> TransferFee:
                epoch = _u(payload, at, 8, "transfer_fee_epoch")
                maximum = _u(payload, at + 8, 8, "transfer_fee_maximum")
                bps = _u(payload, at + 16, 2, "transfer_fee_basis_points")
                if bps > 10_000:
                    raise AccountDecodeError("token_2022_transfer_fee_bps_invalid")
                return TransferFee(epoch, maximum, bps)
            found = Token2022TransferFeeConfig(fee(72), fee(90))
        offset += length
    if found is None:
        raise AccountDecodeError("token_2022_transfer_fee_extension_missing")
    return found


def calculate_transfer_fee(amount_raw: int, fee: TransferFee) -> int:
    if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw < 0:
        raise AccountDecodeError("transfer_amount_invalid")
    if amount_raw == 0 or fee.basis_points == 0:
        return 0
    # SPL Token-2022 rounds the fee up to the next raw unit, then caps it.
    return min(fee.maximum_fee, (amount_raw * fee.basis_points + 9_999) // 10_000)


@dataclass(frozen=True)
class PumpSwapPoolState:
    address: str
    bump: int
    index: int
    creator: str
    base_mint: str
    quote_mint: str
    lp_mint: str
    base_vault: str
    quote_vault: str
    lp_supply: int
    coin_creator: str
    is_mayhem_mode: bool
    is_cashback_coin: bool
    virtual_quote_reserves: int
    creator_fee_bps: int
    can_edit_creator_fee: bool
    is_holder_reward: bool
    protocol_fees: int
    creator_fees: int


@dataclass(frozen=True)
class PumpSwapVaultState:
    mint: str
    authority: str
    amount_raw: int
    token_program: str


def decode_pumpswap_pool(
    data: bytes, *, actual_owner: str, address: str, expected_base_mint: str | None = None,
    expected_quote_mint: str | None = None,
) -> PumpSwapPoolState:
    """Decode the pinned 287-byte Pool layout, allowing only observed zero-filled allocation padding.

    The decoded schema ends at byte 287. Some live accounts have a 301-byte allocation
    with fourteen zero bytes after that schema. Those bytes are accepted only as inert
    zero padding; no meaning is assigned to them. Any other length or non-zero tail
    remains rejected until a versioned on-chain layout is verified.
    """
    _owner(data, actual_owner, PUMPSWAP_PROGRAM_ID)
    _disc(data, PUMPSWAP_POOL_DISC, "pumpswap_pool")
    if len(data) not in (287, 301):
        raise AccountDecodeError("pumpswap_pool_layout_length_unrecognized")
    if len(data) == 301 and any(data[287:]):
        raise AccountDecodeError("pumpswap_pool_unknown_nonzero_extension")
    bump = _u(data, 8, 1, "pool_bump")
    index = _u(data, 9, 2, "pool_index")
    creator = _pubkey(data, 11, "pool_creator")
    base_mint = _pubkey(data, 43, "pool_base_mint")
    quote_mint = _pubkey(data, 75, "pool_quote_mint")
    lp_mint = _pubkey(data, 107, "pool_lp_mint")
    base_vault = _pubkey(data, 139, "pool_base_vault")
    quote_vault = _pubkey(data, 171, "pool_quote_vault")
    lp_supply = _u(data, 203, 8, "pool_lp_supply")
    coin_creator = _pubkey(data, 211, "pool_coin_creator")
    mayhem = _bool(data, 243, "pool_is_mayhem_mode")
    cashback = _bool(data, 244, "pool_is_cashback_coin")
    virtual_quote = int.from_bytes(data[245:261], "little", signed=True)
    creator_fee = _u(data, 261, 8, "pool_creator_fee_bps")
    can_edit = _bool(data, 269, "pool_can_edit_creator_fee")
    holder_reward = _bool(data, 270, "pool_is_holder_reward")
    protocol_fees = _u(data, 271, 8, "pool_protocol_fees")
    creator_fees = _u(data, 279, 8, "pool_creator_fees")
    # virtual_quote_reserves is signed i128 and is expected to go negative
    # when v2 protocol/creator fees are held in the quote vault.
    if creator_fee > 10_000:
        raise AccountDecodeError("pumpswap_pool_fee_or_virtual_reserve_invalid")
    if expected_base_mint is not None and base_mint != expected_base_mint:
        raise AccountDecodeError("pumpswap_pool_base_mint_mismatch")
    if expected_quote_mint is not None and quote_mint != expected_quote_mint:
        raise AccountDecodeError("pumpswap_pool_quote_mint_mismatch")
    from solders.pubkey import Pubkey
    try:
        program = Pubkey.from_string(PUMPSWAP_PROGRAM_ID)
        derived, derived_bump = Pubkey.find_program_address(
            [b"pool", index.to_bytes(2, "little"), bytes(Pubkey.from_string(creator)),
             bytes(Pubkey.from_string(base_mint)), bytes(Pubkey.from_string(quote_mint))],
            program,
        )
        Pubkey.from_string(address)
    except Exception:
        raise AccountDecodeError("pumpswap_pool_pda_input_invalid") from None
    if str(derived) != address or derived_bump != bump:
        raise AccountDecodeError("pumpswap_pool_pda_mismatch")
    return PumpSwapPoolState(
        address, bump, index, creator, base_mint, quote_mint, lp_mint,
        base_vault, quote_vault, lp_supply, coin_creator, mayhem, cashback,
        virtual_quote, creator_fee, can_edit, holder_reward, protocol_fees, creator_fees,
    )


def decode_pumpswap_vault(
    data: bytes, *, actual_owner: str, expected_mint: str, expected_authority: str,
) -> PumpSwapVaultState:
    """Decode the common SPL/Token-2022 token-account prefix and bind mint/authority."""
    if actual_owner not in (TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID):
        raise AccountDecodeError("pumpswap_vault_token_program_unknown")
    if len(data) < 165:
        raise AccountDecodeError("pumpswap_vault_layout_truncated")
    mint = _pubkey(data, 0, "vault_mint")
    authority = _pubkey(data, 32, "vault_authority")
    amount = _u(data, 64, 8, "vault_amount")
    state = _u(data, 108, 1, "vault_state")
    if state not in (1, 2):
        raise AccountDecodeError("pumpswap_vault_not_initialized")
    if mint != expected_mint or authority != expected_authority:
        raise AccountDecodeError("pumpswap_vault_binding_mismatch")
    return PumpSwapVaultState(mint, authority, amount, actual_owner)
