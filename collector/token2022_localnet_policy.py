"""Fail-closed Token-2022 policy for the localnet PumpSwap intent runner.

Batch 51: production PumpSwap quotes are overwhelmingly Token-2022 mints
(7,245 of 7,307 quotes in the full ledger history at design time, and
1,758/1,758 in the last 24 h), yet every localnet layer rejected them
purely for the mint's owner program. This module is the single policy
those layers share:

- a strict TLV walk of the mint account (duplicates, truncation or an
  unlisted extension type are a soft rejection with a named reason,
  never a guess);
- an explicit allowlist of mint extensions that cannot change transfer
  amounts beyond the accounted transfer fee;
- the account-extension policy applied to jsonParsed token accounts;
- transfer-fee selection by the *local validator's* epoch, because a
  cloned fork applies the schedule its own Clock reports, not the
  mainnet epoch the quote producer used.

Nothing here authorizes anything: it only decides whether the localnet
runner may attempt an execution whose measured deltas are reconciled
elsewhere (backend withheld accounting + Rust outcome validation).
"""
from __future__ import annotations

from dataclasses import dataclass

from .pump_account_decoders import (
    Token2022TransferFeeConfig,
    TransferFee,
    calculate_transfer_fee,
    decode_token2022_transfer_fee_config,
)

TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"

MINT_BASE_SIZE = 82
# Token-2022 pads extensible accounts to the token-account length (165)
# before the account-type byte; mint TLV entries start at offset 166.
ACCOUNT_BASE_LENGTH = 165
MINT_ACCOUNT_TYPE = 1

# spl-token-2022 ExtensionType discriminants (mint scope).
EXT_TRANSFER_FEE_CONFIG = 1
EXT_MINT_CLOSE_AUTHORITY = 3
EXT_CONFIDENTIAL_TRANSFER_MINT = 4
EXT_DEFAULT_ACCOUNT_STATE = 6
EXT_NON_TRANSFERABLE = 9
EXT_INTEREST_BEARING_CONFIG = 10
EXT_PERMANENT_DELEGATE = 12
EXT_TRANSFER_HOOK = 14
EXT_CONFIDENTIAL_TRANSFER_FEE_CONFIG = 16
EXT_METADATA_POINTER = 18
EXT_TOKEN_METADATA = 19
EXT_GROUP_POINTER = 20
EXT_TOKEN_GROUP = 21
EXT_GROUP_MEMBER_POINTER = 22
EXT_TOKEN_GROUP_MEMBER = 23

# Extensions that cannot affect transfer execution or amounts.
INERT_MINT_EXTENSIONS = frozenset({
    EXT_MINT_CLOSE_AUTHORITY,
    EXT_METADATA_POINTER,
    EXT_TOKEN_METADATA,
    EXT_GROUP_POINTER,
    EXT_TOKEN_GROUP,
    EXT_GROUP_MEMBER_POINTER,
    EXT_TOKEN_GROUP_MEMBER,
})

ACCOUNT_STATE_INITIALIZED = 1
ZERO_PUBKEY_BYTES = bytes(32)


class Token2022PolicyError(ValueError):
    """Soft rejection: the mint/account is not supported by the runner."""


@dataclass(frozen=True)
class MintLocalnetPolicy:
    supported: bool
    reason: str
    token_program: str
    extension_types: tuple[int, ...]
    transfer_fee_config: Token2022TransferFeeConfig | None

    def fee_for_epoch(self, epoch: int) -> TransferFee | None:
        if self.transfer_fee_config is None:
            return None
        return self.transfer_fee_config.for_epoch(epoch)


def _walk_mint_tlv(raw: bytes) -> dict[int, bytes]:
    """Strictly walk mint TLV entries; any inconsistency is a rejection."""
    extensions: dict[int, bytes] = {}
    offset = ACCOUNT_BASE_LENGTH + 1
    while offset < len(raw):
        if offset + 4 > len(raw):
            if raw[offset:] == bytes(len(raw) - offset):
                return extensions
            raise Token2022PolicyError("token2022_tlv_tail_invalid")
        extension_type = int.from_bytes(raw[offset:offset + 2], "little")
        length = int.from_bytes(raw[offset + 2:offset + 4], "little")
        offset += 4
        if extension_type == 0:
            if length != 0 or any(raw[offset:]):
                raise Token2022PolicyError("token2022_tlv_sentinel_invalid")
            return extensions
        if length == 0 and extension_type != EXT_NON_TRANSFERABLE:
            raise Token2022PolicyError("token2022_tlv_length_invalid")
        if offset + length > len(raw):
            raise Token2022PolicyError("token2022_tlv_truncated")
        if extension_type in extensions:
            raise Token2022PolicyError("token2022_tlv_duplicate_extension")
        extensions[extension_type] = raw[offset:offset + length]
        offset += length
    return extensions


def evaluate_mint_localnet_policy(owner_program: str, raw: bytes) -> MintLocalnetPolicy:
    """Judge one mint account's bytes against the runner allowlist.

    Classic SPL mints and extension-free Token-2022 mints are supported.
    Any other shape returns supported=False with a stable reason string;
    callers turn that into their layer's soft rejection.
    """
    if not isinstance(raw, (bytes, bytearray)):
        return MintLocalnetPolicy(False, "mint_bytes_invalid", owner_program, (), None)
    raw = bytes(raw)
    if owner_program == TOKEN_PROGRAM_ID:
        if len(raw) != MINT_BASE_SIZE or raw[45] != 1 or raw[44] > 18:
            return MintLocalnetPolicy(False, "spl_mint_layout_invalid", owner_program, (), None)
        return MintLocalnetPolicy(True, "classic_spl", owner_program, (), None)
    if owner_program != TOKEN_2022_PROGRAM_ID:
        return MintLocalnetPolicy(False, "mint_token_program_unknown", owner_program, (), None)
    if len(raw) < MINT_BASE_SIZE or raw[45] != 1 or raw[44] > 18:
        return MintLocalnetPolicy(False, "token2022_mint_base_layout_invalid", owner_program, (), None)
    if len(raw) == MINT_BASE_SIZE:
        return MintLocalnetPolicy(True, "token2022_no_extensions", owner_program, (), None)
    if len(raw) <= ACCOUNT_BASE_LENGTH:
        return MintLocalnetPolicy(False, "token2022_mint_padding_invalid", owner_program, (), None)
    if raw[MINT_BASE_SIZE:ACCOUNT_BASE_LENGTH] != bytes(ACCOUNT_BASE_LENGTH - MINT_BASE_SIZE):
        return MintLocalnetPolicy(False, "token2022_mint_padding_invalid", owner_program, (), None)
    if raw[ACCOUNT_BASE_LENGTH] != MINT_ACCOUNT_TYPE:
        return MintLocalnetPolicy(False, "token2022_mint_account_type_invalid", owner_program, (), None)
    try:
        extensions = _walk_mint_tlv(raw)
    except Token2022PolicyError as error:
        return MintLocalnetPolicy(False, str(error), owner_program, (), None)

    fee_config: Token2022TransferFeeConfig | None = None
    for extension_type, payload in extensions.items():
        if extension_type == EXT_TRANSFER_FEE_CONFIG:
            try:
                fee_config = decode_token2022_transfer_fee_config(raw, actual_owner=owner_program)
            except Exception:
                return MintLocalnetPolicy(
                    False, "token2022_transfer_fee_config_undecodable",
                    owner_program, tuple(sorted(extensions)), None)
        elif extension_type in INERT_MINT_EXTENSIONS:
            continue
        elif extension_type == EXT_DEFAULT_ACCOUNT_STATE:
            if len(payload) < 1:
                return MintLocalnetPolicy(False, "token2022_default_account_state_invalid",
                                          owner_program, tuple(sorted(extensions)), None)
            if payload[0] != ACCOUNT_STATE_INITIALIZED:
                return MintLocalnetPolicy(False, "token2022_default_account_state_not_initialized",
                                          owner_program, tuple(sorted(extensions)), None)
        elif extension_type == EXT_PERMANENT_DELEGATE:
            if len(payload) != 32:
                return MintLocalnetPolicy(False, "token2022_permanent_delegate_invalid",
                                          owner_program, tuple(sorted(extensions)), None)
            if payload != ZERO_PUBKEY_BYTES:
                return MintLocalnetPolicy(False, "token2022_permanent_delegate_present",
                                          owner_program, tuple(sorted(extensions)), None)
        elif extension_type == EXT_TRANSFER_HOOK:
            if len(payload) < 64:
                return MintLocalnetPolicy(False, "token2022_transfer_hook_invalid",
                                          owner_program, tuple(sorted(extensions)), None)
            if payload[32:64] != ZERO_PUBKEY_BYTES:
                return MintLocalnetPolicy(False, "token2022_transfer_hook_present",
                                          owner_program, tuple(sorted(extensions)), None)
        else:
            return MintLocalnetPolicy(
                False, f"token2022_extension_not_allowlisted:{extension_type}",
                owner_program, tuple(sorted(extensions)), None)
    reason = "token2022_transfer_fee" if fee_config is not None else "token2022_allowlisted_extensions"
    return MintLocalnetPolicy(True, reason, owner_program, tuple(sorted(extensions)), fee_config)


def expected_transfer_fee(fee: TransferFee | None, amount_raw: int) -> int:
    """Fee the token program must withhold for a gross moved amount."""
    if fee is None:
        return 0
    return calculate_transfer_fee(amount_raw, fee)


# jsonParsed token-account extension names (camelCase in RPC output).
def evaluate_account_extensions(extensions: object) -> tuple[bool, str, int]:
    """Judge a jsonParsed token account's extensions.

    Returns (supported, reason, withheld_raw). Withheld is the raw amount
    the TransferFeeAmount extension reports as retained in this account;
    it is disjoint from the account's transferable ``amount`` (the fee
    was already deducted from the credited amount by the token
    program), so delta accounting reports it separately as the leg's
    transfer fee and never subtracts it from ``amount`` again.
    """
    if extensions is None:
        return True, "no_extensions", 0
    if not isinstance(extensions, list):
        return False, "account_extensions_malformed", 0
    withheld = 0
    for entry in extensions:
        if not isinstance(entry, dict) or not isinstance(entry.get("extension"), str):
            return False, "account_extensions_malformed", 0
        name = entry["extension"]
        state = entry.get("state")
        if name == "immutableOwner":
            continue
        if name == "transferFeeAmount":
            raw_amount = state.get("withheldAmount") if isinstance(state, dict) else None
            # Agave's jsonParsed renders withheldAmount as a JSON number
            # (measured on the local validator, Agave 4.4.2); other RPC
            # shapes use a decimal string. Accept exactly those two.
            if isinstance(raw_amount, str) and raw_amount.isdigit():
                withheld = int(raw_amount)
            elif isinstance(raw_amount, int) and not isinstance(raw_amount, bool) and raw_amount >= 0:
                withheld = raw_amount
            else:
                return False, "account_transfer_fee_amount_invalid", 0
            continue
        if name == "memoTransfer":
            if not isinstance(state, dict) or state.get("requireIncomingTransferMemos") is not False:
                return False, "account_memo_transfer_required", 0
            continue
        if name == "cpiGuard":
            if not isinstance(state, dict) or state.get("lockCpi") is not False:
                return False, "account_cpi_guard_locked", 0
            continue
        return False, f"account_extension_not_allowlisted:{name}", 0
    return True, "allowlisted_extensions", withheld
