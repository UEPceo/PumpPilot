"""Authenticated real-cost producer (design P-B/P-C).

Implements the producer half of ``docs/REAL_COST_PRODUCER_DESIGN.md``
against the consolidated contract in
``collector/mainnet_execution_evidence.py`` (#803). The gap the dry
shell (``collector/stateful_evidence_dry.py``) names -- no
authenticated producer can supply the evidence the contract validates
-- is closed here in three layers, exactly as the design sequences
them:

1. **Venue builders** emit the exact unsigned BUY and SELL transaction
   bytes for a stated size against a stated account map: the pinned
   swap instruction from ``pump_instruction_builder`` composed with
   the ATA-create, compute-budget and Jito-tip instructions the
   evidence must account for. Builders never sign and never broadcast;
   a builder that cannot bind its route to a complete fee schedule
   fails closed and produces nothing.
2. **A stateful fork session** runs BUY then SELL, in that order, in
   one session over a source snapshot observed from mainnet by two
   independent RPC providers. The session backend is a protocol; the
   backend shipped here (``ReferenceForkSimulator``) applies the venue
   programs' own swap semantics -- the same constant-product and
   fee-schedule mathematics the production quote producers validate
   (``pumpfun_curve_quotes`` / ``pumpswap_quotes``) -- sequentially to
   the snapshot's real account bytes, patching reserves, token amounts
   and lamports, so the emitted two-transition trace is a genuine
   state transition of the cloned state, not a pair of independent
   stateless simulations. It fails closed on anything its semantics do
   not cover (mayhem/cashback pools, unsupported Token-2022 layouts,
   ATA creation for Token-2022 mints). A VM-grade fork backend can
   replace it behind the same protocol without touching the contract.
3. **Authenticated assembly.** Evidence reaches the readiness gate
   only as typed producer objects constructed inside this process
   (no plain dict from the wire can become evidence), the simulator
   binds its trace with a detached Ed25519 attestation rooted in the
   operator-configured trust anchor, the two source providers attest
   the fork's source snapshot, and any manifest that persists or
   crosses a process boundary travels inside an HMAC-SHA256 envelope
   under a dedicated producer secret.

Semantics fixed by the design and respected throughout: rent is a
recoverable reserve, never a cost; quote balances in the evidence are
the owner's lamport balances (the lamport-quote accounting the
manifest binding requires); nothing here arms LIVE, signs a swap or
broadcasts -- the only signature produced is the simulator's own
attestation over its trace. The dry entry point that consumes this
producer (``stateful_evidence_dry.producer_stateful_evidence_assessment``)
keeps ``execution_ready=False`` until P-D, whatever the internal
verdict.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import hmac as hmac_module
import json
import os
from pathlib import Path
from typing import Any, Mapping, Protocol
import uuid

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.keypair import Keypair
from solders.message import Message
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from .execution_readiness import MAINNET_GENESIS_HASH, _canonical_digest
from .mainnet_execution_evidence import MainnetExecutionEvidence
from .pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID,
    PUMP_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    SYSTEM_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    get_swap_template,
)

HMAC_SECRET_ENV = "PUMPPILOT_COST_PRODUCER_HMAC_SECRET"
SIMULATOR_SECRET_ENV = "PUMPPILOT_STATEFUL_SIMULATOR_SECRET_KEY_B58"
SIMULATOR_SECRET_FILE_ENV = "PUMPPILOT_STATEFUL_SIMULATOR_SECRET_KEY_FILE"
ENVELOPE_SCHEMA = "pumppilot.cost_producer_envelope.v1"

SYSTEM_PROGRAM = "11111111111111111111111111111111"
COMPUTE_BUDGET_PROGRAM = "ComputeBudget111111111111111111111111111111"
TOKEN_PROGRAM_IDS = {
    "spl_token": str(TOKEN_PROGRAM_ID),
    "token_2022": str(TOKEN_2022_PROGRAM_ID),
}
# Canonical mainnet Jito tip accounts (public constants from the Jito
# documentation). A bundle tip may only target one of these.
JITO_TIP_ACCOUNTS = frozenset({
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7g",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDX",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
})
BASE_FEE_LAMPORTS_PER_SIGNATURE = 5_000
# Deterministic compute consumption of the reference simulator, per
# venue and leg. The priority fee a session reports is derived from
# these figures and the transaction's declared compute-unit price, so
# the builder's intent and the session's charge can be cross-checked
# exactly instead of merely asserted.
SIMULATED_COMPUTE_UNITS = {
    ("pump", "buy"): 96_000,
    ("pump", "sell"): 88_000,
    ("pumpswap", "buy"): 118_000,
    ("pumpswap", "sell"): 112_000,
}
SIMULATOR_ID = "pumppilot-reference-fork-simulator-v1"


class RealCostProducerError(ValueError):
    """The producer fails closed: no evidence is emitted."""


def _integer(value: Any, name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise RealCostProducerError(f"producer_{name}_invalid")
    return value


def _pubkey(value: Any, name: str) -> str:
    if not isinstance(value, str):
        raise RealCostProducerError(f"producer_{name}_invalid")
    try:
        if str(Pubkey.from_string(value)) != value:
            raise ValueError("noncanonical")
    except Exception:
        raise RealCostProducerError(f"producer_{name}_invalid") from None
    return value


def _canonical_bytes(value: Any) -> bytes:
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError):
        raise RealCostProducerError("producer_payload_not_canonicalisable") from None


# ---------------------------------------------------------------------------
# Secrets and the HMAC envelope (design section 3.4, layer 2)
# ---------------------------------------------------------------------------


def hmac_secret_from_env(environ: Mapping[str, str] | None = None) -> bytes:
    """Load the dedicated producer HMAC secret; never from the repo."""
    env = os.environ if environ is None else environ
    raw = env.get(HMAC_SECRET_ENV, "")
    if not isinstance(raw, str) or len(raw.encode("utf-8")) < 32:
        raise RealCostProducerError("producer_hmac_secret_missing_or_short")
    return raw.encode("utf-8")


def _b58decode(text: str) -> bytes:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    if not text or any(char not in alphabet for char in text):
        raise RealCostProducerError("producer_simulator_secret_invalid")
    value = 0
    for char in text:
        value = value * 58 + alphabet.index(char)
    body = value.to_bytes((value.bit_length() + 7) // 8, "big") if value else b""
    return b"\x00" * (len(text) - len(text.lstrip("1"))) + body


def simulator_keypair_from_env(
    environ: Mapping[str, str] | None = None,
) -> Keypair:
    """Load the simulator's Ed25519 keypair from the operator's secret store.

    Accepts a base58 32-byte seed (``..._SECRET_KEY_B58``) or a file
    containing one (``..._SECRET_KEY_FILE``). The key never transits
    chat, git or logs; only its public key is ever reported.
    """
    env = os.environ if environ is None else environ
    seed_text = env.get(SIMULATOR_SECRET_ENV, "").strip()
    if not seed_text:
        path = env.get(SIMULATOR_SECRET_FILE_ENV, "").strip()
        if path:
            try:
                seed_text = Path(path).read_text(encoding="utf-8").strip()
            except OSError:
                raise RealCostProducerError(
                    "producer_simulator_secret_file_unreadable") from None
    if not seed_text:
        raise RealCostProducerError("producer_simulator_secret_missing")
    seed = _b58decode(seed_text)
    if len(seed) != 32:
        raise RealCostProducerError("producer_simulator_secret_invalid")
    return Keypair.from_seed(seed)


def simulator_build_sha256() -> str:
    """Build digest of the reference simulator: this module's own bytes."""
    try:
        return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    except OSError:
        raise RealCostProducerError("producer_simulator_build_unreadable") from None


def seal_manifest_envelope(payload: Mapping[str, Any], secret: bytes) -> dict[str, Any]:
    """Wrap a manifest payload in its HMAC-SHA256 envelope for storage/transit."""
    if not isinstance(secret, (bytes, bytearray)) or len(secret) < 32:
        raise RealCostProducerError("producer_hmac_secret_missing_or_short")
    body = dict(payload)
    mac = hmac_module.new(
        bytes(secret), _canonical_bytes(body), hashlib.sha256).hexdigest()
    return {"schema": ENVELOPE_SCHEMA, "payload": body, "hmac_sha256": mac}


def open_manifest_envelope(envelope: Any, secret: bytes) -> dict[str, Any]:
    """Verify and unwrap an envelope; any doubt fails closed."""
    if not isinstance(secret, (bytes, bytearray)) or len(secret) < 32:
        raise RealCostProducerError("producer_hmac_secret_missing_or_short")
    if not isinstance(envelope, dict) or envelope.get("schema") != ENVELOPE_SCHEMA:
        raise RealCostProducerError("producer_envelope_schema_invalid")
    payload = envelope.get("payload")
    mac = envelope.get("hmac_sha256")
    if not isinstance(payload, dict) or not isinstance(mac, str):
        raise RealCostProducerError("producer_envelope_payload_invalid")
    expected = hmac_module.new(
        bytes(secret), _canonical_bytes(payload), hashlib.sha256).hexdigest()
    if not hmac_module.compare_digest(expected, mac):
        raise RealCostProducerError("producer_envelope_hmac_mismatch")
    return payload


# ---------------------------------------------------------------------------
# Typed producer inputs (design section 3.4, layer 1: typed hand-off)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProviderDescriptor:
    provider_id: str
    url: str
    bearer_token: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.provider_id, str) or not self.provider_id.strip():
            raise RealCostProducerError("producer_provider_id_invalid")
        if not isinstance(self.url, str) or not self.url.startswith("https://"):
            raise RealCostProducerError("producer_provider_url_must_be_https")


@dataclass(frozen=True)
class AccountState:
    """One account as observed (source) or as transitioned (session)."""

    address: str
    owner: str
    lamports: int
    data: bytes

    def __post_init__(self) -> None:
        _pubkey(self.address, "account_address")
        _pubkey(self.owner, "account_owner")
        _integer(self.lamports, "account_lamports")
        if not isinstance(self.data, (bytes, bytearray)):
            raise RealCostProducerError("producer_account_data_invalid")

    def manifest_entry(self) -> dict[str, Any]:
        return {
            "address": self.address,
            "owner": self.owner,
            "lamports": self.lamports,
            "data_sha256": hashlib.sha256(bytes(self.data)).hexdigest(),
        }

    def with_state(self, *, lamports: int | None = None,
                   data: bytes | None = None) -> "AccountState":
        return AccountState(
            address=self.address, owner=self.owner,
            lamports=self.lamports if lamports is None else lamports,
            data=self.data if data is None else data,
        )


@dataclass(frozen=True)
class BlockhashObservation:
    """Dual-provider blockhash context for one production run."""

    blockhash: str
    provider_ids: tuple[str, str]
    provider_block_heights: tuple[int, int]
    last_valid_block_height: int
    minimum_remaining_blocks: int
    observed_at: datetime

    def section(self) -> dict[str, Any]:
        remaining = self.last_valid_block_height - max(self.provider_block_heights)
        return {
            "checked": True,
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": list(self.provider_ids),
            "provider_block_heights": list(self.provider_block_heights),
            "last_valid_block_height": self.last_valid_block_height,
            "remaining_blocks": remaining,
            "minimum_remaining_blocks": self.minimum_remaining_blocks,
            "observed_at": self.observed_at,
        }


@dataclass(frozen=True)
class SourceSnapshot:
    """The fork's source snapshot: dual-RPC observed mainnet accounts."""

    accounts: Mapping[str, AccountState]
    provider_ids: tuple[str, str]
    provider_slots: tuple[int, int]

    def account(self, address: str) -> AccountState | None:
        return self.accounts.get(address)


@dataclass(frozen=True)
class FeeScheduleInput:
    """Fee-schedule evidence for the round trip (rates + provenance).

    Lamport components are NOT carried here: they are derived per leg
    from these rates and the leg's fee base, and the assembler
    cross-checks them against the session's reported components, so a
    schedule and a simulation that disagree fail closed.
    """

    token_program: str  # "spl_token" | "token_2022"
    protocol_fee_bps: int
    creator_fee_bps: int
    lp_fee_bps: int
    block0_fee_bps: int  # effective rate (caller resolves block-0 due-ness)
    source_slot: int
    observed_slot: int
    max_slot_age: int
    provider_ids: tuple[str, str]
    provider_slots: tuple[int, int]
    observed_at: datetime
    token_fee_epoch: int | None = None
    transfer_fee_basis_points: int = 0
    transfer_fee_max_raw: int = 0

    def __post_init__(self) -> None:
        if self.token_program not in TOKEN_PROGRAM_IDS:
            raise RealCostProducerError("producer_fee_schedule_token_program_unknown")
        for name in ("protocol_fee_bps", "creator_fee_bps", "lp_fee_bps",
                     "block0_fee_bps"):
            rate = _integer(getattr(self, name), f"fee_{name}")
            if rate > 10_000:
                raise RealCostProducerError(f"producer_fee_{name}_out_of_range")
        _integer(self.source_slot, "fee_schedule_source_slot", minimum=1)
        _integer(self.observed_slot, "fee_schedule_observed_slot", minimum=1)
        _integer(self.max_slot_age, "fee_schedule_max_slot_age")
        if len(self.provider_ids) != 2 or len(set(self.provider_ids)) != 2:
            raise RealCostProducerError("producer_fee_schedule_providers_invalid")
        if len(self.provider_slots) != 2:
            raise RealCostProducerError("producer_fee_schedule_provider_slots_invalid")
        if self.token_program == "token_2022":
            if self.token_fee_epoch is None or self.token_fee_epoch < 0:
                raise RealCostProducerError("producer_token_fee_epoch_missing")
            _integer(self.transfer_fee_basis_points, "transfer_fee_bps")
            _integer(self.transfer_fee_max_raw, "transfer_fee_max")
            if self.transfer_fee_basis_points > 10_000:
                raise RealCostProducerError("producer_transfer_fee_bps_out_of_range")
        elif self.transfer_fee_basis_points or self.transfer_fee_max_raw:
            raise RealCostProducerError(
                "producer_spl_token_transfer_fee_unexpected")


@dataclass(frozen=True)
class AtaInput:
    """BUY-leg ATA state; the SELL leg's ATA necessarily already exists."""

    state: str  # "existing" | "create"
    rent_lamports: int
    observed_at: datetime

    def __post_init__(self) -> None:
        if self.state not in ("existing", "create"):
            raise RealCostProducerError("producer_ata_state_invalid")
        _integer(self.rent_lamports, "ata_rent")
        if self.state == "existing" and self.rent_lamports != 0:
            raise RealCostProducerError("producer_existing_ata_rent_must_be_zero")
        if self.state == "create" and self.rent_lamports <= 0:
            raise RealCostProducerError("producer_new_ata_rent_missing")


@dataclass(frozen=True)
class TipPolicyInput:
    mode: str  # "none" | "bundle"
    tip_lamports: int = 0
    tip_account: str | None = None

    def __post_init__(self) -> None:
        if self.mode not in ("none", "bundle"):
            raise RealCostProducerError("producer_tip_policy_unknown")
        _integer(self.tip_lamports, "tip_lamports")
        if self.mode == "none" and (self.tip_lamports or self.tip_account):
            raise RealCostProducerError("producer_zero_tip_policy_inconsistent")
        if self.mode == "bundle":
            if self.tip_lamports <= 0:
                raise RealCostProducerError("producer_bundle_tip_missing")
            if self.tip_account not in JITO_TIP_ACCOUNTS:
                raise RealCostProducerError("producer_tip_account_not_jito_canonical")


@dataclass(frozen=True)
class PriorityFeeInput:
    compute_unit_limit: int
    micro_lamports_per_cu: int

    def __post_init__(self) -> None:
        _integer(self.compute_unit_limit, "compute_unit_limit", minimum=1)
        _integer(self.micro_lamports_per_cu, "micro_lamports_per_cu")

    def fee_for_consumed(self, compute_units: int) -> int:
        """Priority fee for a measured consumption at this price (ceil)."""
        _integer(compute_units, "compute_units", minimum=1)
        if compute_units > self.compute_unit_limit:
            raise RealCostProducerError("producer_compute_unit_limit_exceeded")
        if self.micro_lamports_per_cu == 0:
            return 0
        return (compute_units * self.micro_lamports_per_cu + 999_999) // 1_000_000


# ---------------------------------------------------------------------------
# Venue transaction builders (design section 3.2)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BuiltLeg:
    direction: str
    transaction_bytes: bytes
    amount_raw: int
    limit_raw: int

    @property
    def transaction_sha256(self) -> str:
        return hashlib.sha256(self.transaction_bytes).hexdigest()

    @property
    def signature_count(self) -> int:
        return len(VersionedTransaction.from_bytes(self.transaction_bytes).signatures)

    def account_keys(self) -> tuple[str, ...]:
        """Ordered message account keys, reconstructed from the bytes."""
        message = VersionedTransaction.from_bytes(self.transaction_bytes).message
        if list(getattr(message, "address_table_lookups", ()) or ()):
            raise RealCostProducerError("producer_lookup_tables_not_supported")
        return tuple(str(key) for key in message.account_keys)


@dataclass(frozen=True)
class VenueTransactions:
    venue_id: str
    builder_venue: str
    pool_id: str
    program_ids: tuple[str, ...]
    buy: BuiltLeg
    sell: BuiltLeg

    def leg(self, direction: str) -> BuiltLeg:
        return self.buy if direction == "buy" else self.sell


def _compute_budget_instructions(priority: PriorityFeeInput) -> list[Instruction]:
    if priority.micro_lamports_per_cu == 0:
        return []
    program = Pubkey.from_string(COMPUTE_BUDGET_PROGRAM)
    return [
        Instruction(program, bytes((2,)) + priority.compute_unit_limit.to_bytes(4, "little"), []),
        Instruction(program, bytes((3,)) + priority.micro_lamports_per_cu.to_bytes(8, "little"), []),
    ]


def _ata_create_instruction(*, payer: str, ata: str, owner: str, mint: str,
                            token_program_id: str) -> Instruction:
    return Instruction(
        ASSOCIATED_TOKEN_PROGRAM_ID, b"",
        [
            AccountMeta(Pubkey.from_string(payer), True, True),
            AccountMeta(Pubkey.from_string(ata), False, True),
            AccountMeta(Pubkey.from_string(owner), False, False),
            AccountMeta(Pubkey.from_string(mint), False, False),
            AccountMeta(SYSTEM_PROGRAM_ID, False, False),
            AccountMeta(Pubkey.from_string(token_program_id), False, False),
        ],
    )


def _tip_instruction(*, payer: str, tip: TipPolicyInput) -> Instruction:
    data = (2).to_bytes(4, "little") + tip.tip_lamports.to_bytes(8, "little")
    return Instruction(
        SYSTEM_PROGRAM_ID, data,
        [
            AccountMeta(Pubkey.from_string(payer), True, True),
            AccountMeta(Pubkey.from_string(tip.tip_account or ""), False, True),
        ],
    )


def _compose_unsigned_transaction(*, payer: str, instructions: list[Instruction],
                                  recent_blockhash: str) -> bytes:
    try:
        message = Message.new_with_blockhash(
            instructions, Pubkey.from_string(payer),
            Hash.from_string(recent_blockhash))
        transaction = VersionedTransaction.populate(message, [Signature.default()])
        raw = bytes(transaction)
    except Exception:
        raise RealCostProducerError("producer_transaction_compile_failed") from None
    if not raw or len(raw) > 8_192:
        raise RealCostProducerError("producer_transaction_size_invalid")
    return raw


def build_venue_transactions(
    *, builder_venue: str, accounts: Mapping[str, str], owner: str,
    buy_amount_raw: int, buy_limit_raw: int,
    sell_amount_raw: int, sell_limit_raw: int,
    recent_blockhash: str, ata_create: bool,
    priority_buy: PriorityFeeInput, priority_sell: PriorityFeeInput,
    tip_buy: TipPolicyInput, tip_sell: TipPolicyInput,
) -> VenueTransactions:
    """Build the exact unsigned BUY and SELL transactions for one venue.

    The swap instruction is the pinned builder's, composed with the
    ATA-create (BUY only, when the ATA does not yet exist), the
    compute-budget pair that declares the priority fee, and -- for a
    bundle tip policy -- the tip transfer as the final instruction,
    which is where Jito requires it. Nothing is signed.
    """
    if builder_venue not in ("pump", "pumpswap"):
        raise RealCostProducerError("producer_venue_not_implemented")
    template = get_swap_template(venue=builder_venue, accounts=accounts)
    if str(template.payer) != owner:
        raise RealCostProducerError("producer_account_map_user_not_owner")
    if builder_venue == "pump":
        venue_id, pool_id = "pump_fun", accounts["bonding_curve"]
        ata_address = accounts["associated_base_user"]
        program_ids = (str(PUMP_PROGRAM_ID), accounts["base_token_program"])
    else:
        venue_id, pool_id = "pump_swap", accounts["pool"]
        ata_address = accounts["user_base_token_account"]
        program_ids = (str(PUMPSWAP_PROGRAM_ID), accounts["base_token_program"])
    legs: dict[str, BuiltLeg] = {}
    for direction, amount, limit, priority, tip in (
        ("buy", buy_amount_raw, buy_limit_raw, priority_buy, tip_buy),
        ("sell", sell_amount_raw, sell_limit_raw, priority_sell, tip_sell),
    ):
        instructions: list[Instruction] = []
        instructions.extend(_compute_budget_instructions(priority))
        if direction == "buy" and ata_create:
            instructions.append(_ata_create_instruction(
                payer=owner, ata=ata_address, owner=owner,
                mint=accounts["base_mint"],
                token_program_id=accounts["base_token_program"]))
        instructions.append(template.build_instruction(
            leg=direction, amount_raw=amount, limit_amount_raw=limit))
        if tip.mode == "bundle":
            instructions.append(_tip_instruction(payer=owner, tip=tip))
        raw = _compose_unsigned_transaction(
            payer=owner, instructions=instructions,
            recent_blockhash=recent_blockhash)
        leg = BuiltLeg(direction=direction, transaction_bytes=raw,
                       amount_raw=amount, limit_raw=limit)
        keys = leg.account_keys()
        if not keys or keys[0] != owner or len(keys) != len(set(keys)):
            raise RealCostProducerError("producer_transaction_keys_invalid")
        legs[direction] = leg
    return VenueTransactions(
        venue_id=venue_id, builder_venue=builder_venue, pool_id=pool_id,
        program_ids=tuple(sorted(program_ids)),
        buy=legs["buy"], sell=legs["sell"])


# ---------------------------------------------------------------------------
# Stateful fork session (design section 3.3)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SessionRequest:
    session_id: str
    venue_id: str
    builder_venue: str
    mint: str
    owner: str
    token_program: str
    snapshot: SourceSnapshot
    transactions: VenueTransactions
    fee_schedule: FeeScheduleInput
    ata: AtaInput
    ata_address: str
    priority_buy: PriorityFeeInput
    priority_sell: PriorityFeeInput
    tip_buy: TipPolicyInput
    tip_sell: TipPolicyInput
    owner_funding_lamports: int


@dataclass(frozen=True)
class SessionLegResult:
    direction: str
    simulation_slot: int
    pre_accounts: tuple[AccountState, ...]
    post_accounts: tuple[AccountState, ...]
    pre_token_raw: int
    post_token_raw: int
    pre_quote_lamports: int
    post_quote_lamports: int
    fee_base_lamports: int
    protocol_fee_lamports: int
    creator_fee_lamports: int
    lp_fee_lamports: int
    block0_fee_lamports: int
    network_fee_lamports: int
    priority_fee_lamports: int
    rent_lamports: int
    jito_tip_lamports: int
    token_transfer_fee_raw: int


class StatefulSessionBackend(Protocol):
    """A stateful simulator the producer can drive and whose signer
    produces the detached attestation. The signing key never leaves
    the backend; the producer only ever sees its public key."""

    simulator_id: str
    simulator_build_sha256: str
    signer_pubkey: str

    def run_session(
        self, request: SessionRequest,
    ) -> tuple[SessionLegResult, SessionLegResult]:
        ...

    def sign_attestation(self, payload: Mapping[str, Any]) -> str:
        ...


def _fee_component(amount: int, bps: int) -> int:
    """Ceil basis-point fee; the formula the quote producers use."""
    if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0:
        raise RealCostProducerError("producer_fee_amount_invalid")
    if isinstance(bps, bool) or not isinstance(bps, int) or not 0 <= bps <= 10_000:
        raise RealCostProducerError("producer_fee_rate_invalid")
    return (amount * bps + 9_999) // 10_000 if amount and bps else 0


def _curve_buy_net_and_fees(
    limit: int, rates: tuple[int, int, int, int],
) -> tuple[int, tuple[int, int, int, int]]:
    """Landed curve-buy split for a max-cost limit (chain-measured).

    Issue #823 evidence (FEEMOTH buy, finalized slot 488229977): the
    program charges every fee component on the NET lamports that enter
    the curve, and the buyer's swap debit is net + fees(net), capped by
    the limit with the net maximal — the limit is a total-cost cap, not
    the fee base. Charging the components on the limit itself and
    carving them out of it (the previous model) understated the net
    reaching the curve by 77,159 lamports on a 500,000,000 limit at
    95+30 bps (net 493,750,000 modelled vs 493,827,159 landed).
    Returns (net, components); net is 0 when no positive net fits.
    """
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise RealCostProducerError("producer_fee_amount_invalid")

    def total(net: int) -> int:
        return net + sum(_fee_component(net, bps) for bps in rates)

    lo, hi = 0, limit
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if total(mid) <= limit:
            lo = mid
        else:
            hi = mid - 1
    net = lo
    return net, tuple(_fee_component(net, bps) for bps in rates)


def _patch_u64(data: bytes, offset: int, value: int) -> bytes:
    if offset < 0 or offset + 8 > len(data):
        raise RealCostProducerError("producer_account_patch_out_of_range")
    return data[:offset] + int(value).to_bytes(8, "little") + data[offset + 8:]


def _patch_i128(data: bytes, offset: int, value: int) -> bytes:
    if offset < 0 or offset + 16 > len(data):
        raise RealCostProducerError("producer_account_patch_out_of_range")
    return (data[:offset] + int(value).to_bytes(16, "little", signed=True)
            + data[offset + 16:])


def _token_amount(data: bytes) -> int:
    if len(data) < 72:
        raise RealCostProducerError("producer_token_account_truncated")
    return int.from_bytes(data[64:72], "little")


def _patch_token_account(data: bytes, *, amount: int,
                         withheld_delta: int = 0) -> bytes:
    """Patch a token account's amount (offset 64) and, for Token-2022,
    the TransferFeeAmount withheld figure, in the account's own bytes."""
    patched = _patch_u64(data, 64, amount)
    if withheld_delta:
        # Token-2022 account TLVs start after the 165-byte base account
        # and its 1-byte account-type tag; TransferFeeAmount is type 2
        # and carries exactly one u64.
        if len(data) <= 166:
            raise RealCostProducerError("producer_token2022_tlv_missing")
        offset = 166
        while offset + 4 <= len(data):
            extension_type = int.from_bytes(data[offset:offset + 2], "little")
            length = int.from_bytes(data[offset + 2:offset + 4], "little")
            value_start = offset + 4
            if value_start + length > len(data):
                raise RealCostProducerError("producer_token2022_tlv_invalid")
            if extension_type == 2:
                if length != 8:
                    raise RealCostProducerError(
                        "producer_token2022_withheld_layout_invalid")
                current = int.from_bytes(
                    data[value_start:value_start + 8], "little")
                return _patch_u64(patched, value_start, current + withheld_delta)
            offset = value_start + length
        raise RealCostProducerError("producer_token2022_withheld_extension_missing")
    return patched


# -- Token-2022 ATA creation (issue #823) --------------------------------
#
# A fresh associated token account under Token-2022 is NOT the
# classic 165-byte account: the ATA program initializes the
# ImmutableOwner account extension on every Token-2022 ATA, and
# the token program additionally requires the account extensions
# derived from the mint's own extensions -- today exactly one:
# a mint TransferFeeConfig forces a TransferFeeAmount account
# extension (withheld starts at zero). The account is the
# 165-byte base, the 1-byte account-type tag, then the TLV
# entries in initialization order. Rent is the standard
# rent-exempt minimum for the exact size, (space + 128) * 6960;
# for the classic 165-byte account that reproduces the
# long-standing 2_039_280 lamports exactly.
#
# Which mints may take this path is judged by the shared
# localnet mint policy (the repo's measured allowlist from the
# batch51/batch54 validation): inert metadata/group extensions
# and a decodable transfer-fee config are supported; anything
# else (non-transferable, interest-bearing, confidential,
# a set permanent delegate or transfer hook, a frozen default
# state, an unknown type) stays fail-closed with the original
# unsupported verdict. No approximation anywhere: an unsupported
# mint raises, it never gets a guessed layout.

_ACCOUNT_EXT_TRANSFER_FEE_AMOUNT = 2
_ACCOUNT_EXT_IMMUTABLE_OWNER = 7
_TOKEN_ACCOUNT_TYPE = 2
_RENT_EXEMPT_LAMPORTS_PER_BYTE_YEAR = 3480
_RENT_EXEMPT_YEARS = 2
_RENT_ACCOUNT_OVERHEAD_BYTES = 128


def rent_exempt_lamports(space: int) -> int:
    if isinstance(space, bool) or not isinstance(space, int) or space < 0:
        raise RealCostProducerError("producer_rent_space_invalid")
    return ((space + _RENT_ACCOUNT_OVERHEAD_BYTES)
            * _RENT_EXEMPT_LAMPORTS_PER_BYTE_YEAR * _RENT_EXEMPT_YEARS)


def token2022_ata_extensions(
    mint_data: bytes, *, mint_owner: str,
) -> tuple[tuple[int, bytes], ...]:
    """The account-extension TLVs of a fresh Token-2022 ATA for
    this mint, in initialization order (ImmutableOwner first --
    the ATA program installs it before the mint-derived set)."""
    from .token2022_localnet_policy import (
        EXT_TRANSFER_FEE_CONFIG,
        evaluate_mint_localnet_policy,
    )

    policy = evaluate_mint_localnet_policy(mint_owner, mint_data)
    if not policy.supported:
        raise RealCostProducerError(
            "producer_ata_create_token2022_unsupported")
    extensions = [(_ACCOUNT_EXT_IMMUTABLE_OWNER, b"")]
    if EXT_TRANSFER_FEE_CONFIG in policy.extension_types:
        extensions.append(
            (_ACCOUNT_EXT_TRANSFER_FEE_AMOUNT, bytes(8)))
    return tuple(extensions)


def token2022_ata_account_len(mint_data: bytes, *, mint_owner: str) -> int:
    extensions = token2022_ata_extensions(
        mint_data, mint_owner=mint_owner)
    return 165 + 1 + sum(4 + len(value) for _, value in extensions)


def build_token2022_ata_data(
    mint_data: bytes, *, mint_owner: str, mint: str, owner: str,
    amount: int,
) -> bytes:
    """Exact bytes of a freshly created Token-2022 ATA holding
    `amount`: the classic base layout (same zero-filled optional
    fields the classic synthesis uses) + account-type byte + the
    extension TLVs."""
    extensions = token2022_ata_extensions(
        mint_data, mint_owner=mint_owner)
    data = (
        bytes(Pubkey.from_string(mint))
        + bytes(Pubkey.from_string(owner))
        + amount.to_bytes(8, "little")
        + bytes(165 - 72)
        + bytes([_TOKEN_ACCOUNT_TYPE]))
    for extension_type, value in extensions:
        data += (
            extension_type.to_bytes(2, "little")
            + len(value).to_bytes(2, "little")
            + value)
    return data


def _created_ata_data(
    request: SessionRequest, state: Mapping[str, AccountState],
    *, amount: int,
) -> bytes:
    """The created ATA's bytes for this session: classic 165 for
    SPL Token, the exact Token-2022 layout for Token-2022."""
    if request.fee_schedule.token_program != "token_2022":
        return (
            bytes(Pubkey.from_string(request.mint))
            + bytes(Pubkey.from_string(request.owner))
            + amount.to_bytes(8, "little") + bytes(165 - 72))
    mint_account = state.get(request.mint)
    if mint_account is None:
        raise RealCostProducerError("producer_mint_account_missing")
    return build_token2022_ata_data(
        mint_account.data, mint_owner=mint_account.owner,
        mint=request.mint, owner=request.owner, amount=amount)


class ReferenceForkSimulator:
    """In-process stateful fork simulator over the source snapshot.

    Applies the venue programs' swap semantics sequentially (BUY then
    SELL, one session) to the snapshot's real account bytes. The owner
    account is funded inside the fork only (``owner_funding_lamports``);
    every other account starts from its dual-RPC observed mainnet
    state. Deterministic: the same snapshot and request always produce
    the same trace, which is what makes the attestation meaningful.
    """

    def __init__(self, keypair: Keypair):
        self._keypair = keypair
        self.simulator_id = SIMULATOR_ID
        self.simulator_build_sha256 = simulator_build_sha256()

    @property
    def signer_pubkey(self) -> str:
        return str(self._keypair.pubkey())

    def sign_attestation(self, payload: Mapping[str, Any]) -> str:
        signed_bytes = json.dumps(
            payload, sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        ).encode("utf-8")
        return str(self._keypair.sign_message(signed_bytes))

    def run_session(
        self, request: SessionRequest,
    ) -> tuple[SessionLegResult, SessionLegResult]:
        if request.builder_venue == "pump":
            return self._run_curve(request)
        if request.builder_venue == "pumpswap":
            return self._run_pumpswap(request)
        raise RealCostProducerError("producer_session_venue_not_implemented")

    # -- shared state handling -------------------------------------------

    def _initial_state(
        self, request: SessionRequest,
    ) -> tuple[dict[str, AccountState], list[str]]:
        addresses: list[str] = []
        for leg in (request.transactions.buy, request.transactions.sell):
            for key in leg.account_keys():
                if key not in addresses:
                    addresses.append(key)
        state: dict[str, AccountState] = {}
        for address in addresses:
            account = request.snapshot.account(address)
            if account is None:
                raise RealCostProducerError(
                    "producer_snapshot_account_missing_for_transaction")
            state[address] = account
        owner_account = state[request.owner]
        state[request.owner] = AccountState(
            address=request.owner, owner=SYSTEM_PROGRAM,
            lamports=request.owner_funding_lamports, data=owner_account.data)
        return state, addresses

    def _leg_accounts(
        self, state: Mapping[str, AccountState], addresses: list[str],
        *, exclude: str | None = None,
    ) -> tuple[AccountState, ...]:
        return tuple(
            state[address] for address in addresses if address != exclude)

    def _network_fee(self, leg: BuiltLeg) -> int:
        return BASE_FEE_LAMPORTS_PER_SIGNATURE * leg.signature_count

    def _transfer_fee_config(self, request: SessionRequest):
        if request.fee_schedule.token_program != "token_2022":
            return None
        from .pump_account_decoders import TransferFee

        return TransferFee(
            request.fee_schedule.token_fee_epoch or 0,
            request.fee_schedule.transfer_fee_max_raw,
            request.fee_schedule.transfer_fee_basis_points)

    # -- bonding curve ----------------------------------------------------

    def _run_curve(
        self, request: SessionRequest,
    ) -> tuple[SessionLegResult, SessionLegResult]:
        from .pump_account_decoders import calculate_transfer_fee
        from .pumpfun_curve_quotes import decode_curve_raw

        schedule = request.fee_schedule
        accounts = request.transactions
        buy_leg, sell_leg = accounts.buy, accounts.sell
        state, addresses = self._initial_state(request)
        slot = request.snapshot.provider_slots[0]
        curve_address = accounts.pool_id
        base_ata = request.ata_address
        # The pinned curve account map names the curve's own ATAs.
        curve_snapshot = request.snapshot
        curve_account = state[curve_address]
        curve_state = decode_curve_raw(
            request.mint, curve_address, slot,
            curve_account.owner, curve_account.data)
        if curve_state.complete or curve_state.quote_mint is not None:
            raise RealCostProducerError("producer_curve_not_supported")
        transfer_config = self._transfer_fee_config(request)
        # Locate the curve's token/quote ATAs inside the transaction keys:
        # they are the snapshot token accounts owned by the curve.
        curve_base_ata = curve_quote_ata = None
        for address in addresses:
            account = state[address]
            if account.owner in TOKEN_PROGRAM_IDS.values() and len(account.data) >= 72:
                try:
                    account_mint = str(Pubkey.from_bytes(account.data[0:32]))
                    account_owner = str(Pubkey.from_bytes(account.data[32:64]))
                except Exception:
                    continue
                if account_owner == curve_address and account_mint == request.mint:
                    curve_base_ata = address
                elif account_owner == curve_address and account_mint != request.mint:
                    curve_quote_ata = address
        if curve_base_ata is None or curve_quote_ata is None:
            raise RealCostProducerError("producer_curve_vault_accounts_missing")

        ata_create = request.ata.state == "create"
        pre_ata_amount = 0 if ata_create else _token_amount(state[base_ata].data)

        def venue_fees(base: int) -> tuple[int, int, int, int]:
            return (
                _fee_component(base, schedule.protocol_fee_bps),
                _fee_component(base, schedule.creator_fee_bps),
                _fee_component(base, schedule.lp_fee_bps),
                _fee_component(base, schedule.block0_fee_bps),
            )

        # ---- BUY ----
        # The limit is a total-cost cap: on chain the fee components
        # are charged on the net that enters the curve, so the net is
        # solved from the limit (see _curve_buy_net_and_fees).
        quote_limit = buy_leg.limit_raw
        pool_quote_in, (protocol, creator, lp, block0) = (
            _curve_buy_net_and_fees(quote_limit, (
                schedule.protocol_fee_bps, schedule.creator_fee_bps,
                schedule.lp_fee_bps, schedule.block0_fee_bps)))
        if pool_quote_in <= 0:
            raise RealCostProducerError("producer_curve_buy_fees_exceed_input")
        buy_total_cost = pool_quote_in + protocol + creator + lp + block0
        vt, vq = curve_state.virtual_token_reserves, curve_state.virtual_quote_reserves
        k = vt * vq
        post_vq = vq + pool_quote_in
        post_vt = (k + post_vq - 1) // post_vq
        gross_tokens = vt - post_vt
        if gross_tokens <= 0 or gross_tokens > curve_state.real_token_reserves:
            raise RealCostProducerError("producer_curve_insufficient_real_tokens")
        if buy_leg.amount_raw != gross_tokens:
            raise RealCostProducerError(
                "producer_session_buy_amount_mismatch")
        buy_transfer = (
            calculate_transfer_fee(gross_tokens, transfer_config)
            if transfer_config is not None else 0)
        received = gross_tokens - buy_transfer
        if received <= 0:
            raise RealCostProducerError("producer_curve_buy_output_invalid")
        buy_network = self._network_fee(buy_leg)
        buy_priority = request.priority_buy.fee_for_consumed(
            SIMULATED_COMPUTE_UNITS[("pump", "buy")])
        buy_rent = request.ata.rent_lamports if ata_create else 0
        buy_tip = request.tip_buy.tip_lamports
        owner_pre = state[request.owner]
        buy_pre_accounts = self._leg_accounts(
            state, addresses, exclude=base_ata if ata_create else None)
        post_buy_quote = (
            owner_pre.lamports - buy_total_cost - buy_network - buy_priority
            - buy_rent - buy_tip)
        if post_buy_quote < 0:
            raise RealCostProducerError("producer_fork_owner_underfunded")
        state[request.owner] = owner_pre.with_state(lamports=post_buy_quote)
        curve_data = curve_account.data
        for offset, value in (
            (8, post_vt), (16, post_vq),
            (24, curve_state.real_token_reserves - gross_tokens),
            (32, curve_state.real_quote_reserves + pool_quote_in),
        ):
            curve_data = _patch_u64(curve_data, offset, value)
        state[curve_address] = state[curve_address].with_state(data=curve_data)
        base_vault = state[curve_base_ata]
        state[curve_base_ata] = base_vault.with_state(data=_patch_token_account(
            base_vault.data, amount=_token_amount(base_vault.data) - gross_tokens))
        quote_vault = state[curve_quote_ata]
        state[curve_quote_ata] = quote_vault.with_state(data=_patch_token_account(
            quote_vault.data, amount=_token_amount(quote_vault.data) + pool_quote_in))
        if ata_create:
            ata_data = _created_ata_data(request, state, amount=received)
            state[base_ata] = AccountState(
                address=base_ata, owner=TOKEN_PROGRAM_IDS[schedule.token_program],
                lamports=buy_rent, data=ata_data)
        else:
            ata_account = state[base_ata]
            state[base_ata] = ata_account.with_state(data=_patch_token_account(
                ata_account.data, amount=pre_ata_amount + received,
                withheld_delta=buy_transfer))
        buy_post_accounts = self._leg_accounts(state, addresses)
        buy_result = SessionLegResult(
            direction="buy", simulation_slot=slot,
            pre_accounts=buy_pre_accounts, post_accounts=buy_post_accounts,
            pre_token_raw=pre_ata_amount, post_token_raw=pre_ata_amount + received,
            pre_quote_lamports=owner_pre.lamports,
            post_quote_lamports=post_buy_quote,
            fee_base_lamports=pool_quote_in,
            protocol_fee_lamports=protocol, creator_fee_lamports=creator,
            lp_fee_lamports=lp, block0_fee_lamports=block0,
            network_fee_lamports=buy_network, priority_fee_lamports=buy_priority,
            rent_lamports=buy_rent, jito_tip_lamports=buy_tip,
            token_transfer_fee_raw=buy_transfer)

        # ---- SELL (exact quantity received by the BUY) ----
        if sell_leg.amount_raw != received:
            raise RealCostProducerError(
                "producer_session_sell_amount_mismatch")
        sell_transfer = (
            calculate_transfer_fee(received, transfer_config)
            if transfer_config is not None else 0)
        pool_token_in = received - sell_transfer
        if pool_token_in <= 0:
            raise RealCostProducerError("producer_curve_sell_input_invalid")
        post_sell_vt = post_vt + pool_token_in
        post_sell_vq = (k + post_sell_vt - 1) // post_sell_vt
        gross_sell = post_vq - post_sell_vq
        if gross_sell <= 0:
            raise RealCostProducerError("producer_curve_sell_output_invalid")
        s_protocol, s_creator, s_lp, s_block0 = venue_fees(gross_sell)
        net_sell = gross_sell - (s_protocol + s_creator + s_lp + s_block0)
        if net_sell <= 0 or sell_leg.limit_raw != net_sell:
            raise RealCostProducerError(
                "producer_session_sell_limit_mismatch")
        sell_network = self._network_fee(sell_leg)
        sell_priority = request.priority_sell.fee_for_consumed(
            SIMULATED_COMPUTE_UNITS[("pump", "sell")])
        sell_tip = request.tip_sell.tip_lamports
        sell_pre_accounts = buy_post_accounts
        owner_mid = state[request.owner]
        post_sell_quote = (
            owner_mid.lamports + net_sell - sell_network - sell_priority - sell_tip)
        state[request.owner] = owner_mid.with_state(lamports=post_sell_quote)
        curve_data = state[curve_address].data
        for offset, value in (
            (8, post_sell_vt), (16, post_sell_vq),
            (24, curve_state.real_token_reserves - gross_tokens + pool_token_in),
            (32, curve_state.real_quote_reserves + pool_quote_in - gross_sell),
        ):
            curve_data = _patch_u64(curve_data, offset, value)
        state[curve_address] = state[curve_address].with_state(data=curve_data)
        base_vault = state[curve_base_ata]
        state[curve_base_ata] = base_vault.with_state(data=_patch_token_account(
            base_vault.data, amount=_token_amount(base_vault.data) + pool_token_in,
            withheld_delta=sell_transfer))
        quote_vault = state[curve_quote_ata]
        state[curve_quote_ata] = quote_vault.with_state(data=_patch_token_account(
            quote_vault.data, amount=_token_amount(quote_vault.data) - gross_sell))
        ata_account = state[base_ata]
        state[base_ata] = ata_account.with_state(data=_patch_token_account(
            ata_account.data, amount=pre_ata_amount))
        sell_post_accounts = self._leg_accounts(state, addresses)
        sell_result = SessionLegResult(
            direction="sell", simulation_slot=slot,
            pre_accounts=sell_pre_accounts, post_accounts=sell_post_accounts,
            pre_token_raw=pre_ata_amount + received,
            post_token_raw=pre_ata_amount,
            pre_quote_lamports=owner_mid.lamports,
            post_quote_lamports=post_sell_quote,
            fee_base_lamports=gross_sell,
            protocol_fee_lamports=s_protocol, creator_fee_lamports=s_creator,
            lp_fee_lamports=s_lp, block0_fee_lamports=s_block0,
            network_fee_lamports=sell_network,
            priority_fee_lamports=sell_priority,
            rent_lamports=0, jito_tip_lamports=sell_tip,
            token_transfer_fee_raw=sell_transfer)
        return buy_result, sell_result

    # -- PumpSwap AMM ------------------------------------------------------

    def _run_pumpswap(
        self, request: SessionRequest,
    ) -> tuple[SessionLegResult, SessionLegResult]:
        from .pump_account_decoders import (
            calculate_transfer_fee, decode_pumpswap_pool, decode_pumpswap_vault,
        )

        schedule = request.fee_schedule
        accounts = request.transactions
        buy_leg, sell_leg = accounts.buy, accounts.sell
        state, addresses = self._initial_state(request)
        slot = request.snapshot.provider_slots[0]
        pool_address = accounts.pool_id
        base_ata = request.ata_address
        pool_account = state[pool_address]
        pool_state = decode_pumpswap_pool(
            pool_account.data, actual_owner=pool_account.owner,
            address=pool_address, expected_base_mint=request.mint)
        if pool_state.is_mayhem_mode or pool_state.is_cashback_coin:
            raise RealCostProducerError("producer_pumpswap_special_mode_unsupported")
        base_vault_address, quote_vault_address = (
            pool_state.base_vault, pool_state.quote_vault)
        for vault_address in (base_vault_address, quote_vault_address):
            if vault_address not in state:
                raise RealCostProducerError(
                    "producer_pumpswap_vault_account_missing")
        base_vault_state = decode_pumpswap_vault(
            state[base_vault_address].data,
            actual_owner=state[base_vault_address].owner,
            expected_mint=request.mint, expected_authority=pool_address)
        quote_vault_state = decode_pumpswap_vault(
            state[quote_vault_address].data,
            actual_owner=state[quote_vault_address].owner,
            expected_mint=pool_state.quote_mint,
            expected_authority=pool_address)
        transfer_config = self._transfer_fee_config(request)
        ata_create = request.ata.state == "create"
        pre_ata_amount = 0 if ata_create else _token_amount(state[base_ata].data)

        amounts = _pumpswap_amounts(
            pool_state, base_vault_state.amount_raw,
            quote_vault_state.amount_raw, schedule, buy_leg.limit_raw,
            transfer_config)
        gross_tokens = amounts["gross_tokens"]
        received = amounts["received"]

        def patch_pool(data: bytes, *, virtual: int, protocol_fees: int,
                       creator_fees: int) -> bytes:
            data = _patch_i128(data, 245, virtual)
            data = _patch_u64(data, 271, protocol_fees)
            return _patch_u64(data, 279, creator_fees)

        # ---- BUY ----
        if buy_leg.amount_raw != gross_tokens:
            raise RealCostProducerError(
                "producer_session_buy_amount_mismatch")
        buy_network = self._network_fee(buy_leg)
        buy_priority = request.priority_buy.fee_for_consumed(
            SIMULATED_COMPUTE_UNITS[("pumpswap", "buy")])
        buy_rent = request.ata.rent_lamports if ata_create else 0
        buy_tip = request.tip_buy.tip_lamports
        owner_pre = state[request.owner]
        buy_pre_accounts = self._leg_accounts(
            state, addresses, exclude=base_ata if ata_create else None)
        post_buy_quote = (
            owner_pre.lamports - buy_leg.limit_raw - buy_network
            - buy_priority - buy_rent - buy_tip)
        if post_buy_quote < 0:
            raise RealCostProducerError("producer_fork_owner_underfunded")
        state[request.owner] = owner_pre.with_state(lamports=post_buy_quote)
        state[pool_address] = state[pool_address].with_state(data=patch_pool(
            pool_account.data,
            virtual=(pool_state.virtual_quote_reserves
                     - amounts["buy_protocol"] - amounts["buy_creator"]),
            protocol_fees=pool_state.protocol_fees + amounts["buy_protocol"],
            creator_fees=pool_state.creator_fees + amounts["buy_creator"]))
        vault = state[base_vault_address]
        state[base_vault_address] = vault.with_state(data=_patch_token_account(
            vault.data, amount=base_vault_state.amount_raw - gross_tokens))
        vault = state[quote_vault_address]
        state[quote_vault_address] = vault.with_state(data=_patch_token_account(
            vault.data,
            amount=quote_vault_state.amount_raw + buy_leg.limit_raw))
        if ata_create:
            ata_data = _created_ata_data(request, state, amount=received)
            state[base_ata] = AccountState(
                address=base_ata, owner=TOKEN_PROGRAM_IDS[schedule.token_program],
                lamports=buy_rent, data=ata_data)
        else:
            ata_account = state[base_ata]
            state[base_ata] = ata_account.with_state(data=_patch_token_account(
                ata_account.data, amount=pre_ata_amount + received,
                withheld_delta=amounts["buy_transfer"]))
        buy_post_accounts = self._leg_accounts(state, addresses)
        buy_result = SessionLegResult(
            direction="buy", simulation_slot=slot,
            pre_accounts=buy_pre_accounts, post_accounts=buy_post_accounts,
            pre_token_raw=pre_ata_amount, post_token_raw=pre_ata_amount + received,
            pre_quote_lamports=owner_pre.lamports,
            post_quote_lamports=post_buy_quote,
            fee_base_lamports=buy_leg.limit_raw,
            protocol_fee_lamports=amounts["buy_protocol"],
            creator_fee_lamports=amounts["buy_creator"],
            lp_fee_lamports=amounts["buy_lp"], block0_fee_lamports=0,
            network_fee_lamports=buy_network, priority_fee_lamports=buy_priority,
            rent_lamports=buy_rent, jito_tip_lamports=buy_tip,
            token_transfer_fee_raw=amounts["buy_transfer"])

        # ---- SELL (exact quantity received by the BUY) ----
        if sell_leg.amount_raw != received:
            raise RealCostProducerError(
                "producer_session_sell_amount_mismatch")
        if sell_leg.limit_raw != amounts["net_sell"]:
            raise RealCostProducerError(
                "producer_session_sell_limit_mismatch")
        sell_network = self._network_fee(sell_leg)
        sell_priority = request.priority_sell.fee_for_consumed(
            SIMULATED_COMPUTE_UNITS[("pumpswap", "sell")])
        sell_tip = request.tip_sell.tip_lamports
        sell_pre_accounts = buy_post_accounts
        owner_mid = state[request.owner]
        post_sell_quote = (
            owner_mid.lamports + amounts["net_sell"] - sell_network
            - sell_priority - sell_tip)
        state[request.owner] = owner_mid.with_state(lamports=post_sell_quote)
        pool_mid = state[pool_address]
        state[pool_address] = pool_mid.with_state(data=patch_pool(
            pool_mid.data,
            virtual=(pool_state.virtual_quote_reserves
                     - amounts["buy_protocol"] - amounts["buy_creator"]
                     - amounts["sell_protocol"] - amounts["sell_creator"]),
            protocol_fees=(pool_state.protocol_fees + amounts["buy_protocol"]
                           + amounts["sell_protocol"]),
            creator_fees=(pool_state.creator_fees + amounts["buy_creator"]
                          + amounts["sell_creator"])))
        vault = state[base_vault_address]
        state[base_vault_address] = vault.with_state(data=_patch_token_account(
            vault.data,
            amount=(base_vault_state.amount_raw - gross_tokens
                    + amounts["pool_token_in"])))
        vault = state[quote_vault_address]
        state[quote_vault_address] = vault.with_state(data=_patch_token_account(
            vault.data,
            amount=(quote_vault_state.amount_raw + buy_leg.limit_raw
                    - amounts["net_sell"])))
        ata_account = state[base_ata]
        state[base_ata] = ata_account.with_state(data=_patch_token_account(
            ata_account.data, amount=pre_ata_amount,
            withheld_delta=amounts["sell_transfer"]))
        sell_post_accounts = self._leg_accounts(state, addresses)
        sell_result = SessionLegResult(
            direction="sell", simulation_slot=slot,
            pre_accounts=sell_pre_accounts, post_accounts=sell_post_accounts,
            pre_token_raw=pre_ata_amount + received,
            post_token_raw=pre_ata_amount,
            pre_quote_lamports=owner_mid.lamports,
            post_quote_lamports=post_sell_quote,
            fee_base_lamports=amounts["gross_sell"],
            protocol_fee_lamports=amounts["sell_protocol"],
            creator_fee_lamports=amounts["sell_creator"],
            lp_fee_lamports=amounts["sell_lp"], block0_fee_lamports=0,
            network_fee_lamports=sell_network,
            priority_fee_lamports=sell_priority,
            rent_lamports=0, jito_tip_lamports=sell_tip,
            token_transfer_fee_raw=amounts["sell_transfer"])
        return buy_result, sell_result


# ---------------------------------------------------------------------------
# Authenticated assembly (the evidence only exists as producer output)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProducedEvidence:
    """A complete evidence package, constructed only by this module.

    ``evidence_payload()`` is the in-process hand-off to the readiness
    gate (design section 3.4 layer 1); the only form that may persist
    or cross a process boundary is the HMAC envelope.
    """

    _payload: dict[str, Any] = field(repr=False)
    simulator_pubkey: str
    session_id: str
    venue_id: str
    mint: str
    owner: str

    def evidence_payload(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._payload, default=str))

    def assess(self, *, now: datetime | None = None,
               max_age_ms: int = 3_000) -> MainnetExecutionEvidence:
        from .mainnet_execution_evidence import assess_mainnet_execution_evidence

        return assess_mainnet_execution_evidence(
            self._payload, now=now, max_age_ms=max_age_ms,
            trusted_simulator_pubkey=self.simulator_pubkey)

    def seal_envelope(self, secret: bytes) -> dict[str, Any]:
        # Seal the normalised payload: the raw in-process payload carries
        # datetime objects, which the canonical envelope encoding rejects.
        # The envelope must cover exactly the form that may persist or
        # cross a process boundary (evidence_payload()).
        return seal_manifest_envelope(self.evidence_payload(), secret)


def _sorted_entries(accounts: tuple[AccountState, ...]) -> list[dict[str, Any]]:
    entries = [account.manifest_entry() for account in accounts]
    return sorted(entries, key=lambda entry: entry["address"])


def assemble_evidence(
    *, mint: str, owner: str, blockhash: BlockhashObservation,
    snapshot: SourceSnapshot, fee_schedule: FeeScheduleInput, ata: AtaInput,
    ata_address: str, tip_buy: TipPolicyInput, tip_sell: TipPolicyInput,
    priority_buy: PriorityFeeInput, priority_sell: PriorityFeeInput,
    transactions: VenueTransactions, session_id: str,
    legs: tuple[SessionLegResult, SessionLegResult],
    backend: StatefulSessionBackend, observed_at: datetime,
) -> ProducedEvidence:
    """Assemble and cross-check the full evidence package; fail closed.

    Every figure the contract will recompute is first recomputed here
    from independent inputs (fee schedule rates, builder intent,
    session trace), so an inconsistent package is never emitted.
    """
    if len(session_id) < 16 or len(session_id) > 128:
        raise RealCostProducerError("producer_session_id_invalid")
    buy_result, sell_result = legs
    if buy_result.post_accounts != sell_result.pre_accounts:
        raise RealCostProducerError("producer_session_state_discontinuity")
    if (sell_result.pre_token_raw != buy_result.post_token_raw
            or sell_result.pre_quote_lamports != buy_result.post_quote_lamports):
        raise RealCostProducerError("producer_session_balance_discontinuity")
    provider_ids = tuple(snapshot.provider_ids)
    legs_out: dict[str, Any] = {}
    manifest_legs: dict[str, Any] = {}
    for direction, result, tip, priority in (
        ("buy", buy_result, tip_buy, priority_buy),
        ("sell", sell_result, tip_sell, priority_sell),
    ):
        built = transactions.leg(direction)
        for name, bps in (
            ("protocol", fee_schedule.protocol_fee_bps),
            ("creator", fee_schedule.creator_fee_bps),
            ("lp", fee_schedule.lp_fee_bps),
            ("block0", fee_schedule.block0_fee_bps),
        ):
            reported = getattr(result, f"{name}_fee_lamports")
            if reported != _fee_component(result.fee_base_lamports, bps):
                raise RealCostProducerError(
                    f"producer_{direction}_{name}_fee_schedule_mismatch")
        expected_priority = priority.fee_for_consumed(
            SIMULATED_COMPUTE_UNITS[(transactions.builder_venue, direction)])
        if result.priority_fee_lamports != expected_priority:
            raise RealCostProducerError(
                f"producer_{direction}_priority_fee_mismatch")
        if result.network_fee_lamports != (
                BASE_FEE_LAMPORTS_PER_SIGNATURE * built.signature_count):
            raise RealCostProducerError(
                f"producer_{direction}_network_fee_mismatch")
        expected_rent = (
            ata.rent_lamports if direction == "buy" and ata.state == "create"
            else 0)
        if result.rent_lamports != expected_rent:
            raise RealCostProducerError(f"producer_{direction}_rent_mismatch")
        if result.jito_tip_lamports != tip.tip_lamports:
            raise RealCostProducerError(f"producer_{direction}_tip_mismatch")
        route = {
            "direction": direction,
            "venue_id": transactions.venue_id,
            "pool_id": transactions.pool_id,
            "program_ids": list(transactions.program_ids),
            "mint": mint,
            "owner": owner,
            "expected_token_delta_raw": (
                result.post_token_raw - result.pre_token_raw),
            "expected_quote_delta_lamports": (
                result.post_quote_lamports - result.pre_quote_lamports),
            "expected_transfer_fee_raw": result.token_transfer_fee_raw,
            "ata_address": ata_address,
            "token_program": fee_schedule.token_program,
        }
        route_digest = _canonical_digest("route", route)
        material = {
            "token_program": fee_schedule.token_program,
            "protocol_fee_bps": fee_schedule.protocol_fee_bps,
            "creator_fee_bps": fee_schedule.creator_fee_bps,
            "lp_fee_bps": fee_schedule.lp_fee_bps,
            "block0_fee_bps": fee_schedule.block0_fee_bps,
            "protocol_fee_lamports": result.protocol_fee_lamports,
            "creator_fee_lamports": result.creator_fee_lamports,
            "lp_fee_lamports": result.lp_fee_lamports,
            "block0_fee_lamports": result.block0_fee_lamports,
            "source_slot": fee_schedule.source_slot,
            "provider_ids": sorted(fee_schedule.provider_ids),
            "token_fee_epoch": fee_schedule.token_fee_epoch,
            "transfer_fee_basis_points": fee_schedule.transfer_fee_basis_points,
            "transfer_fee_max_raw": fee_schedule.transfer_fee_max_raw,
        }
        schedule_digest = _canonical_digest("fee_schedule", material)
        schedule: dict[str, Any] = {
            "complete": True,
            "account_digest": schedule_digest,
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": list(fee_schedule.provider_ids),
            "provider_slots": list(fee_schedule.provider_slots),
            "token_program": fee_schedule.token_program,
            "protocol_fee_lamports": result.protocol_fee_lamports,
            "creator_fee_lamports": result.creator_fee_lamports,
            "lp_fee_lamports": result.lp_fee_lamports,
            "block0_fee_lamports": result.block0_fee_lamports,
            "source_slot": fee_schedule.source_slot,
            "observed_slot": fee_schedule.observed_slot,
            "max_slot_age": fee_schedule.max_slot_age,
            "observed_at": fee_schedule.observed_at,
            "protocol_fee_bps": fee_schedule.protocol_fee_bps,
            "creator_fee_bps": fee_schedule.creator_fee_bps,
            "lp_fee_bps": fee_schedule.lp_fee_bps,
            "block0_fee_bps": fee_schedule.block0_fee_bps,
        }
        if fee_schedule.token_program == "token_2022":
            transfer_config = {
                "token_program": "token_2022",
                "token_fee_epoch": fee_schedule.token_fee_epoch,
                "transfer_fee_basis_points": fee_schedule.transfer_fee_basis_points,
                "transfer_fee_max_raw": fee_schedule.transfer_fee_max_raw,
            }
            schedule.update({
                "token_fee_epoch": fee_schedule.token_fee_epoch,
                "transfer_fee_config_digest": _canonical_digest(
                    "transfer_fee_config", transfer_config),
                "transfer_fee_basis_points": fee_schedule.transfer_fee_basis_points,
                "transfer_fee_max_raw": fee_schedule.transfer_fee_max_raw,
            })
        pre_entries = _sorted_entries(result.pre_accounts)
        post_entries = _sorted_entries(result.post_accounts)
        pre_digest = _canonical_digest("account_state", pre_entries)
        post_digest = _canonical_digest("account_state", post_entries)
        simulation = {
            "status": "success",
            "err": None,
            "stateful_execution": True,
            "stateful_execution_mode": "sequential_fork",
            "simulator_id": backend.simulator_id,
            "stateful_session_id": session_id,
            "state_transition_index": 0 if direction == "buy" else 1,
            "state_transition_count": 2,
            "transaction_sha256": built.transaction_sha256,
            "route_fingerprint_sha256": route_digest,
            "rpc_total_fee_lamports": (
                result.network_fee_lamports + result.priority_fee_lamports),
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": list(provider_ids),
            "provider_slots": list(snapshot.provider_slots),
            "observed_at": observed_at,
            "simulation_slot": result.simulation_slot,
            "pre_state_sha256": pre_digest,
            "post_state_sha256": post_digest,
            "pre_token_raw": result.pre_token_raw,
            "post_token_raw": result.post_token_raw,
            "pre_quote_lamports": result.pre_quote_lamports,
            "post_quote_lamports": result.post_quote_lamports,
            "protocol_fee_lamports": result.protocol_fee_lamports,
            "creator_fee_lamports": result.creator_fee_lamports,
            "lp_fee_lamports": result.lp_fee_lamports,
            "block0_fee_lamports": result.block0_fee_lamports,
            "network_fee_lamports": result.network_fee_lamports,
            "priority_fee_lamports": result.priority_fee_lamports,
            "rent_lamports": result.rent_lamports,
            "jito_tip_lamports": result.jito_tip_lamports,
            "token_transfer_fee_raw": result.token_transfer_fee_raw,
            "fee_schedule_digest": schedule_digest,
        }
        ata_section = {
            "state": ata.state if direction == "buy" else "existing",
            "account_state_verified": True,
            "rent_lamports": ata.rent_lamports if direction == "buy" else 0,
            "address": ata_address,
            "observed_at": ata.observed_at,
            "owner": owner,
            "mint": mint,
            "token_program": fee_schedule.token_program,
        }
        tip_policy: dict[str, Any] = {"mode": tip.mode, "explicit": True}
        manifest_leg: dict[str, Any] = {
            "transaction_bytes_base64": base64.b64encode(
                built.transaction_bytes).decode("ascii"),
            "route": route,
            "pre_accounts": pre_entries,
            "post_accounts": post_entries,
            "fee_schedule": material,
            "transaction_account_keys": list(built.account_keys()),
            "resolved_lookup_tables": {},
        }
        if tip.mode == "bundle":
            tip_policy["bundle_sha256"] = built.transaction_sha256
            manifest_leg["jito_bundle_bytes_base64"] = base64.b64encode(
                built.transaction_bytes).decode("ascii")
        legs_out[direction] = {
            "mint": mint,
            "owner": owner,
            "route_bound": True,
            "route_fingerprint_sha256": route_digest,
            "transaction_sha256": built.transaction_sha256,
            "observed_at": observed_at,
            "blockhash": blockhash.section(),
            "expected_token_delta_raw": route["expected_token_delta_raw"],
            "expected_quote_delta_lamports": route["expected_quote_delta_lamports"],
            "expected_transfer_fee_raw": result.token_transfer_fee_raw,
            "fee_schedule": schedule,
            "ata": ata_section,
            "jito_tip_policy": tip_policy,
            "simulation": simulation,
        }
        manifest_legs[direction] = manifest_leg
    context = {
        "cluster": "mainnet-beta",
        "genesis_hash": MAINNET_GENESIS_HASH,
        "mint": mint,
        "owner": owner,
        "session_id": session_id,
    }
    context_digest = _canonical_digest("stateful_context", context)
    transitions = []
    for index, direction in enumerate(("buy", "sell")):
        simulation = legs_out[direction]["simulation"]
        transitions.append({
            "index": index,
            "direction": direction,
            "transaction_sha256": simulation["transaction_sha256"],
            "pre_state_sha256": simulation["pre_state_sha256"],
            "post_state_sha256": simulation["post_state_sha256"],
            "pre_token_raw": simulation["pre_token_raw"],
            "post_token_raw": simulation["post_token_raw"],
            "pre_quote_lamports": simulation["pre_quote_lamports"],
            "post_quote_lamports": simulation["post_quote_lamports"],
        })
        simulation["stateful_context_sha256"] = context_digest
    trace = {"session_id": session_id, "mode": "sequential_fork",
             "transitions": transitions}
    trace_digest = _canonical_digest("stateful_trace", trace)
    for direction in ("buy", "sell"):
        legs_out[direction]["simulation"]["stateful_trace_sha256"] = trace_digest
    account_set = sorted(
        entry["address"] for entry in manifest_legs["buy"]["pre_accounts"])
    account_set_digest = _canonical_digest("stateful_account_set", account_set)
    lookup_digest = _canonical_digest(
        "stateful_lookup_tables", {"buy": {}, "sell": {}})
    source_attestations = [
        {
            "provider_id": provider_id,
            "transport": "https",
            "genesis_hash": MAINNET_GENESIS_HASH,
            "account_set_sha256": account_set_digest,
            "lookup_tables_sha256": lookup_digest,
            "observed_slot": snapshot.provider_slots[index],
            "observed_at": observed_at,
        }
        for index, provider_id in enumerate(provider_ids)
    ]
    attestation_payload = {
        "schema_version": 1,
        "execution_environment": "mainnet_fork",
        "source_genesis_hash": MAINNET_GENESIS_HASH,
        "stateful_session_id": session_id,
        "context_sha256": context_digest,
        "trace_sha256": trace_digest,
        "simulator_build_sha256": backend.simulator_build_sha256,
        "fork_snapshot_sha256": account_set_digest,
        "lookup_tables_sha256": lookup_digest,
        "simulator_id": backend.simulator_id,
        "signer_pubkey": backend.signer_pubkey,
        "observed_at": observed_at.isoformat(),
    }
    attestation = {
        **attestation_payload,
        "signature_base58": backend.sign_attestation(attestation_payload),
    }
    payload = {
        "cluster": "mainnet-beta",
        "genesis_hash": MAINNET_GENESIS_HASH,
        "providers": [
            {"provider_id": provider_id,
             "genesis_hash": MAINNET_GENESIS_HASH, "transport": "https"}
            for provider_id in provider_ids
        ],
        "mint": mint,
        "owner": owner,
        "buy": legs_out["buy"],
        "sell": legs_out["sell"],
        "manifest": {
            "version": 1,
            "venue": {
                "venue_id": transactions.venue_id,
                "pool_id": transactions.pool_id,
                "program_ids": list(transactions.program_ids),
            },
            "context": context,
            "trace": trace,
            "legs": manifest_legs,
        },
        "stateful_source_attestations": source_attestations,
        "stateful_simulator_attestation": attestation,
    }
    return ProducedEvidence(
        _payload=payload, simulator_pubkey=backend.signer_pubkey,
        session_id=session_id, venue_id=transactions.venue_id,
        mint=mint, owner=owner)


# ---------------------------------------------------------------------------
# Dual-RPC observation (the fork's source snapshot, from mainnet)
# ---------------------------------------------------------------------------


# The strictest provider in the production pair (publicnode's free
# gateway) rejects getMultipleAccounts batches above 10 accounts with
# a 403, although the Solana API allows 100. Snapshot observation
# therefore chunks to this limit for every provider; chunking does not
# change the agreement semantics (finalized state is immutable and
# every account is still compared exactly across both providers).
RPC_ACCOUNTS_BATCH_LIMIT = 10


async def _rpc(session, provider: ProviderDescriptor, method: str,
               params: list) -> Any:
    import aiohttp

    headers = {}
    if provider.bearer_token:
        headers["Authorization"] = f"Bearer {provider.bearer_token}"
    try:
        async with session.post(
            provider.url,
            json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            headers=headers,
        ) as response:
            response.raise_for_status()
            body = await response.json()
    except aiohttp.ClientError:
        raise RealCostProducerError(f"producer_rpc_{method}_failed") from None
    if not isinstance(body, dict) or body.get("error") or "result" not in body:
        raise RealCostProducerError(f"producer_rpc_{method}_failed")
    return body["result"]


async def _check_genesis(session, providers) -> None:
    for provider in providers:
        genesis = await _rpc(session, provider, "getGenesisHash", [])
        if genesis != MAINNET_GENESIS_HASH:
            raise RealCostProducerError("producer_provider_genesis_mismatch")


async def observe_blockhash(
    providers: tuple[ProviderDescriptor, ProviderDescriptor], *,
    minimum_remaining_blocks: int = 5,
) -> BlockhashObservation:
    import aiohttp

    _integer(minimum_remaining_blocks, "minimum_remaining_blocks", minimum=1)
    async with aiohttp.ClientSession() as session:
        await _check_genesis(session, providers)
        heights: list[int] = []
        blockhash = last_valid = None
        for index, provider in enumerate(providers):
            latest = await _rpc(session, provider, "getLatestBlockhash",
                                [{"commitment": "finalized"}])
            height = await _rpc(session, provider, "getBlockHeight",
                                [{"commitment": "finalized"}])
            if not isinstance(height, int) or isinstance(height, bool) or height <= 0:
                raise RealCostProducerError("producer_block_height_invalid")
            heights.append(height)
            if index == 0:
                value = latest.get("value") if isinstance(latest, dict) else None
                if not isinstance(value, dict):
                    raise RealCostProducerError("producer_blockhash_missing")
                blockhash = value.get("blockhash")
                last_valid = value.get("lastValidBlockHeight")
                if not isinstance(blockhash, str) or not isinstance(last_valid, int):
                    raise RealCostProducerError("producer_blockhash_missing")
        if abs(heights[0] - heights[1]) > 2:
            raise RealCostProducerError("producer_block_height_disagreement")
        if last_valid is None or last_valid - max(heights) < minimum_remaining_blocks:
            raise RealCostProducerError("producer_blockhash_near_expiry")
    return BlockhashObservation(
        blockhash=blockhash or "", provider_ids=(
            providers[0].provider_id, providers[1].provider_id),
        provider_block_heights=(heights[0], heights[1]),
        last_valid_block_height=last_valid or 0,
        minimum_remaining_blocks=minimum_remaining_blocks,
        observed_at=datetime.now(timezone.utc))


async def observe_source_snapshot(
    providers: tuple[ProviderDescriptor, ProviderDescriptor],
    addresses: list[str], *, attempts: int = 3,
) -> SourceSnapshot:
    """Fetch the same account set from both providers until they agree.

    Finalized account state is immutable, so disagreement means the
    providers are looking at different finalized slots; retrying is
    the honest resolution. Persistent disagreement fails closed.
    Requests are chunked to RPC_ACCOUNTS_BATCH_LIMIT (see the note at
    ``_rpc``); the provider slot recorded for the snapshot is the
    minimum chunk slot, the oldest point the provider vouched for.
    """
    import aiohttp

    if not addresses or len(addresses) > 100:
        raise RealCostProducerError("producer_snapshot_address_set_invalid")
    async with aiohttp.ClientSession() as session:
        await _check_genesis(session, providers)
        for _attempt in range(max(1, attempts)):
            per_provider: list[tuple[int, dict[str, AccountState]]] = []
            for provider in providers:
                observed: dict[str, AccountState] = {}
                provider_slot: int | None = None
                for start in range(0, len(addresses), RPC_ACCOUNTS_BATCH_LIMIT):
                    chunk = list(addresses[start:start + RPC_ACCOUNTS_BATCH_LIMIT])
                    result = await _rpc(session, provider, "getMultipleAccounts", [
                        chunk,
                        {"encoding": "base64", "commitment": "finalized"},
                    ])
                    slot = result.get("context", {}).get("slot")
                    values = result.get("value")
                    if (not isinstance(slot, int) or isinstance(slot, bool)
                            or not isinstance(values, list)
                            or len(values) != len(chunk)):
                        raise RealCostProducerError(
                            "producer_snapshot_response_invalid")
                    # The provider's snapshot slot is the oldest
                    # finalized point it vouched for across the chunks.
                    provider_slot = (slot if provider_slot is None
                                     else min(provider_slot, slot))
                    for address, value in zip(chunk, values):
                        if value is None:
                            observed[address] = AccountState(
                                address=address, owner=SYSTEM_PROGRAM,
                                lamports=0, data=b"")
                            continue
                        data_field = value.get("data")
                        encoded = (
                            data_field[0] if isinstance(data_field, list)
                            and data_field else "")
                        try:
                            raw = base64.b64decode(encoded, validate=True)
                        except (ValueError, TypeError):
                            raise RealCostProducerError(
                                "producer_snapshot_account_data_invalid") from None
                        observed[address] = AccountState(
                            address=address, owner=str(value.get("owner")),
                            lamports=int(value.get("lamports")), data=raw)
                per_provider.append((provider_slot, observed))
            (slot_a, map_a), (slot_b, map_b) = per_provider
            if abs(slot_a - slot_b) <= 2 and all(
                    map_a[address] == map_b[address] for address in addresses):
                return SourceSnapshot(
                    accounts=map_a,
                    provider_ids=(providers[0].provider_id,
                                  providers[1].provider_id),
                    provider_slots=(slot_a, slot_b))
        raise RealCostProducerError("producer_source_snapshot_disagreement")


# ---------------------------------------------------------------------------
# Curve production pipeline (P-B)
# ---------------------------------------------------------------------------


def _curve_amounts(curve_state, fee_schedule: FeeScheduleInput,
                   quote_in: int, transfer_config) -> dict[str, int]:
    """Deterministic curve round-trip amounts for a max-cost limit.

    The buy side follows the chain-measured fee basis (issue #823):
    components are charged on the net entering the curve, solved from
    the limit by _curve_buy_net_and_fees. This deliberately diverges
    from quote_curve_net_round_trip, which still carves the components
    out of the input; aligning the quote producer is a separate
    decision. The sell side keeps the deduction model (components on
    the gross quote out); no landed sell vector contradicts it yet.
    """
    from .pump_account_decoders import calculate_transfer_fee

    def fees(base: int) -> tuple[int, int, int, int]:
        return (
            _fee_component(base, fee_schedule.protocol_fee_bps),
            _fee_component(base, fee_schedule.creator_fee_bps),
            _fee_component(base, fee_schedule.lp_fee_bps),
            _fee_component(base, fee_schedule.block0_fee_bps),
        )

    pool_quote_in, (protocol, creator, lp, block0) = _curve_buy_net_and_fees(
        quote_in, (fee_schedule.protocol_fee_bps,
                   fee_schedule.creator_fee_bps,
                   fee_schedule.lp_fee_bps,
                   fee_schedule.block0_fee_bps))
    if pool_quote_in <= 0:
        raise RealCostProducerError("producer_curve_buy_fees_exceed_input")
    vt, vq = curve_state.virtual_token_reserves, curve_state.virtual_quote_reserves
    k = vt * vq
    post_vq = vq + pool_quote_in
    post_vt = (k + post_vq - 1) // post_vq
    gross = vt - post_vt
    if gross <= 0 or gross > curve_state.real_token_reserves:
        raise RealCostProducerError("producer_curve_insufficient_real_tokens")
    buy_transfer = (
        calculate_transfer_fee(gross, transfer_config)
        if transfer_config is not None else 0)
    received = gross - buy_transfer
    if received <= 0:
        raise RealCostProducerError("producer_curve_buy_output_invalid")
    sell_transfer = (
        calculate_transfer_fee(received, transfer_config)
        if transfer_config is not None else 0)
    pool_token_in = received - sell_transfer
    post_sell_vt = post_vt + pool_token_in
    post_sell_vq = (k + post_sell_vt - 1) // post_sell_vt
    gross_sell = post_vq - post_sell_vq
    s_fees = fees(gross_sell)
    net_sell = gross_sell - sum(s_fees)
    if gross_sell <= 0 or net_sell <= 0:
        raise RealCostProducerError("producer_curve_sell_output_invalid")
    return {"gross_tokens": gross, "buy_transfer": buy_transfer,
            "received": received, "sell_transfer": sell_transfer,
            "gross_sell": gross_sell, "net_sell": net_sell,
            "pool_quote_in": pool_quote_in,
            "buy_protocol": protocol, "buy_creator": creator,
            "buy_lp": lp, "buy_block0": block0,
            "buy_total_cost": pool_quote_in + protocol + creator + lp + block0}


def _pumpswap_amounts(pool_state, base_reserve: int, quote_vault_amount: int,
                      fee_schedule: FeeScheduleInput, quote_in: int,
                      transfer_config) -> dict[str, int]:
    """Deterministic PumpSwap round-trip amounts (quote producers' math).

    Mirrors ``quote_pumpswap_round_trip`` exactly: pricing reserves are
    the quote vault plus the signed virtual offset; the protocol and
    creator fees are excluded from the priced input (the LP fee stays
    in the pool); fee buckets sit inside the vault, so the sell gross
    must fit the real reserves after the buy.
    """
    from .pump_account_decoders import calculate_transfer_fee

    def fees(base: int) -> tuple[int, int, int]:
        return (
            _fee_component(base, fee_schedule.protocol_fee_bps),
            _fee_component(base, fee_schedule.creator_fee_bps),
            _fee_component(base, fee_schedule.lp_fee_bps),
        )

    virtual = pool_state.virtual_quote_reserves
    boost_sigma = virtual + pool_state.protocol_fees + pool_state.creator_fees
    if boost_sigma < 0:
        raise RealCostProducerError("producer_pumpswap_boost_sigma_negative")
    real_quote = quote_vault_amount - pool_state.protocol_fees - pool_state.creator_fees
    if real_quote < 0:
        raise RealCostProducerError("producer_pumpswap_fee_buckets_exceed_vault")
    effective_quote = quote_vault_amount + virtual
    if base_reserve <= 0 or effective_quote <= 0:
        raise RealCostProducerError("producer_pumpswap_reserves_invalid")
    buy_protocol, buy_creator, buy_lp = fees(quote_in)
    if buy_protocol + buy_creator + buy_lp >= quote_in:
        raise RealCostProducerError("producer_pumpswap_buy_fees_exceed_input")
    pool_quote_in = quote_in - buy_protocol - buy_creator
    if pool_quote_in <= 0:
        raise RealCostProducerError("producer_pumpswap_buy_fees_exceed_input")
    gross = (base_reserve * pool_quote_in) // (effective_quote + pool_quote_in)
    if gross <= 0 or gross >= base_reserve:
        raise RealCostProducerError("producer_pumpswap_buy_output_invalid")
    buy_transfer = (
        calculate_transfer_fee(gross, transfer_config)
        if transfer_config is not None else 0)
    received = gross - buy_transfer
    if received <= 0:
        raise RealCostProducerError("producer_pumpswap_buy_output_invalid")
    sell_transfer = (
        calculate_transfer_fee(received, transfer_config)
        if transfer_config is not None else 0)
    pool_token_in = received - sell_transfer
    if pool_token_in <= 0 or pool_token_in >= base_reserve:
        raise RealCostProducerError("producer_pumpswap_sell_input_invalid")
    post_base = base_reserve - gross
    post_effective = effective_quote + pool_quote_in
    gross_sell = (post_effective * pool_token_in) // (post_base + pool_token_in)
    if gross_sell > real_quote + pool_quote_in:
        raise RealCostProducerError(
            "producer_pumpswap_sell_exceeds_real_reserves")
    sell_protocol, sell_creator, sell_lp = fees(gross_sell)
    net_sell = gross_sell - (sell_protocol + sell_creator + sell_lp)
    if gross_sell <= 0 or sell_protocol + sell_creator + sell_lp >= gross_sell \
            or net_sell <= 0:
        raise RealCostProducerError("producer_pumpswap_sell_output_invalid")
    return {
        "gross_tokens": gross, "buy_transfer": buy_transfer,
        "received": received, "sell_transfer": sell_transfer,
        "pool_token_in": pool_token_in, "gross_sell": gross_sell,
        "net_sell": net_sell, "pool_quote_in": pool_quote_in,
        "buy_protocol": buy_protocol, "buy_creator": buy_creator,
        "buy_lp": buy_lp, "sell_protocol": sell_protocol,
        "sell_creator": sell_creator, "sell_lp": sell_lp,
    }


async def produce_curve_evidence(
    *, providers: tuple[ProviderDescriptor, ProviderDescriptor],
    accounts: Mapping[str, str], owner: str, owner_funding_lamports: int,
    mint: str, quote_in_lamports: int, fee_schedule: FeeScheduleInput,
    ata: AtaInput, priority_buy: PriorityFeeInput,
    priority_sell: PriorityFeeInput, tip_buy: TipPolicyInput,
    tip_sell: TipPolicyInput, backend: StatefulSessionBackend,
) -> ProducedEvidence:
    """Run the full P-B pipeline for one bonding-curve candidate."""
    from .pumpfun_curve_quotes import decode_curve_raw

    if accounts.get("base_mint") != mint or accounts.get("user") != owner:
        raise RealCostProducerError("producer_account_map_binding_mismatch")
    if accounts.get("base_token_program") != TOKEN_PROGRAM_IDS[fee_schedule.token_program]:
        raise RealCostProducerError("producer_token_program_binding_mismatch")
    _integer(owner_funding_lamports, "owner_funding", minimum=1)
    _integer(quote_in_lamports, "quote_in", minimum=1)
    blockhash = await observe_blockhash(providers)
    addresses = {owner, mint} | set(accounts.values())
    if priority_buy.micro_lamports_per_cu or priority_sell.micro_lamports_per_cu:
        addresses.add(COMPUTE_BUDGET_PROGRAM)
    if ata.state == "create":
        addresses.add(str(ASSOCIATED_TOKEN_PROGRAM_ID))
    for tip in (tip_buy, tip_sell):
        if tip.mode == "bundle":
            addresses.add(tip.tip_account or "")
    snapshot = await observe_source_snapshot(providers, sorted(addresses))
    curve_account = snapshot.account(accounts["bonding_curve"])
    if curve_account is None:
        raise RealCostProducerError("producer_curve_account_missing")
    curve_state = decode_curve_raw(
        mint, accounts["bonding_curve"], snapshot.provider_slots[0],
        curve_account.owner, curve_account.data)
    transfer_config = None
    if fee_schedule.token_program == "token_2022":
        from .pump_account_decoders import TransferFee

        transfer_config = TransferFee(
            fee_schedule.token_fee_epoch or 0,
            fee_schedule.transfer_fee_max_raw,
            fee_schedule.transfer_fee_basis_points)
    amounts = _curve_amounts(
        curve_state, fee_schedule, quote_in_lamports, transfer_config)
    transactions = build_venue_transactions(
        builder_venue="pump", accounts=accounts, owner=owner,
        buy_amount_raw=amounts["gross_tokens"], buy_limit_raw=quote_in_lamports,
        sell_amount_raw=amounts["received"], sell_limit_raw=amounts["net_sell"],
        recent_blockhash=blockhash.blockhash, ata_create=ata.state == "create",
        priority_buy=priority_buy, priority_sell=priority_sell,
        tip_buy=tip_buy, tip_sell=tip_sell)
    session_id = f"rcp-{uuid.uuid4().hex}"
    request = SessionRequest(
        session_id=session_id, venue_id=transactions.venue_id,
        builder_venue="pump", mint=mint, owner=owner,
        token_program=fee_schedule.token_program, snapshot=snapshot,
        transactions=transactions, fee_schedule=fee_schedule, ata=ata,
        ata_address=accounts["associated_base_user"],
        priority_buy=priority_buy, priority_sell=priority_sell,
        tip_buy=tip_buy, tip_sell=tip_sell,
        owner_funding_lamports=owner_funding_lamports)
    legs = backend.run_session(request)
    return assemble_evidence(
        mint=mint, owner=owner, blockhash=blockhash, snapshot=snapshot,
        fee_schedule=fee_schedule, ata=ata,
        ata_address=accounts["associated_base_user"],
        tip_buy=tip_buy, tip_sell=tip_sell,
        priority_buy=priority_buy, priority_sell=priority_sell,
        transactions=transactions, session_id=session_id, legs=legs,
        backend=backend, observed_at=datetime.now(timezone.utc))


def derive_curve_fee_schedule(
    snapshot: SourceSnapshot, accounts: Mapping[str, str], *,
    mint_data: bytes, mint_owner: str, epoch: int, slot: int,
    trader: str, observed_at: datetime,
) -> FeeScheduleInput:
    """Derive the curve fee schedule from snapshot-decoded fee accounts.

    The rates come from the fee-config tiers decoded out of the very
    accounts the dual-RPC snapshot agreed on -- the same evidence the
    quote producers validate -- never from defaults.
    """
    from .pump_account_decoders import (
        AccountDecodeError, decode_pump_fee_config, decode_pump_global_fees,
        decode_token2022_transfer_fee_config,
    )
    from .pumpfun_curve_quotes import decode_curve_raw
    from .pumpfun_net_quote import (
        FeeTier, bonding_curve_fee_rates, bonding_curve_market_cap_lamports,
    )

    global_account = snapshot.account(accounts["global"])
    config_account = snapshot.account(accounts["fee_config"])
    curve_account = snapshot.account(accounts["bonding_curve"])
    if global_account is None or config_account is None or curve_account is None:
        raise RealCostProducerError("producer_fee_evidence_accounts_missing")
    global_fees = decode_pump_global_fees(
        global_account.data, actual_owner=global_account.owner)
    config = decode_pump_fee_config(
        config_account.data, actual_owner=config_account.owner)
    tiers = tuple(
        FeeTier(tier.market_cap_lamports_threshold, tier.fees.protocol_fee_bps,
                tier.fees.creator_fee_bps, tier.fees.lp_fee_bps)
        for tier in config.fee_tiers)
    curve_state = decode_curve_raw(
        accounts["base_mint"], accounts["bonding_curve"], slot,
        curve_account.owner, curve_account.data)
    if len(mint_data) < 44:
        raise RealCostProducerError("producer_mint_account_truncated")
    supply = int.from_bytes(mint_data[36:44], "little")
    market_cap = bonding_curve_market_cap_lamports(
        supply, curve_state.virtual_quote_reserves,
        curve_state.virtual_token_reserves)
    rates = bonding_curve_fee_rates(
        global_fees.fee_basis_points, global_fees.creator_fee_basis_points,
        tiers, market_cap)
    block0 = 0
    if (curve_state.created_at_slot is not None
            and slot == curve_state.created_at_slot
            and trader != curve_state.tax_exempt_creator):
        block0 = global_fees.block0_tax_bps
    token_program = {str(TOKEN_PROGRAM_ID): "spl_token",
                     str(TOKEN_2022_PROGRAM_ID): "token_2022"}.get(mint_owner, "")
    if not token_program:
        raise RealCostProducerError("producer_mint_token_program_unknown")
    transfer_bps = transfer_max = 0
    token_epoch = None
    if token_program == "token_2022":
        try:
            transfer_config = decode_token2022_transfer_fee_config(
                mint_data, actual_owner=mint_owner)
        except AccountDecodeError as exc:
            # Missing transfer-fee extension means a valid zero-tax
            # Token-2022 mint (the quote producers' established
            # semantics); the snapshot bytes are the evidence. Any
            # other decode failure stays fail-closed.
            if "extension_missing" not in str(exc):
                raise
            transfer_config = None
        token_epoch = epoch
        if transfer_config is not None:
            chosen = transfer_config.for_epoch(epoch)
            transfer_bps = chosen.basis_points
            transfer_max = chosen.maximum_fee
    slots = snapshot.provider_slots
    return FeeScheduleInput(
        token_program=token_program,
        protocol_fee_bps=rates.protocol_fee_bps,
        creator_fee_bps=rates.creator_fee_bps,
        lp_fee_bps=rates.lp_fee_bps,
        block0_fee_bps=block0,
        source_slot=min(slots), observed_slot=max(slots), max_slot_age=2,
        provider_ids=snapshot.provider_ids, provider_slots=slots,
        observed_at=observed_at, token_fee_epoch=token_epoch,
        transfer_fee_basis_points=transfer_bps,
        transfer_fee_max_raw=transfer_max)


def curve_account_map(
    mint: str, owner: str, *, base_token_program: str | None = None,
) -> dict[str, str]:
    """The pinned pump account map for a SOL-quoted curve and owner.

    The base token program defaults to classic SPL; a Token-2022
    mint's map must name Token-2022 and derive its base ATAs under
    it (issue #823: the binding check in the pipeline rejects a
    map that names the wrong program, exactly as it should)."""
    from .pumpfun_curve_quotes import derive_bonding_curve

    def pda(seeds: list[bytes], program: Pubkey) -> str:
        return str(Pubkey.find_program_address(seeds, program)[0])

    def ata(owner_: str, mint_: str, program: Pubkey) -> str:
        return str(Pubkey.find_program_address(
            [bytes(Pubkey.from_string(owner_)), bytes(program),
             bytes(Pubkey.from_string(mint_))],
            ASSOCIATED_TOKEN_PROGRAM_ID)[0])

    from .pump_instruction_builder import (
        BUYBACK_FEE_RECIPIENT_WALLETS, PUMP_FEE_PROGRAM_ID, WSOL_MINT,
    )

    base_program = Pubkey.from_string(
        base_token_program or str(TOKEN_PROGRAM_ID))
    curve = derive_bonding_curve(mint)
    return {
        "global": pda([b"global"], PUMP_PROGRAM_ID),
        "base_mint": mint,
        "quote_mint": str(WSOL_MINT),
        "base_token_program": str(base_program),
        "quote_token_program": str(TOKEN_PROGRAM_ID),
        "bonding_curve": curve,
        "associated_base_bonding_curve": ata(curve, mint, base_program),
        "associated_quote_bonding_curve": ata(curve, str(WSOL_MINT), TOKEN_PROGRAM_ID),
        "user": owner,
        "associated_base_user": ata(owner, mint, base_program),
        "associated_quote_user": ata(owner, str(WSOL_MINT), TOKEN_PROGRAM_ID),
        "user_volume_accumulator": pda(
            [b"user_volume_accumulator", bytes(Pubkey.from_string(owner))],
            PUMP_PROGRAM_ID),
        "fee_config": pda([b"fee_config", bytes(PUMP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID),
        "buyback_fee_recipient": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
        "system_program": SYSTEM_PROGRAM,
        "event_authority": pda([b"__event_authority"], PUMP_PROGRAM_ID),
        "program": str(PUMP_PROGRAM_ID),
    }


async def produce_pumpswap_evidence(
    *, providers: tuple[ProviderDescriptor, ProviderDescriptor],
    accounts: Mapping[str, str], owner: str, owner_funding_lamports: int,
    mint: str, quote_in_lamports: int, fee_schedule: FeeScheduleInput,
    ata: AtaInput, priority_buy: PriorityFeeInput,
    priority_sell: PriorityFeeInput, tip_buy: TipPolicyInput,
    tip_sell: TipPolicyInput, backend: StatefulSessionBackend,
) -> ProducedEvidence:
    """Run the full P-C pipeline for one PumpSwap pool candidate."""
    from .pump_account_decoders import decode_pumpswap_pool, decode_pumpswap_vault

    if accounts.get("base_mint") != mint or accounts.get("user") != owner:
        raise RealCostProducerError("producer_account_map_binding_mismatch")
    if accounts.get("base_token_program") != TOKEN_PROGRAM_IDS[fee_schedule.token_program]:
        raise RealCostProducerError("producer_token_program_binding_mismatch")
    _integer(owner_funding_lamports, "owner_funding", minimum=1)
    _integer(quote_in_lamports, "quote_in", minimum=1)
    blockhash = await observe_blockhash(providers)
    addresses = {owner, mint} | set(accounts.values())
    if priority_buy.micro_lamports_per_cu or priority_sell.micro_lamports_per_cu:
        addresses.add(COMPUTE_BUDGET_PROGRAM)
    if ata.state == "create":
        addresses.add(str(ASSOCIATED_TOKEN_PROGRAM_ID))
    for tip in (tip_buy, tip_sell):
        if tip.mode == "bundle":
            addresses.add(tip.tip_account or "")
    snapshot = await observe_source_snapshot(providers, sorted(addresses))
    pool_account = snapshot.account(accounts["pool"])
    if pool_account is None:
        raise RealCostProducerError("producer_pool_account_missing")
    pool_state = decode_pumpswap_pool(
        pool_account.data, actual_owner=pool_account.owner,
        address=accounts["pool"], expected_base_mint=mint)
    base_vault_account = snapshot.account(accounts["pool_base_token_account"])
    quote_vault_account = snapshot.account(accounts["pool_quote_token_account"])
    if base_vault_account is None or quote_vault_account is None:
        raise RealCostProducerError("producer_pool_vault_account_missing")
    base_vault = decode_pumpswap_vault(
        base_vault_account.data, actual_owner=base_vault_account.owner,
        expected_mint=mint, expected_authority=accounts["pool"])
    quote_vault = decode_pumpswap_vault(
        quote_vault_account.data, actual_owner=quote_vault_account.owner,
        expected_mint=pool_state.quote_mint,
        expected_authority=accounts["pool"])
    transfer_config = None
    if fee_schedule.token_program == "token_2022":
        from .pump_account_decoders import TransferFee

        transfer_config = TransferFee(
            fee_schedule.token_fee_epoch or 0,
            fee_schedule.transfer_fee_max_raw,
            fee_schedule.transfer_fee_basis_points)
    amounts = _pumpswap_amounts(
        pool_state, base_vault.amount_raw, quote_vault.amount_raw,
        fee_schedule, quote_in_lamports, transfer_config)
    transactions = build_venue_transactions(
        builder_venue="pumpswap", accounts=accounts, owner=owner,
        buy_amount_raw=amounts["gross_tokens"], buy_limit_raw=quote_in_lamports,
        sell_amount_raw=amounts["received"], sell_limit_raw=amounts["net_sell"],
        recent_blockhash=blockhash.blockhash, ata_create=ata.state == "create",
        priority_buy=priority_buy, priority_sell=priority_sell,
        tip_buy=tip_buy, tip_sell=tip_sell)
    session_id = f"rcp-{uuid.uuid4().hex}"
    request = SessionRequest(
        session_id=session_id, venue_id=transactions.venue_id,
        builder_venue="pumpswap", mint=mint, owner=owner,
        token_program=fee_schedule.token_program, snapshot=snapshot,
        transactions=transactions, fee_schedule=fee_schedule, ata=ata,
        ata_address=accounts["user_base_token_account"],
        priority_buy=priority_buy, priority_sell=priority_sell,
        tip_buy=tip_buy, tip_sell=tip_sell,
        owner_funding_lamports=owner_funding_lamports)
    legs = backend.run_session(request)
    return assemble_evidence(
        mint=mint, owner=owner, blockhash=blockhash, snapshot=snapshot,
        fee_schedule=fee_schedule, ata=ata,
        ata_address=accounts["user_base_token_account"],
        tip_buy=tip_buy, tip_sell=tip_sell,
        priority_buy=priority_buy, priority_sell=priority_sell,
        transactions=transactions, session_id=session_id, legs=legs,
        backend=backend, observed_at=datetime.now(timezone.utc))


def derive_pumpswap_fee_schedule(
    snapshot: SourceSnapshot, accounts: Mapping[str, str], *,
    mint_data: bytes, mint_owner: str, epoch: int, observed_at: datetime,
) -> FeeScheduleInput:
    """Derive the PumpSwap fee schedule from snapshot-decoded accounts.

    Canonical pools (index 0) price from the fee-config dynamic tiers
    selected by market cap; other pools use the flat global rates with
    the pool's own creator fee -- the same selection the quote
    producers make (``pump_swap_fee_rates``).
    """
    from dataclasses import replace

    from .pump_account_decoders import (
        AccountDecodeError, decode_pump_fee_config,
        decode_pumpswap_global_config, decode_pumpswap_pool,
        decode_pumpswap_vault, decode_token2022_transfer_fee_config,
    )
    from .pumpfun_net_quote import FeeTier, PumpFeeRates, pump_swap_fee_rates

    global_account = snapshot.account(accounts["global_config"])
    config_account = snapshot.account(accounts["fee_config"])
    pool_account = snapshot.account(accounts["pool"])
    base_vault_account = snapshot.account(accounts["pool_base_token_account"])
    quote_vault_account = snapshot.account(accounts["pool_quote_token_account"])
    if None in (global_account, config_account, pool_account,
                base_vault_account, quote_vault_account):
        raise RealCostProducerError("producer_fee_evidence_accounts_missing")
    global_fees = decode_pumpswap_global_config(
        global_account.data, actual_owner=global_account.owner)
    config = decode_pump_fee_config(
        config_account.data, actual_owner=config_account.owner)
    tiers = tuple(
        FeeTier(tier.market_cap_lamports_threshold, tier.fees.protocol_fee_bps,
                tier.fees.creator_fee_bps, tier.fees.lp_fee_bps)
        for tier in config.fee_tiers)
    pool_state = decode_pumpswap_pool(
        pool_account.data, actual_owner=pool_account.owner,
        address=accounts["pool"], expected_base_mint=accounts["base_mint"])
    base_vault = decode_pumpswap_vault(
        base_vault_account.data, actual_owner=base_vault_account.owner,
        expected_mint=accounts["base_mint"],
        expected_authority=accounts["pool"])
    quote_vault = decode_pumpswap_vault(
        quote_vault_account.data, actual_owner=quote_vault_account.owner,
        expected_mint=pool_state.quote_mint,
        expected_authority=accounts["pool"])
    if len(mint_data) < 44:
        raise RealCostProducerError("producer_mint_account_truncated")
    supply = int.from_bytes(mint_data[36:44], "little")
    effective_quote = quote_vault.amount_raw + pool_state.virtual_quote_reserves
    if base_vault.amount_raw <= 0 or effective_quote <= 0:
        raise RealCostProducerError("producer_pumpswap_reserves_invalid")
    market_cap = (effective_quote * supply) // base_vault.amount_raw
    flat = PumpFeeRates(
        protocol_fee_bps=global_fees.protocol_fee_basis_points,
        creator_fee_bps=pool_state.creator_fee_bps,
        lp_fee_bps=global_fees.lp_fee_basis_points)
    rates = pump_swap_fee_rates(
        global_fees.protocol_fee_basis_points, pool_state.creator_fee_bps,
        global_fees.lp_fee_basis_points, tiers if tiers else None, flat,
        pool_state.index == 0, market_cap)
    if pool_state.coin_creator == SYSTEM_PROGRAM:
        rates = replace(rates, creator_fee_bps=0)
    token_program = {str(TOKEN_PROGRAM_ID): "spl_token",
                     str(TOKEN_2022_PROGRAM_ID): "token_2022"}.get(mint_owner, "")
    if not token_program:
        raise RealCostProducerError("producer_mint_token_program_unknown")
    transfer_bps = transfer_max = 0
    token_epoch = None
    if token_program == "token_2022":
        try:
            transfer_config = decode_token2022_transfer_fee_config(
                mint_data, actual_owner=mint_owner)
        except AccountDecodeError as exc:
            # Missing transfer-fee extension means a valid zero-tax
            # Token-2022 mint (the quote producers' established
            # semantics); the snapshot bytes are the evidence. Any
            # other decode failure stays fail-closed.
            if "extension_missing" not in str(exc):
                raise
            transfer_config = None
        token_epoch = epoch
        if transfer_config is not None:
            chosen = transfer_config.for_epoch(epoch)
            transfer_bps = chosen.basis_points
            transfer_max = chosen.maximum_fee
    slots = snapshot.provider_slots
    return FeeScheduleInput(
        token_program=token_program,
        protocol_fee_bps=rates.protocol_fee_bps,
        creator_fee_bps=rates.creator_fee_bps,
        lp_fee_bps=rates.lp_fee_bps, block0_fee_bps=0,
        source_slot=min(slots), observed_slot=max(slots), max_slot_age=2,
        provider_ids=snapshot.provider_ids, provider_slots=slots,
        observed_at=observed_at, token_fee_epoch=token_epoch,
        transfer_fee_basis_points=transfer_bps,
        transfer_fee_max_raw=transfer_max)


def pumpswap_account_map(pool_address: str, pool_state, owner: str, *,
                         base_token_program: str,
                         quote_token_program: str) -> dict[str, str]:
    """The pinned PumpSwap account map for one decoded pool and owner."""
    def pda(seeds: list[bytes], program: Pubkey) -> str:
        return str(Pubkey.find_program_address(seeds, program)[0])

    def ata(owner_: str, mint_: str, program: str) -> str:
        return str(Pubkey.find_program_address(
            [bytes(Pubkey.from_string(owner_)),
             bytes(Pubkey.from_string(program)),
             bytes(Pubkey.from_string(mint_))],
            ASSOCIATED_TOKEN_PROGRAM_ID)[0])

    from .pump_instruction_builder import (
        BUYBACK_FEE_RECIPIENT_WALLETS, PUMP_FEE_PROGRAM_ID,
    )

    return {
        "pool": pool_address,
        "user": owner,
        "global_config": pda([b"global_config"], PUMPSWAP_PROGRAM_ID),
        "base_mint": pool_state.base_mint,
        "quote_mint": pool_state.quote_mint,
        "user_base_token_account": ata(
            owner, pool_state.base_mint, base_token_program),
        "user_quote_token_account": ata(
            owner, pool_state.quote_mint, quote_token_program),
        "pool_base_token_account": pool_state.base_vault,
        "pool_quote_token_account": pool_state.quote_vault,
        "base_token_program": base_token_program,
        "quote_token_program": quote_token_program,
        "system_program": SYSTEM_PROGRAM,
        "user_volume_accumulator": pda(
            [b"user_volume_accumulator", bytes(Pubkey.from_string(owner))],
            PUMPSWAP_PROGRAM_ID),
        "fee_config": pda(
            [b"fee_config", bytes(PUMPSWAP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID),
        "buyback_fee_recipient": ata(
            str(BUYBACK_FEE_RECIPIENT_WALLETS[0]), pool_state.quote_mint,
            quote_token_program),
        "event_authority": pda([b"__event_authority"], PUMPSWAP_PROGRAM_ID),
        "program": str(PUMPSWAP_PROGRAM_ID),
    }


# ---------------------------------------------------------------------------
# CLI: dry production run for validation (no signing, no broadcast)
# ---------------------------------------------------------------------------


def _providers_from_env(environ: Mapping[str, str]) -> tuple[ProviderDescriptor, ProviderDescriptor]:
    def one(prefix: str) -> ProviderDescriptor:
        provider_id = environ.get(f"{prefix}_ID", "").strip()
        url = environ.get(f"{prefix}_HTTP", "").strip()
        bearer = environ.get(f"{prefix}_BEARER_TOKEN", "").strip() or None
        if not provider_id or not url:
            raise RealCostProducerError(f"producer_provider_{prefix}_not_configured")
        return ProviderDescriptor(provider_id=provider_id, url=url, bearer_token=bearer)

    return (one("SOLANA_PROVIDER_A"), one("SOLANA_PROVIDER_B"))


async def _run_curve_cli(args) -> dict[str, Any]:
    import aiohttp

    providers = _providers_from_env(os.environ)
    backend = ReferenceForkSimulator(simulator_keypair_from_env())
    secret = hmac_secret_from_env()
    owner = str(Keypair().pubkey())  # ephemeral fork owner; never persisted
    accounts = curve_account_map(args.mint, owner)
    # The fee schedule is derived from the snapshot itself; take a
    # first snapshot over the fee/curve/mint accounts to derive it,
    # then run the full pipeline (which observes its own snapshot).
    preliminary_addresses = sorted({
        accounts["global"], accounts["fee_config"],
        accounts["bonding_curve"], args.mint})
    preliminary = await observe_source_snapshot(providers, preliminary_addresses)
    async with aiohttp.ClientSession() as session:
        epoch_info = await _rpc(session, providers[0], "getEpochInfo",
                                [{"commitment": "finalized"}])
    epoch = epoch_info.get("epoch") if isinstance(epoch_info, dict) else None
    if not isinstance(epoch, int) or isinstance(epoch, bool):
        raise RealCostProducerError("producer_epoch_unavailable")
    mint_account = preliminary.account(args.mint)
    if mint_account is None:
        raise RealCostProducerError("producer_mint_account_missing")
    now = datetime.now(timezone.utc)
    schedule = derive_curve_fee_schedule(
        preliminary, accounts, mint_data=mint_account.data,
        mint_owner=mint_account.owner, epoch=epoch,
        slot=preliminary.provider_slots[0], trader=owner, observed_at=now)
    if schedule.token_program != "spl_token":
        # Rebuild the map under the mint's real program (issue
        # #823): the preliminary map names classic SPL, and the
        # pipeline's binding check would -- correctly -- reject
        # it for a Token-2022 mint.
        accounts = curve_account_map(
            args.mint, owner,
            base_token_program=TOKEN_PROGRAM_IDS[schedule.token_program])
    if schedule.token_program == "spl_token":
        ata_rent = rent_exempt_lamports(165)
    else:
        try:
            ata_rent = rent_exempt_lamports(token2022_ata_account_len(
                mint_account.data, mint_owner=mint_account.owner))
        except RealCostProducerError:
            raise RealCostProducerError(
                "producer_cli_token2022_ata_create_unsupported") from None
    produced = await produce_curve_evidence(
        providers=providers, accounts=accounts, owner=owner,
        owner_funding_lamports=args.funding_lamports, mint=args.mint,
        quote_in_lamports=args.quote_lamports, fee_schedule=schedule,
        ata=AtaInput(state="create", rent_lamports=ata_rent, observed_at=now),
        priority_buy=PriorityFeeInput(
            compute_unit_limit=200_000,
            micro_lamports_per_cu=args.priority_micro_lamports),
        priority_sell=PriorityFeeInput(
            compute_unit_limit=200_000,
            micro_lamports_per_cu=args.priority_micro_lamports),
        tip_buy=TipPolicyInput(mode="none"), tip_sell=TipPolicyInput(mode="none"),
        backend=backend)
    from .stateful_evidence_dry import producer_stateful_evidence_assessment

    assessment = producer_stateful_evidence_assessment(
        produced, max_age_ms=args.max_age_ms)
    envelope = produced.seal_envelope(secret)
    reopened = open_manifest_envelope(envelope, secret)
    assessment["envelope_round_trip_verified"] = (
        reopened == produced.evidence_payload())
    assessment["simulator_pubkey"] = backend.signer_pubkey
    return assessment


async def _run_pumpswap_cli(args) -> dict[str, Any]:
    import aiohttp

    from .pump_account_decoders import decode_pumpswap_pool

    providers = _providers_from_env(os.environ)
    backend = ReferenceForkSimulator(simulator_keypair_from_env())
    secret = hmac_secret_from_env()
    owner = str(Keypair().pubkey())  # ephemeral fork owner; never persisted
    pool_snapshot = await observe_source_snapshot(providers, [args.pool])
    pool_account = pool_snapshot.account(args.pool)
    if pool_account is None:
        raise RealCostProducerError("producer_pool_account_missing")
    pool_state = decode_pumpswap_pool(
        pool_account.data, actual_owner=pool_account.owner, address=args.pool)
    mint_snapshot = await observe_source_snapshot(
        providers, [pool_state.base_mint, pool_state.quote_mint])
    base_mint_account = mint_snapshot.account(pool_state.base_mint)
    quote_mint_account = mint_snapshot.account(pool_state.quote_mint)
    if base_mint_account is None or quote_mint_account is None:
        raise RealCostProducerError("producer_pool_mint_account_missing")
    accounts = pumpswap_account_map(
        args.pool, pool_state, owner,
        base_token_program=base_mint_account.owner,
        quote_token_program=quote_mint_account.owner)
    preliminary_addresses = sorted({
        accounts["global_config"], accounts["fee_config"], args.pool,
        accounts["pool_base_token_account"],
        accounts["pool_quote_token_account"], pool_state.base_mint,
        accounts["user_base_token_account"]})
    preliminary = await observe_source_snapshot(providers, preliminary_addresses)
    async with aiohttp.ClientSession() as session:
        epoch_info = await _rpc(session, providers[0], "getEpochInfo",
                                [{"commitment": "finalized"}])
    epoch = epoch_info.get("epoch") if isinstance(epoch_info, dict) else None
    if not isinstance(epoch, int) or isinstance(epoch, bool):
        raise RealCostProducerError("producer_epoch_unavailable")
    now = datetime.now(timezone.utc)
    schedule = derive_pumpswap_fee_schedule(
        preliminary, accounts, mint_data=base_mint_account.data,
        mint_owner=base_mint_account.owner, epoch=epoch, observed_at=now)
    user_ata = preliminary.account(accounts["user_base_token_account"])
    ata_exists = (
        user_ata is not None
        and user_ata.owner == accounts["base_token_program"])
    if ata_exists or schedule.token_program == "spl_token":
        create_rent = rent_exempt_lamports(165)
    else:
        try:
            create_rent = rent_exempt_lamports(token2022_ata_account_len(
                base_mint_account.data,
                mint_owner=base_mint_account.owner))
        except RealCostProducerError:
            raise RealCostProducerError(
                "producer_cli_token2022_ata_create_unsupported") from None
    ata = (
        AtaInput(state="existing", rent_lamports=0, observed_at=now)
        if ata_exists else
        AtaInput(state="create", rent_lamports=create_rent, observed_at=now))
    produced = await produce_pumpswap_evidence(
        providers=providers, accounts=accounts, owner=owner,
        owner_funding_lamports=args.funding_lamports, mint=pool_state.base_mint,
        quote_in_lamports=args.quote_lamports, fee_schedule=schedule, ata=ata,
        priority_buy=PriorityFeeInput(
            compute_unit_limit=200_000,
            micro_lamports_per_cu=args.priority_micro_lamports),
        priority_sell=PriorityFeeInput(
            compute_unit_limit=200_000,
            micro_lamports_per_cu=args.priority_micro_lamports),
        tip_buy=TipPolicyInput(mode="none"), tip_sell=TipPolicyInput(mode="none"),
        backend=backend)
    from .stateful_evidence_dry import producer_stateful_evidence_assessment

    assessment = producer_stateful_evidence_assessment(
        produced, max_age_ms=args.max_age_ms)
    envelope = produced.seal_envelope(secret)
    reopened = open_manifest_envelope(envelope, secret)
    assessment["envelope_round_trip_verified"] = (
        reopened == produced.evidence_payload())
    assessment["simulator_pubkey"] = backend.signer_pubkey
    return assessment


def main(argv: list[str] | None = None) -> int:
    import argparse
    import asyncio

    parser = argparse.ArgumentParser(prog="real_cost_producer")
    sub = parser.add_subparsers(dest="command", required=True)
    curve = sub.add_parser("curve")
    curve.add_argument("--mint", required=True)
    curve.add_argument("--quote-lamports", type=int, default=30_000_000)
    curve.add_argument("--funding-lamports", type=int, default=60_000_000)
    curve.add_argument("--priority-micro-lamports", type=int, default=0)
    curve.add_argument("--max-age-ms", type=int, default=3_000)
    swap = sub.add_parser("pumpswap")
    swap.add_argument("--pool", required=True)
    swap.add_argument("--quote-lamports", type=int, default=30_000_000)
    swap.add_argument("--funding-lamports", type=int, default=60_000_000)
    swap.add_argument("--priority-micro-lamports", type=int, default=0)
    swap.add_argument("--max-age-ms", type=int, default=3_000)
    args = parser.parse_args(argv)
    try:
        result = asyncio.run(
            _run_curve_cli(args) if args.command == "curve"
            else _run_pumpswap_cli(args))
    except RealCostProducerError as exc:
        print(json.dumps({"producer_error": str(exc)}, sort_keys=True))
        return 1
    print(json.dumps(result, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
