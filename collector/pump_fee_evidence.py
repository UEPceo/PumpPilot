"""Dual-RPC, same-slot-window retrieval for Pump fee and Token-2022 account evidence.

Addresses must be derived by the caller from the pinned venue IDL/PDA rules.
This module only retrieves and decodes accounts; it does not calculate quotes,
claim execution readiness, sign, or submit transactions.
"""
from __future__ import annotations

import asyncio
import base64
import logging
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import aiohttp

from .rpc_rate_limit import wait_for_rpc_url, record_rpc_rate_limit

LOG = logging.getLogger(__name__)

# Batch 19: evidence-priority alignment re-read rounds are capped
# at 2 (background keeps 4). Volatile pool/vault bytes keep changing
# under a hot mint, so rounds 3-4 mostly burned evidence grants
# and aged the quote past freshness without converging; the
# byte-identity + slot-gap bars are unchanged either way.
# Batch 48: the cap counts alignment *rounds*. The final round,
# when the two sides still hold different bytes at different
# slots, is a concurrent dual re-read of BOTH sides pinned at
# minContextSlot=max(slots) instead of another sequential chase:
# measured on the near-gate PumpSwap mint (2026-12-26), sequential
# chases landed the re-read ~10-30 slots past the side it chased
# (one full limiter wait on an actively trading pool), so the
# final pair still differed in bytes in 13 of 28 poll attempts and
# no valid quote landed inside the 120 s component bound. A dual
# pin makes both providers answer at their heads at nearly the
# same wall time, which is the only way byte identity of volatile
# accounts can hold without relaxing it. Worst-case grants per
# attempt rise by one (evidence 4 -> 5, background 6 -> 7) and
# only on attempts that would otherwise fail; bars unchanged.
EVIDENCE_ALIGNMENT_REREAD_CAP = 2
BACKGROUND_ALIGNMENT_REREAD_CAP = 4

# Batch 43: transient slot-timing failure classes. These tokens mean
# the dual read lost a timing lottery -- volatile pool/vault bytes
# moved between the two providers' slots, the aligned re-reads did
# not converge inside the slot-gap bar, or the RPC limiter deadline
# expired before the grants landed. They are not provider illness
# (429/transport has its own schedule) and not evidence against the
# mint: a fresh attempt is a brand-new dual read that must still
# pass byte identity and the slot-gap bar, unchanged. Measured on
# the hot PumpSwap mint 3oUZobaF (2026-12-26): successful quotes
# landed in pairs ~60 s apart, then droughts of 300-550 s while
# attempts failed with this class and the hot retry exponent
# (15/30/60 s) plus 10-45 s failed-fetch durations spaced attempts
# past the 120 s envelope component bound. Hot/near-gate pollers
# retry this class on the flat base delay; the failure counter
# still increments for observability.
TRANSIENT_SLOT_TIMING_TOKENS = (
    "state_conflict", "slot_gap", "slot_deadline_expired",
)


def is_transient_slot_timing_result(result) -> bool:
    """True when a recorded poll result is the transient timing class."""
    if not isinstance(result, str):
        return False
    return any(token in result for token in TRANSIENT_SLOT_TIMING_TOKENS)

from .pump_account_decoders import (
    PUMP_FEES_PROGRAM_ID,
    PUMP_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    decode_pump_fee_config,
    decode_pump_global_fees,
    decode_pumpswap_global_config,
    decode_token2022_transfer_fee_config,
)


class PumpFeeEvidenceError(ValueError):
    pass


@dataclass(frozen=True)
class RpcAccountEvidence:
    address: str
    owner: str
    data: bytes
    slot: int


@dataclass(frozen=True)
class DualRpcFeeEvidence:
    kind: str
    address: str
    provider_a_slot: int
    provider_b_slot: int
    conservative_slot: int
    account_digest: str
    decoded: Any


def _validate_rpc_pair(rpc_a: str, rpc_b: str) -> None:
    a, b = urlparse(rpc_a), urlparse(rpc_b)
    if a.scheme != "https" or b.scheme != "https" or not a.hostname or not b.hostname:
        raise PumpFeeEvidenceError("two_https_rpc_providers_required")
    if a.hostname == b.hostname:
        raise PumpFeeEvidenceError("independent_rpc_hosts_required")


async def _post_rpc_json(session, url: str, headers: dict, body: dict, error_prefix: str,
                         *, priority: str = "background", caller: str = "pump_fee_evidence",
                         aged: bool = False):
    """Bounded retry for transient 5xx; 429 defers to shared cooldown.

    Retrying a 429 inline would spend another scarce background slot and
    retain the caller through the cooldown. Record the shared provider
    cooldown and fail this observation; the durable poll scheduler retries
    later. Dual-RPC quorum is never relaxed.
    """
    last_status = None
    for attempt in range(3):
        try:
            await wait_for_rpc_url(url, priority=priority, caller=caller,
                                   aged=aged and attempt == 0, deadline_seconds=20.0 if priority == "evidence" else 45.0)
            async with session.post(url, headers=headers, json=body) as response:
                if response.status == 200:
                    return await response.json(content_type=None)
                last_status = response.status
                if response.status == 429:
                    record_rpc_rate_limit(url, response.headers.get("Retry-After"))
                    raise PumpFeeEvidenceError(f"{error_prefix}_http_429")
                if response.status not in {500, 502, 503, 504}:
                    raise PumpFeeEvidenceError(f"{error_prefix}_http_{response.status}")
                retry_after = response.headers.get("Retry-After", "")
                try:
                    delay = min(1.5, max(0.0, float(retry_after)))
                except (TypeError, ValueError):
                    delay = 0.25 * (attempt + 1)
        except PumpFeeEvidenceError:
            raise
        except TimeoutError as exc:
            if str(exc) == "rpc_slot_deadline_expired":
                raise PumpFeeEvidenceError(f"{error_prefix}_slot_deadline_expired") from None
            raise
        except (aiohttp.ClientError, asyncio.TimeoutError):
            if attempt == 2:
                raise PumpFeeEvidenceError(f"{error_prefix}_transport_failed") from None
            delay = 0.25 * (attempt + 1)
        if attempt < 2:
            await asyncio.sleep(delay)
    raise PumpFeeEvidenceError(f"{error_prefix}_http_{last_status or 503}")


async def _rpc_account(
    session: aiohttp.ClientSession, url: str, bearer: str, address: str,
    *, priority: str = "background", min_context_slot: int | None = None,
) -> RpcAccountEvidence:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    config = {"encoding": "base64", "commitment": "confirmed"}
    if min_context_slot is not None:
        config["minContextSlot"] = min_context_slot
    try:
        payload = await _post_rpc_json(
            session, url, headers,
            {"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
             "params": [address, config]},
            "rpc", priority=priority,
        )
    except PumpFeeEvidenceError:
        raise
    except Exception:
        raise PumpFeeEvidenceError("rpc_account_transport_failed") from None
    if not isinstance(payload, dict) or payload.get("error"):
        raise PumpFeeEvidenceError("rpc_account_response_invalid")
    result = payload.get("result")
    context = result.get("context") if isinstance(result, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    slot = context.get("slot") if isinstance(context, dict) else None
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise PumpFeeEvidenceError("rpc_account_slot_invalid")
    if min_context_slot is not None and slot < min_context_slot:
        raise PumpFeeEvidenceError("rpc_account_context_behind_minimum")
    if not isinstance(value, dict):
        raise PumpFeeEvidenceError("rpc_account_missing")
    owner, data = value.get("owner"), value.get("data")
    if not isinstance(owner, str) or not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
        raise PumpFeeEvidenceError("rpc_account_encoding_invalid")
    try:
        raw = base64.b64decode(data[0], validate=True)
    except Exception:
        raise PumpFeeEvidenceError("rpc_account_base64_invalid") from None
    if not raw:
        raise PumpFeeEvidenceError("rpc_account_empty")
    return RpcAccountEvidence(address, owner, raw, slot)


async def _rpc_multiple_accounts(
    session: aiohttp.ClientSession, url: str, bearer: str,
    addresses: list[str], min_context_slot: int | None = None,
    *, priority: str = "background", aged: bool = False,
    allow_missing: frozenset = frozenset(),
) -> list:
    # allow_missing: candidate accounts (e.g. derived vault ATAs for
    # both token programs) that may legitimately not exist; they come
    # back as None and the dual caller requires both providers to
    # agree on missingness exactly like byte identity.
    """Fetch a bounded account set at one provider context slot."""
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    config = {"encoding": "base64", "commitment": "confirmed"}
    if min_context_slot is not None:
        config["minContextSlot"] = min_context_slot
    try:
        payload = await _post_rpc_json(
            session, url, headers,
            {"jsonrpc": "2.0", "id": 1, "method": "getMultipleAccounts",
             "params": [addresses, config]},
            "rpc_multiple_accounts", priority=priority, aged=aged,
        )
    except PumpFeeEvidenceError:
        raise
    except Exception:
        raise PumpFeeEvidenceError("rpc_multiple_accounts_transport_failed") from None
    if not isinstance(payload, dict) or payload.get("error"):
        raise PumpFeeEvidenceError("rpc_multiple_accounts_response_invalid")
    result = payload.get("result")
    context = result.get("context") if isinstance(result, dict) else None
    values = result.get("value") if isinstance(result, dict) else None
    slot = context.get("slot") if isinstance(context, dict) else None
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise PumpFeeEvidenceError("rpc_multiple_accounts_slot_invalid")
    if min_context_slot is not None and slot < min_context_slot:
        raise PumpFeeEvidenceError("rpc_multiple_accounts_context_behind_minimum")
    if not isinstance(values, list) or len(values) != len(addresses):
        raise PumpFeeEvidenceError("rpc_multiple_accounts_value_invalid")
    rows = []
    for address, value in zip(addresses, values):
        if value is None and address in allow_missing:
            rows.append(None)
            continue
        if value is None:
            # Batch 49: a missing non-candidate account is NOT
            # raised here. Existence is a dual-provider judgement:
            # both sides missing is a confirmed nonexistence, one
            # side missing is an existence disagreement. The batch
            # caller judges the pair together; raising inside one
            # provider's read made every rpc_account_missing
            # unattributable (which account, which side) and
            # indistinguishable from a single lagging provider.
            rows.append(None)
            continue
        if not isinstance(value, dict):
            raise PumpFeeEvidenceError("rpc_account_encoding_invalid")
        owner, data = value.get("owner"), value.get("data")
        if not isinstance(owner, str) or not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
            raise PumpFeeEvidenceError("rpc_account_encoding_invalid")
        try:
            raw = base64.b64decode(data[0], validate=True)
        except Exception:
            raise PumpFeeEvidenceError("rpc_account_base64_invalid") from None
        if not raw:
            raise PumpFeeEvidenceError("rpc_account_empty")
        rows.append(RpcAccountEvidence(address, owner, raw, slot))
    return rows


async def _aligned_reread(awaitable, gap_reason: str):
    """One slot-aligned re-read; a provider still answering behind
    minContextSlot is the canonical slot gap, not a new failure class
    callers would have to learn. Transport/429 reasons pass through."""
    try:
        return await awaitable
    except PumpFeeEvidenceError as exc:
        if "context_behind_minimum" in str(exc):
            raise PumpFeeEvidenceError(gap_reason) from None
        raise


async def fetch_dual_rpc_account_batch(
    session: aiohttp.ClientSession, *, addresses: list[str], rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "", min_context_slot: int | None = None,
    max_slot_gap: int = 2, priority: str = "background",
    allow_missing: frozenset = frozenset(),
    account_classes: tuple | None = None,
) -> dict:
    """Fetch one account batch from each independent RPC and require byte-identical quorum.

    Slot-gap alignment (2026-12-18): independent per-provider queues
    granted the two sides minutes apart, so PumpSwap batches failed
    slot_gap 100% while states agreed. Hot callers pass
    priority="evidence"; if the gap still exceeds the unchanged
    max_slot_gap, the lagging side is re-read with
    minContextSlot=<leading slot> (one extra grant on one provider,
    same pacing ceiling) and byte identity + gap are re-judged.
    Batch 48: the final alignment round re-reads both sides
    concurrently pinned at the leading slot when bytes still
    differ. A state conflict is never retried into agreement: the
    same byte-identity and slot-gap bars judge every round.
    """
    _validate_rpc_pair(rpc_a, rpc_b)
    if (not isinstance(addresses, list) or not addresses or len(addresses) > 100
            or any(not isinstance(address, str) or not address for address in addresses)
            or len(set(addresses)) != len(addresses)
            or isinstance(max_slot_gap, bool) or not isinstance(max_slot_gap, int) or max_slot_gap < 0
            or (min_context_slot is not None and (
                isinstance(min_context_slot, bool) or not isinstance(min_context_slot, int)
                or min_context_slot <= 0
            ))):
        raise PumpFeeEvidenceError("rpc_account_batch_request_invalid")
    if addresses[0] in allow_missing or not allow_missing.issubset(set(addresses)):
        raise PumpFeeEvidenceError("rpc_account_batch_request_invalid")
    if account_classes is not None and (
            len(account_classes) != len(addresses)
            or any(not isinstance(c, str) or not c
                   or not all(ch.isalnum() or ch == "_" for ch in c)
                   for c in account_classes)):
        raise PumpFeeEvidenceError("rpc_account_batch_request_invalid")
    reread_cap = (EVIDENCE_ALIGNMENT_REREAD_CAP
                  if priority == "evidence"
                  else BACKGROUND_ALIGNMENT_REREAD_CAP)
    rereads = 0
    rounds = 0
    dual_reread = False
    rows_a, rows_b = await asyncio.gather(
        _rpc_multiple_accounts(session, rpc_a, bearer_a, addresses,
                               min_context_slot, priority=priority,
                               allow_missing=allow_missing),
        _rpc_multiple_accounts(session, rpc_b, bearer_b, addresses,
                               min_context_slot, priority=priority,
                               allow_missing=allow_missing),
    )

    def _missing_indexes():
        both, one = [], []
        for i, address in enumerate(addresses):
            if address in allow_missing:
                continue
            if rows_a[i] is None and rows_b[i] is None:
                both.append(i)
            elif rows_a[i] is None or rows_b[i] is None:
                one.append(i)
        return both, one

    def _raise_confirmed_missing(indexes):
        classes = ",".join(
            account_classes[i] if account_classes else "unknown"
            for i in indexes)
        first = account_classes[indexes[0]] if account_classes else "unknown"
        LOG.warning(
            "rpc_account_batch_confirmed_missing classes=%s priority=%s",
            classes, priority)
        raise PumpFeeEvidenceError(
            f"rpc_account_confirmed_missing:{first}"
            f":classes={classes}")

    def _raise_existence_conflict(index):
        # One provider holds the primary account and the other
        # reports it missing: existence disagreement, judged with
        # the same state-conflict token as byte disagreement.
        account_class = account_classes[index] if account_classes else "unknown"
        address = addresses[index]
        account_a, account_b = rows_a[index], rows_b[index]
        raise PumpFeeEvidenceError(
            f"fee_account_provider_state_conflict_{account_class}"
            f":{address[:10]}:classes={account_class}"
            f":slots={account_a.slot if account_a else None}"
            f"/{account_b.slot if account_b else None}"
            f":rereads=0")

    # Batch 49: existence is judged on the pair before any
    # alignment chase. Both providers missing a required account
    # in the same batch is the only confirmed-nonexistence proof
    # (a single provider's None can be lag or a just-closed
    # account and stays a disagreement). No extra grants are spent
    # aligning a batch whose required account does not exist.
    _both, _one = _missing_indexes()
    if _both:
        _raise_confirmed_missing(_both)
    if 0 in _one:
        _raise_existence_conflict(0)
    # Volatile accounts (pool/vault/supply) change between reads:
    # differing bytes at differing slots is timing, not disagreement.
    # Re-read the lagging side aligned (evidence cap 2 rounds,
    # background 4, alternating on overshoot); final byte-identity
    # + gap bar unchanged, same-slot disagreement fails closed
    # without retry. Batch 48: on the final round, when bytes
    # still differ at differing slots, re-read BOTH sides
    # concurrently pinned at the leading slot instead of chasing
    # one side past the other (see cap comment above).
    while rounds < reread_cap:
        if rows_a[0] is None or rows_b[0] is None:
            break
        identical = all(
            (account_a is None and account_b is None)
            or (account_a is not None and account_b is not None
                and account_a.owner == account_b.owner
                and account_a.data == account_b.data)
            for account_a, account_b in zip(rows_a, rows_b))
        if rows_a[0].slot == rows_b[0].slot:
            break
        if identical and abs(rows_a[0].slot - rows_b[0].slot) <= max_slot_gap:
            break
        rounds += 1
        if not identical and rounds >= reread_cap:
            dual_reread = True
            rereads += 2
            pin_slot = max(rows_a[0].slot, rows_b[0].slot)
            rows_a, rows_b = await asyncio.gather(
                _aligned_reread(
                    _rpc_multiple_accounts(
                        session, rpc_a, bearer_a, addresses, pin_slot,
                        priority=priority, aged=True,
                        allow_missing=allow_missing),
                    "rpc_account_batch_provider_slot_gap"),
                _aligned_reread(
                    _rpc_multiple_accounts(
                        session, rpc_b, bearer_b, addresses, pin_slot,
                        priority=priority, aged=True,
                        allow_missing=allow_missing),
                    "rpc_account_batch_provider_slot_gap"),
            )
            break
        rereads += 1
        if rows_a[0].slot < rows_b[0].slot:
            rows_a = await _aligned_reread(
                _rpc_multiple_accounts(
                    session, rpc_a, bearer_a, addresses, rows_b[0].slot,
                    priority=priority, aged=True,
                    allow_missing=allow_missing),
                "rpc_account_batch_provider_slot_gap")
        else:
            rows_b = await _aligned_reread(
                _rpc_multiple_accounts(
                    session, rpc_b, bearer_b, addresses, rows_a[0].slot,
                    priority=priority, aged=True,
                    allow_missing=allow_missing),
                "rpc_account_batch_provider_slot_gap")
    # A re-read can itself land on a just-closed account: re-judge
    # existence on the final pair before the conflict accounting
    # below dereferences slots.
    _both, _one = _missing_indexes()
    if _both:
        _raise_confirmed_missing(_both)
    if 0 in _one:
        _raise_existence_conflict(0)
    # Batch 19: record every conflicting account class. The
    # primary class rides in the error token before the first
    # colon so existing sanitizers keep it and poll-state /
    # acceptance aggregate conflicts by class in the DB.
    conflicts = []
    for index, (address, account_a, account_b) in enumerate(
            zip(addresses, rows_a, rows_b)):
        if account_a is None and account_b is None:
            continue
        if account_a is None or account_b is None \
                or account_a.owner != account_b.owner \
                or account_a.data != account_b.data:
            conflicts.append((
                account_classes[index] if account_classes else "unknown",
                address, account_a, account_b))
    conflict_classes = ",".join(c[0] for c in conflicts)
    if abs(rows_a[0].slot - rows_b[0].slot) > max_slot_gap:
        LOG.warning(
            "rpc_account_batch_slot_gap classes=%s slots=%s/%s "
            "rereads=%d cap=%d rounds=%d dual=%s priority=%s",
            conflict_classes or "none", rows_a[0].slot, rows_b[0].slot,
            rereads, reread_cap, rounds, dual_reread, priority)
        raise PumpFeeEvidenceError(
            "rpc_account_batch_provider_slot_gap"
            f":classes={conflict_classes or 'none'}"
            f":slots={rows_a[0].slot}/{rows_b[0].slot}"
            f":rereads={rereads}")
    if conflicts:
        account_class, address, account_a, account_b = conflicts[0]
        LOG.warning(
            "rpc_account_batch_conflict class=%s classes=%s "
            "address=%s slots=%s/%s rereads=%d cap=%d rounds=%d "
            "dual=%s priority=%s",
            account_class, conflict_classes, address[:10],
            account_a.slot if account_a else None,
            account_b.slot if account_b else None,
            rereads, reread_cap, rounds, dual_reread, priority)
        raise PumpFeeEvidenceError(
            f"fee_account_provider_state_conflict_{account_class}"
            f":{address[:10]}:classes={conflict_classes}"
            f":slots={account_a.slot if account_a else None}"
            f"/{account_b.slot if account_b else None}"
            f":rereads={rereads}")
    return {address: (account_a, account_b)
            for address, account_a, account_b
            in zip(addresses, rows_a, rows_b)}


async def fetch_dual_rpc_fee_evidence(
    session: aiohttp.ClientSession,
    *,
    kind: str,
    address: str,
    rpc_a: str,
    rpc_b: str,
    bearer_a: str = "",
    bearer_b: str = "",
    max_slot_gap: int = 2, priority: str = "background",
) -> DualRpcFeeEvidence:
    """Fetch one account independently twice, require byte-identical data and owners."""
    _validate_rpc_pair(rpc_a, rpc_b)
    if not isinstance(address, str) or not address or max_slot_gap < 0:
        raise PumpFeeEvidenceError("fee_account_request_invalid")
    a, b = await asyncio.gather(
        _rpc_account(session, rpc_a, bearer_a, address, priority=priority),
        _rpc_account(session, rpc_b, bearer_b, address, priority=priority),
    )
    for _ in range(2):
        if a.slot == b.slot:
            break
        if a.owner == b.owner and a.data == b.data \
                and abs(a.slot - b.slot) <= max_slot_gap:
            break
        if a.slot < b.slot:
            a = await _aligned_reread(
                _rpc_account(session, rpc_a, bearer_a, address,
                             priority=priority, min_context_slot=b.slot),
                "fee_account_provider_slot_gap")
        else:
            b = await _aligned_reread(
                _rpc_account(session, rpc_b, bearer_b, address,
                             priority=priority, min_context_slot=a.slot),
                "fee_account_provider_slot_gap")
    if a.owner != b.owner or a.data != b.data:
        raise PumpFeeEvidenceError("fee_account_provider_state_conflict")
    if abs(a.slot - b.slot) > max_slot_gap:
        raise PumpFeeEvidenceError("fee_account_provider_slot_gap")
    expected = {
        "pump_global": PUMP_PROGRAM_ID,
        "pump_fee_config": PUMP_FEES_PROGRAM_ID,
        "pumpswap_global_config": PUMPSWAP_PROGRAM_ID,
        "token_2022_mint": TOKEN_2022_PROGRAM_ID,
    }.get(kind)
    if expected is None:
        raise PumpFeeEvidenceError("fee_account_kind_unsupported")
    if a.owner != expected:
        raise PumpFeeEvidenceError("fee_account_owner_mismatch")
    if kind == "pump_global":
        decoded = decode_pump_global_fees(a.data, actual_owner=a.owner)
    elif kind == "pump_fee_config":
        decoded = decode_pump_fee_config(a.data, actual_owner=a.owner)
    elif kind == "pumpswap_global_config":
        decoded = decode_pumpswap_global_config(a.data, actual_owner=a.owner)
    else:
        if len(a.data) == 82 and a.data[45] == 1:
            decoded = None
        else:
            try:
                decoded = decode_token2022_transfer_fee_config(a.data, actual_owner=a.owner)
            except Exception as exc:
                if "extension_missing" not in str(exc):
                    raise
                decoded = None  # valid Token-2022 mint without TransferFeeConfig
    import hashlib
    digest = hashlib.sha256(a.owner.encode() + b"\\0" + a.data).hexdigest()
    return DualRpcFeeEvidence(
        kind, address, a.slot, b.slot, min(a.slot, b.slot), digest, decoded
    )


def derive_pump_fee_account_addresses(mint: str) -> dict[str, str]:
    """Derive the pinned Pump Global and Pump FeeConfig PDAs for a bonding curve."""
    from solders.pubkey import Pubkey
    try:
        pump = Pubkey.from_string(PUMP_PROGRAM_ID)
        fee_program = Pubkey.from_string(PUMP_FEES_PROGRAM_ID)
        mint_key = Pubkey.from_string(mint)
    except Exception:
        raise PumpFeeEvidenceError("pump_fee_pda_input_invalid") from None
    global_address = Pubkey.find_program_address([b"global"], pump)[0]
    fee_config = Pubkey.find_program_address([b"fee_config", bytes(pump)], fee_program)[0]
    return {"global": str(global_address), "fee_config": str(fee_config), "mint": str(mint_key)}


async def fetch_dual_rpc_epoch(
    session: aiohttp.ClientSession, *, rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "", priority: str = "background",
) -> int:
    """Require both providers to report the same current Solana epoch."""
    _validate_rpc_pair(rpc_a, rpc_b)

    async def read(url: str, bearer: str) -> int:
        headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
        try:
            payload = await _post_rpc_json(
                session, url, headers,
                {"jsonrpc": "2.0", "id": 1, "method": "getEpochInfo", "params": []},
                "rpc_epoch", priority=priority,
            )
        except PumpFeeEvidenceError:
            raise
        except Exception:
            raise PumpFeeEvidenceError("rpc_epoch_transport_failed") from None
        result = payload.get("result") if isinstance(payload, dict) else None
        epoch = result.get("epoch") if isinstance(result, dict) else None
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise PumpFeeEvidenceError("rpc_epoch_response_invalid")
        return epoch

    epoch_a, epoch_b = await asyncio.gather(read(rpc_a, bearer_a), read(rpc_b, bearer_b))
    if epoch_a != epoch_b:
        raise PumpFeeEvidenceError("rpc_epoch_provider_disagreement")
    return epoch_a


async def fetch_dual_rpc_mint_fee_evidence(
    session: aiohttp.ClientSession, *, mint: str, rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "", max_slot_gap: int = 2,
    priority: str = "background",
) -> tuple[str, DualRpcFeeEvidence | None]:
    """Verify mint owner/data on both RPCs; decode Token-2022 transfer fees when present."""
    _validate_rpc_pair(rpc_a, rpc_b)
    a, b = await asyncio.gather(
        _rpc_account(session, rpc_a, bearer_a, mint, priority=priority),
        _rpc_account(session, rpc_b, bearer_b, mint, priority=priority),
    )
    if a.owner != b.owner or a.data != b.data:
        raise PumpFeeEvidenceError("mint_provider_state_conflict")
    if abs(a.slot - b.slot) > max_slot_gap:
        if a.slot <= b.slot:
            a = await _aligned_reread(
                _rpc_account(session, rpc_a, bearer_a, mint,
                             priority=priority, min_context_slot=b.slot),
                "mint_provider_slot_gap")
        else:
            b = await _aligned_reread(
                _rpc_account(session, rpc_b, bearer_b, mint,
                             priority=priority, min_context_slot=a.slot),
                "mint_provider_slot_gap")
        if a.owner != b.owner or a.data != b.data:
            raise PumpFeeEvidenceError("mint_provider_state_conflict")
    if abs(a.slot - b.slot) > max_slot_gap:
        raise PumpFeeEvidenceError("mint_provider_slot_gap")
    if a.owner == "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA":
        if len(a.data) != 82 or a.data[45] != 1:
            raise PumpFeeEvidenceError("spl_mint_layout_invalid")
        import hashlib
        digest = hashlib.sha256(a.owner.encode() + b"\\0" + a.data).hexdigest()
        decoded = {
            "supply_raw": int.from_bytes(a.data[36:44], "little"),
            "decimals": a.data[44],
            "initialized": True,
            "account_data_len": len(a.data),
        }
        evidence = DualRpcFeeEvidence(
            "spl_token_mint", mint, a.slot, b.slot, min(a.slot, b.slot), digest, decoded
        )
        return a.owner, evidence
    if a.owner != TOKEN_2022_PROGRAM_ID:
        raise PumpFeeEvidenceError("mint_token_program_unknown")
    if len(a.data) < 82 or a.data[45] != 1 or a.data[44] > 18:
        raise PumpFeeEvidenceError("token_2022_mint_base_layout_invalid")
    if len(a.data) == 82 and a.data[45] == 1:
        decoded = None  # base-length Token-2022 mint has no transfer-fee extension
    else:
        try:
            decoded = decode_token2022_transfer_fee_config(a.data, actual_owner=a.owner)
        except Exception as exc:
            if "extension_missing" not in str(exc):
                raise
            decoded = None  # extension-bearing mint without TransferFeeConfig
    import hashlib
    digest = hashlib.sha256(a.owner.encode() + b"\\0" + a.data).hexdigest()
    evidence = DualRpcFeeEvidence(
        "token_2022_mint", mint, a.slot, b.slot, min(a.slot, b.slot), digest, decoded
    )
    return a.owner, evidence
