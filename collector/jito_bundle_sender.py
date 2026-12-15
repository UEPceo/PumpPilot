"""Multi-region Jito bundle sender, disabled by default (ULL speed PR 5).

This module is implementation only. It builds and validates bundles
(swap transaction(s) plus a SystemProgram tip transfer sized by
``collector.jito_tip_policy``) and can submit them to regional Jito Block
Engine ``sendBundle`` endpoints through an injectable HTTP transport.

Safety contract, fail-closed at every layer:

- Disabled unless ``JITO_BUNDLE_SENDER_ENABLED=true`` is set explicitly.
  With the flag off, ``send_bundle`` raises before touching the transport
  and nothing in this module performs network I/O at import or build time.
- This module never signs. Callers supply swap transactions; the tip
  transaction it builds is unsigned (default signature placeholder), like
  ``collector.pump_instruction_builder``. A real submission additionally
  requires every transaction in the bundle to carry a non-default
  signature, which only the existing gated signing path can produce.
- A real submission additionally requires explicit caller confirmation
  and the existing LIVE gate (``collector.live_gates.evaluate_live_gate``
  with ``require_broadcast=True``: armed by user, mainnet cluster, limits,
  kill switch released, broadcast env approval). The sender adds a route;
  it does not bypass or weaken any gate, and it is not wired into the
  LIVE executor by this change.
- Tips are accepted only from a ``quote_only`` ``JitoTipPlan`` for the
  ``send_bundle`` route, so the net-edge / calibrated-landing-probability
  policy in ``jito_tip_policy`` remains the only tip authority. No tip,
  no bundle: a disabled plan is a hard rejection, never a fallback tip.

Region ordering is configuration order, optionally re-ordered by the
read-only probe results from ``collector.jito_region_probe`` (fastest
healthy region first). Submission tries regions sequentially and stops at
the first accepted bundle; the same signed bundle is never mutated
between attempts.
"""
from __future__ import annotations

import base64
import binascii
import json
import math
import os
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Mapping, Sequence
from urllib.parse import urlparse

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import Message
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from .jito_region_probe import MAX_ENDPOINTS, parse_jito_region_endpoints
from .jito_tip_policy import JitoTipPlan
from .live_gates import LiveGateState, evaluate_live_gate

# Public Jito tip accounts. Must stay identical to the set the finalized
# reconciliation evidence accepts (collector.live_rpc._JITO_TIP_ACCOUNTS);
# a test pins the two sets together so they cannot drift silently.
JITO_TIP_ACCOUNTS = frozenset({
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
})
SYSTEM_PROGRAM_ID = Pubkey.default()
# Jito bundles carry at most five transactions; one slot is the tip.
MAX_BUNDLE_TRANSACTIONS = 5
# Solana's packet size bound for a serialized transaction.
MAX_TRANSACTION_BYTES = 1232
MAX_RESPONSE_BYTES = 64 * 1024
_BUNDLE_ID_RE = re.compile(r"^[0-9a-fA-F]{64}$")


class JitoBundleError(ValueError):
    """Fail-closed rejection; the message is a stable machine-readable code."""


class JitoBundleSendError(RuntimeError):
    """All configured regions rejected or failed; carries per-region attempts."""

    def __init__(self, code: str, attempts: list[dict[str, Any]]):
        super().__init__(code)
        self.code = code
        self.attempts = attempts


@dataclass(frozen=True)
class JitoBundleSenderConfig:
    enabled: bool
    endpoints: tuple[str, ...]
    timeout_seconds: float


@dataclass(frozen=True)
class JitoBundle:
    """Swap transaction(s) followed by exactly one tip transaction, base64."""

    transactions_b64: tuple[str, ...]
    tip_lamports: int
    tip_account: str
    payer: str


# Injectable transport: (endpoint, json_payload, timeout_seconds) ->
# (http_status, raw_response_bytes). Tests supply a fake; production code
# may use aiohttp_transport(session). The sender itself opens no sockets.
BundleTransport = Callable[[str, dict[str, Any], float], Awaitable[tuple[int, bytes]]]


def load_jito_bundle_sender_config(env: Mapping[str, str] | None = None) -> JitoBundleSenderConfig:
    """Sender settings; disabled unless explicitly enabled, like the probes."""
    env = os.environ if env is None else env
    raw_enabled = str(env.get("JITO_BUNDLE_SENDER_ENABLED", "false")).strip().lower()
    if raw_enabled not in {"true", "false", "1", "0"}:
        raise RuntimeError("jito_bundle_sender_enabled_invalid")
    if raw_enabled not in {"true", "1"}:
        return JitoBundleSenderConfig(False, (), 1.5)
    try:
        endpoints = parse_bundle_endpoints(str(env.get("JITO_BUNDLE_SENDER_URLS", "")))
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    try:
        timeout = float(env.get("JITO_BUNDLE_SENDER_TIMEOUT_SECONDS", "1.5"))
    except (TypeError, ValueError) as exc:
        raise RuntimeError("jito_bundle_sender_timeout_invalid") from exc
    if not math.isfinite(timeout) or not 0.25 <= timeout <= 5:
        raise RuntimeError("jito_bundle_sender_timeout_out_of_range")
    return JitoBundleSenderConfig(True, endpoints, timeout)


def parse_bundle_endpoints(raw: str) -> tuple[str, ...]:
    """Validate regional sendBundle endpoints (https Jito hosts, bundles path)."""
    endpoints = parse_jito_region_endpoints(raw)
    for endpoint in endpoints:
        if urlparse(endpoint).path != "/api/v1/bundles":
            raise ValueError("jito_bundle_endpoint_path_invalid")
    return endpoints


def order_regions(
    endpoints: Sequence[str],
    probe_results: Sequence[Mapping[str, Any]] | None = None,
) -> tuple[str, ...]:
    """Order regions fastest-healthy first using probe results, else as configured.

    Probe rows come from ``probe_jito_regions`` and carry getTipAccounts
    URLs, so regions are matched by host. Regions without a healthy probe
    row keep their configured relative order after the healthy ones; a
    failed probe never removes a region from the fallback list.
    """
    if not isinstance(endpoints, (list, tuple)) or not 1 <= len(endpoints) <= MAX_ENDPOINTS:
        raise JitoBundleError("jito_bundle_endpoints_invalid")
    validated = parse_bundle_endpoints(",".join(endpoints))
    if not probe_results:
        return validated
    health: dict[str, tuple[bool, float]] = {}
    for row in probe_results:
        if not isinstance(row, Mapping):
            continue
        host = (urlparse(str(row.get("endpoint", ""))).hostname or "").lower()
        latency = row.get("latency_ms")
        if host and row.get("ok") is True and isinstance(latency, (int, float)) \
                and not isinstance(latency, bool) and math.isfinite(latency):
            health[host] = (True, float(latency))
    indexed = list(enumerate(validated))

    def key(item: tuple[int, str]) -> tuple[int, float, int]:
        index, endpoint = item
        host = (urlparse(endpoint).hostname or "").lower()
        ok, latency = health.get(host, (False, float("inf")))
        return (0 if ok else 1, latency, index)

    return tuple(endpoint for _, endpoint in sorted(indexed, key=key))


def _pubkey(value: str, field: str) -> Pubkey:
    if not isinstance(value, str) or not value:
        raise JitoBundleError(f"jito_bundle_{field}_invalid")
    try:
        return Pubkey.from_string(value)
    except Exception:
        raise JitoBundleError(f"jito_bundle_{field}_invalid") from None


def _validate_tip_plan(tip_plan: JitoTipPlan) -> int:
    if not isinstance(tip_plan, JitoTipPlan):
        raise JitoBundleError("jito_bundle_tip_plan_invalid")
    if tip_plan.route_mode != "send_bundle":
        raise JitoBundleError("jito_bundle_tip_plan_route_invalid")
    if tip_plan.status != "quote_only" or tip_plan.selected_percentile is None:
        raise JitoBundleError("jito_bundle_tip_plan_not_authorized")
    tip = tip_plan.tip_lamports
    if isinstance(tip, bool) or not isinstance(tip, int) or tip <= 0:
        raise JitoBundleError("jito_bundle_tip_lamports_invalid")
    if tip > tip_plan.max_economic_tip_lamports:
        raise JitoBundleError("jito_bundle_tip_exceeds_policy_cap")
    return tip


def _decode_transaction(raw_b64: Any, field: str) -> VersionedTransaction:
    if not isinstance(raw_b64, str) or not raw_b64:
        raise JitoBundleError(f"jito_bundle_{field}_invalid")
    try:
        raw = base64.b64decode(raw_b64, validate=True)
    except (binascii.Error, ValueError):
        raise JitoBundleError(f"jito_bundle_{field}_invalid") from None
    if not raw or len(raw) > MAX_TRANSACTION_BYTES:
        raise JitoBundleError(f"jito_bundle_{field}_size_invalid")
    try:
        return VersionedTransaction.from_bytes(raw)
    except Exception:
        raise JitoBundleError(f"jito_bundle_{field}_unparseable") from None


def build_tip_instruction(*, payer: str, tip_account: str, tip_lamports: int) -> Instruction:
    """Unsigned SystemProgram transfer of the planned tip to a Jito tip account."""
    if tip_account not in JITO_TIP_ACCOUNTS:
        raise JitoBundleError("jito_bundle_tip_account_not_recognized")
    if isinstance(tip_lamports, bool) or not isinstance(tip_lamports, int) or tip_lamports <= 0:
        raise JitoBundleError("jito_bundle_tip_lamports_invalid")
    data = (2).to_bytes(4, "little") + tip_lamports.to_bytes(8, "little")
    return Instruction(
        SYSTEM_PROGRAM_ID,
        data,
        [
            AccountMeta(_pubkey(payer, "payer"), True, True),
            AccountMeta(_pubkey(tip_account, "tip_account"), False, True),
        ],
    )


def build_unsigned_tip_transaction(
    *, payer: str, tip_account: str, tip_lamports: int, recent_blockhash: str,
) -> str:
    """Compile the tip transfer into a legacy unsigned transaction (base64).

    The signature slot holds the default placeholder; signing stays with
    the existing gated LIVE signing path, never with this module.
    """
    instruction = build_tip_instruction(
        payer=payer, tip_account=tip_account, tip_lamports=tip_lamports,
    )
    try:
        blockhash = Hash.from_string(recent_blockhash)
    except Exception:
        raise JitoBundleError("jito_bundle_recent_blockhash_invalid") from None
    message = Message.new_with_blockhash([instruction], _pubkey(payer, "payer"), blockhash)
    tx = VersionedTransaction.populate(message, [Signature.default()])
    return base64.b64encode(bytes(tx)).decode("ascii")


def build_bundle(
    *,
    swap_transactions_b64: Sequence[str],
    tip_plan: JitoTipPlan,
    tip_account: str,
    payer: str,
    recent_blockhash: str,
) -> JitoBundle:
    """Assemble swap transaction(s) + unsigned tip transaction into a bundle.

    Construction and validation only: no signing, no network. The tip
    amount comes exclusively from the authorized tip plan.
    """
    tip_lamports = _validate_tip_plan(tip_plan)
    if not isinstance(swap_transactions_b64, (list, tuple)) \
            or not 1 <= len(swap_transactions_b64) <= MAX_BUNDLE_TRANSACTIONS - 1:
        raise JitoBundleError("jito_bundle_swap_count_invalid")
    payer_key = _pubkey(payer, "payer")
    for raw_b64 in swap_transactions_b64:
        tx = _decode_transaction(raw_b64, "swap_transaction")
        keys = tx.message.account_keys
        if not keys or keys[0] != payer_key:
            raise JitoBundleError("jito_bundle_swap_payer_mismatch")
    tip_tx_b64 = build_unsigned_tip_transaction(
        payer=payer, tip_account=tip_account,
        tip_lamports=tip_lamports, recent_blockhash=recent_blockhash,
    )
    bundle = JitoBundle(
        transactions_b64=tuple(swap_transactions_b64) + (tip_tx_b64,),
        tip_lamports=tip_lamports,
        tip_account=tip_account,
        payer=payer,
    )
    validate_bundle(bundle, tip_plan=tip_plan)
    return bundle


def _validate_tip_transaction(bundle: JitoBundle, tx: VersionedTransaction) -> None:
    message = tx.message
    keys = message.account_keys
    if not keys or str(keys[0]) != bundle.payer:
        raise JitoBundleError("jito_bundle_tip_payer_mismatch")
    instructions = message.instructions
    if len(instructions) != 1:
        raise JitoBundleError("jito_bundle_tip_instruction_count_invalid")
    instruction = instructions[0]
    if instruction.program_id_index >= len(keys) \
            or keys[instruction.program_id_index] != SYSTEM_PROGRAM_ID:
        raise JitoBundleError("jito_bundle_tip_program_invalid")
    accounts = list(instruction.accounts)
    if len(accounts) != 2 or any(index >= len(keys) for index in accounts):
        raise JitoBundleError("jito_bundle_tip_accounts_invalid")
    if str(keys[accounts[0]]) != bundle.payer \
            or str(keys[accounts[1]]) != bundle.tip_account:
        raise JitoBundleError("jito_bundle_tip_accounts_mismatch")
    data = bytes(instruction.data)
    if len(data) != 12 or int.from_bytes(data[:4], "little") != 2:
        raise JitoBundleError("jito_bundle_tip_data_invalid")
    if int.from_bytes(data[4:12], "little") != bundle.tip_lamports:
        raise JitoBundleError("jito_bundle_tip_amount_mismatch")


def validate_bundle(
    bundle: JitoBundle,
    *,
    tip_plan: JitoTipPlan | None = None,
    require_signed: bool = False,
) -> dict[str, Any]:
    """Dry-run validation of bundle structure, limits and tip policy.

    Raises ``JitoBundleError`` on the first violation (fail-closed);
    otherwise returns a report. With ``require_signed=True`` every
    transaction must carry non-default signatures, which an unsigned
    bundle built here never does.
    """
    if not isinstance(bundle, JitoBundle):
        raise JitoBundleError("jito_bundle_invalid")
    if bundle.tip_account not in JITO_TIP_ACCOUNTS:
        raise JitoBundleError("jito_bundle_tip_account_not_recognized")
    if isinstance(bundle.tip_lamports, bool) or not isinstance(bundle.tip_lamports, int) \
            or bundle.tip_lamports <= 0:
        raise JitoBundleError("jito_bundle_tip_lamports_invalid")
    if tip_plan is not None and _validate_tip_plan(tip_plan) != bundle.tip_lamports:
        raise JitoBundleError("jito_bundle_tip_plan_mismatch")
    transactions = bundle.transactions_b64
    if not isinstance(transactions, tuple) \
            or not 2 <= len(transactions) <= MAX_BUNDLE_TRANSACTIONS:
        raise JitoBundleError("jito_bundle_transaction_count_invalid")
    if len(set(transactions)) != len(transactions):
        raise JitoBundleError("jito_bundle_duplicate_transaction")
    payer_key = _pubkey(bundle.payer, "payer")
    signed: list[bool] = []
    for position, raw_b64 in enumerate(transactions):
        tx = _decode_transaction(raw_b64, "transaction")
        keys = tx.message.account_keys
        if not keys or keys[0] != payer_key:
            raise JitoBundleError("jito_bundle_payer_mismatch")
        signatures = list(tx.signatures)
        if not signatures:
            raise JitoBundleError("jito_bundle_signature_missing")
        signed.append(all(sig != Signature.default() for sig in signatures))
        if position == len(transactions) - 1:
            _validate_tip_transaction(bundle, tx)
    if require_signed and not all(signed):
        raise JitoBundleError("jito_bundle_unsigned_transaction")
    return {
        "valid": True,
        "transaction_count": len(transactions),
        "tip_lamports": bundle.tip_lamports,
        "tip_account": bundle.tip_account,
        "payer": bundle.payer,
        "signed": signed,
        "require_signed": require_signed,
    }


def bundle_payload(bundle: JitoBundle) -> dict[str, Any]:
    """The sendBundle JSON-RPC payload for a validated bundle."""
    validate_bundle(bundle)
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sendBundle",
        "params": [list(bundle.transactions_b64), {"encoding": "base64"}],
    }


def dry_run_bundle(
    bundle: JitoBundle,
    *,
    endpoints: Sequence[str] = (),
    probe_results: Sequence[Mapping[str, Any]] | None = None,
    tip_plan: JitoTipPlan | None = None,
) -> dict[str, Any]:
    """Validate and describe exactly what would be sent, without any network I/O."""
    report = validate_bundle(bundle, tip_plan=tip_plan)
    regions = order_regions(endpoints, probe_results) if endpoints else ()
    return {
        **report,
        "dry_run": True,
        "regions": list(regions),
        "payload": bundle_payload(bundle),
    }


def aiohttp_transport(session: Any) -> BundleTransport:
    """Adapt an aiohttp session to the injectable transport (bounded, no redirects)."""
    async def transport(endpoint: str, payload: dict[str, Any], timeout: float) -> tuple[int, bytes]:
        import aiohttp

        async with session.post(
            endpoint,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=timeout),
            allow_redirects=False,
        ) as response:
            raw = await response.content.read(MAX_RESPONSE_BYTES + 1)
            return response.status, raw

    return transport


async def send_bundle(
    bundle: JitoBundle,
    *,
    config: JitoBundleSenderConfig,
    transport: BundleTransport,
    tip_plan: JitoTipPlan,
    gate_state: LiveGateState | None,
    amount_lamports: int,
    confirm: bool = False,
    probe_results: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Submit a signed bundle to the fastest healthy region, with fallback.

    Every precondition is checked before the transport is touched, in
    order: sender flag, explicit confirmation, existing LIVE broadcast
    gate, tip policy, bundle structure and signatures. Any failure
    raises and nothing is sent.
    """
    if not isinstance(config, JitoBundleSenderConfig) or config.enabled is not True:
        raise JitoBundleError("jito_bundle_sender_disabled")
    if confirm is not True:
        raise JitoBundleError("jito_bundle_explicit_confirmation_required")
    gate = evaluate_live_gate(
        gate_state, amount_lamports=amount_lamports, require_broadcast=True,
    )
    if not gate["allowed"]:
        raise JitoBundleError(gate["reason"])
    validate_bundle(bundle, tip_plan=tip_plan, require_signed=True)
    regions = order_regions(config.endpoints, probe_results)
    payload = bundle_payload(bundle)
    attempts: list[dict[str, Any]] = []
    for endpoint in regions:
        try:
            status, raw = await transport(endpoint, payload, config.timeout_seconds)
        except Exception as exc:  # transport failure: try the next region
            attempts.append({"endpoint": endpoint, "ok": False,
                             "error": type(exc).__name__.lower()})
            continue
        if status != 200 or len(raw) > MAX_RESPONSE_BYTES:
            attempts.append({"endpoint": endpoint, "ok": False,
                             "error": f"http_{status}" if status != 200 else "response_too_large"})
            continue
        try:
            body = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            attempts.append({"endpoint": endpoint, "ok": False, "error": "invalid_json"})
            continue
        bundle_id = body.get("result") if isinstance(body, dict) else None
        if not isinstance(body, dict) or body.get("jsonrpc") != "2.0" or body.get("id") != 1 \
                or not isinstance(bundle_id, str) or not _BUNDLE_ID_RE.fullmatch(bundle_id):
            attempts.append({"endpoint": endpoint, "ok": False, "error": "response_shape_invalid"})
            continue
        attempts.append({"endpoint": endpoint, "ok": True, "error": None})
        return {
            "status": "submitted",
            "endpoint": endpoint,
            "bundle_id": bundle_id,
            "tip_lamports": bundle.tip_lamports,
            "attempts": attempts,
        }
    raise JitoBundleSendError("jito_bundle_all_regions_failed", attempts)
