"""Turnkey preflight and explicitly gated Devnet-only signing wrappers.

Pump/PumpSwap Devnet uses a dedicated account binding, separate from the PAPER
wallet. Signing never broadcasts; Mainnet execution remains unavailable.
"""
from __future__ import annotations

import asyncio
import base64
import os
import time
from typing import Any

_CACHE_TTL_SECONDS = 30.0
_cache: dict[str, Any] | None = None
_cache_at = 0.0
_cache_account_id: str | None = None
_cache_account_binding = "paper_account_id"
_cache_lock = asyncio.Lock()


def _configuration() -> dict[str, str]:
    return {
        "api_public_key": os.getenv("TURNKEY_API_PUBLIC_KEY", "").strip(),
        "api_private_key": os.getenv("TURNKEY_API_PRIVATE_KEY", "").strip(),
        # Runtime API credentials must belong to a non-root service user in the
        # dedicated sub-organization. The parent ID is only a guard/audit field.
        "parent_organization_id": os.getenv("TURNKEY_PARENT_ORGANIZATION_ID", "").strip(),
        "organization_id": os.getenv("TURNKEY_SUB_ORGANIZATION_ID", "").strip(),
        "private_key_id": os.getenv("TURNKEY_PRIVATE_KEY_ID", "").strip(),
        "public_key": os.getenv("TURNKEY_SOLANA_PUBLIC_KEY", "").strip(),
        "api_base_url": os.getenv("TURNKEY_API_BASE_URL", "https://api.turnkey.com").strip(),
        "paper_account_id": os.getenv("TURNKEY_PAPER_ACCOUNT_ID", "").strip(),
        "devnet_pump_account_id": os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip(),
        # Mainnet signing account. The user must supply this binding; nothing
        # in the repo invents it. The gate refuses to sign without it.
        "mainnet_account_id": os.getenv("TURNKEY_MAINNET_ACCOUNT_ID", "").strip(),
    }


def describe_turnkey_credential_exposure() -> dict[str, object]:
    """Describe Turnkey credential exposure without returning any secret value.

    Audit §6 F5: the Turnkey API private key lives in the API container
    because the Devnet runners sign through it. That is only justified while
    a Devnet signing path is actually enabled; otherwise the credential is
    loaded without benefit. The API logs a warning at startup when
    ``unused_signing_credential`` is true.
    """
    config = _configuration()
    cluster = os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower()
    runner_enabled = (
        os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() == "true"
        or os.getenv("PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED", "").strip().lower() == "true"
    )
    signing_approved = (
        os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() == "true"
    )
    signing_possible = bool(runner_enabled and signing_approved and cluster == "devnet")
    return {
        "private_key_configured": bool(config["api_private_key"]),
        "devnet_runner_enabled": runner_enabled,
        "signing_approved": signing_approved,
        "execution_cluster": cluster,
        "signing_possible": signing_possible,
        "unused_signing_credential": bool(config["api_private_key"] and not signing_possible),
    }


async def turnkey_connection_status(
    expected_account_id: str | None = None, force_refresh: bool = False,
    account_binding: str = "paper_account_id",
) -> dict[str, Any]:
    """Return redacted Turnkey connectivity and key-match status; never signs."""
    global _cache, _cache_at, _cache_account_id, _cache_account_binding
    if account_binding not in {"paper_account_id", "devnet_pump_account_id", "mainnet_account_id"}:
        raise ValueError("turnkey_account_binding_field_invalid")
    async with _cache_lock:
        now = time.monotonic()
        if (not force_refresh and _cache is not None
                and _cache_account_id == expected_account_id
                and _cache_account_binding == account_binding
                and now - _cache_at < _CACHE_TTL_SECONDS):
            return dict(_cache)

        config = _configuration()
        required = ("api_public_key", "api_private_key", "parent_organization_id",
                    "organization_id", "private_key_id", "public_key", account_binding)
        bound_account_id = config[account_binding]
        missing = [key for key in required if not config[key]]
        execution_cluster = os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower()
        cluster = (
            "devnet" if execution_cluster == "devnet"
            else "mainnet-beta" if execution_cluster == "mainnet-beta"
            else "disabled"
        )
        base_url = config["api_base_url"]
        if (config["parent_organization_id"] and config["organization_id"]
                and config["parent_organization_id"] == config["organization_id"]):
            result = {
                "provider": "turnkey", "status": "parent_organization_cannot_sign",
                "configured": False, "available": False, "missing_fields": [],
                "wallet_public_key": None, "cluster": "disabled",
                "signing_enabled": False, "live_execution_enabled": False,
            }
        elif expected_account_id and bound_account_id and bound_account_id != expected_account_id:
            result = {
                "provider": "turnkey", "status": "account_binding_mismatch",
                "configured": False, "available": False, "missing_fields": [],
                "wallet_public_key": None, "cluster": cluster,
                "signing_enabled": False, "live_execution_enabled": False,
            }
        elif missing:
            result = {
                "provider": "turnkey", "status": "not_configured",
                "configured": False, "available": False,
                "missing_fields": missing, "wallet_public_key": None,
                "cluster": cluster, "signing_enabled": False,
                "live_execution_enabled": False,
            }
        elif expected_account_id is None:
            result = {
                "provider": "turnkey", "status": "account_context_missing",
                "configured": False, "available": False, "missing_fields": [],
                "wallet_public_key": None, "cluster": cluster,
                "signing_enabled": False, "live_execution_enabled": False,
            }
        elif not base_url.startswith("https://") or len(base_url) > 256:
            result = {
                "provider": "turnkey", "status": "invalid_configuration",
                "configured": False, "available": False,
                "missing_fields": [], "wallet_public_key": None,
                "cluster": cluster, "signing_enabled": False,
                "live_execution_enabled": False,
            }
        else:
            try:
                from solana_keychain.turnkey import TurnkeySigner, TurnkeySignerConfig

                signer_config = {
                    key: config[key] for key in (
                        "api_public_key", "api_private_key", "organization_id",
                        "private_key_id", "public_key", "api_base_url",
                    )
                }
                signer = TurnkeySigner(TurnkeySignerConfig(**signer_config))
                available = await asyncio.wait_for(signer.is_available(), timeout=10.0)
                result = {
                    "provider": "turnkey",
                    "status": "connected" if available else "unavailable_or_key_mismatch",
                    "configured": True, "available": bool(available),
                    "missing_fields": [], "wallet_public_key": str(signer.pubkey),
                    "cluster": cluster, "signing_enabled": False,
                    "live_execution_enabled": False,
                }
            except ImportError:
                result = {
                    "provider": "turnkey", "status": "signer_dependency_missing",
                    "configured": True, "available": False, "missing_fields": [],
                    "wallet_public_key": config["public_key"],
                    "cluster": cluster, "signing_enabled": False,
                    "live_execution_enabled": False,
                }
            except asyncio.TimeoutError:
                result = {
                    "provider": "turnkey", "status": "preflight_timeout",
                    "configured": True, "available": False, "missing_fields": [],
                    "wallet_public_key": config["public_key"],
                    "cluster": cluster, "signing_enabled": False,
                    "live_execution_enabled": False,
                }
            except Exception:
                # Do not leak SDK exceptions, HTTP response bodies, or secret values.
                result = {
                    "provider": "turnkey", "status": "preflight_failed",
                    "configured": True, "available": False, "missing_fields": [],
                    "wallet_public_key": config["public_key"],
                    "cluster": cluster, "signing_enabled": False,
                    "live_execution_enabled": False,
                }

        _cache = result
        _cache_account_id = expected_account_id
        _cache_account_binding = account_binding
        _cache_at = time.monotonic()
        return dict(result)


def _decode_versioned_transaction(raw: bytes):
    from solders.transaction import VersionedTransaction
    return VersionedTransaction.from_bytes(raw)


def _create_turnkey_signer(config: dict[str, str]):
    from solana_keychain.turnkey import TurnkeySigner, TurnkeySignerConfig
    signer_config = {
        key: config[key] for key in (
            "api_public_key", "api_private_key", "organization_id",
            "private_key_id", "public_key", "api_base_url",
        )
    }
    return TurnkeySigner(TurnkeySignerConfig(**signer_config))



def validate_devnet_memo_transaction(
    unsigned_transaction_b64: str, *, expected_wallet: str,
) -> dict[str, Any]:
    """Allow only the zero-value, one-instruction memo used by the Devnet smoke test."""
    memo_program_id = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"
    expected_memo = b"PumpPilot Devnet Turnkey signer smoke test"
    if not isinstance(unsigned_transaction_b64, str) or not unsigned_transaction_b64:
        raise RuntimeError("devnet_memo_transaction_missing")
    try:
        raw = base64.b64decode(unsigned_transaction_b64, validate=True)
        from solders.transaction import VersionedTransaction
        transaction = VersionedTransaction.from_bytes(raw)
    except Exception:
        raise RuntimeError("devnet_memo_transaction_decode_failed") from None
    if not raw or len(raw) > 1232:
        raise RuntimeError("devnet_memo_transaction_size_invalid")
    message = transaction.message
    keys = [str(key) for key in message.account_keys]
    if keys != [expected_wallet, memo_program_id]:
        raise RuntimeError("devnet_memo_account_allowlist_mismatch")
    if (message.header.num_required_signatures != 1
            or len(transaction.signatures) != 1):
        raise RuntimeError("devnet_memo_signer_count_invalid")
    from solders.signature import Signature
    if transaction.signatures[0] != Signature.default():
        raise RuntimeError("devnet_memo_transaction_must_be_unsigned")
    if getattr(message, "address_table_lookups", ()):
        raise RuntimeError("devnet_memo_address_lookup_tables_not_allowed")
    instructions = list(message.instructions)
    if len(instructions) != 1:
        raise RuntimeError("devnet_memo_instruction_count_invalid")
    instruction = instructions[0]
    if instruction.program_id_index != 1:
        raise RuntimeError("devnet_memo_program_not_allowlisted")
    if list(bytes(instruction.accounts)):
        raise RuntimeError("devnet_memo_instruction_accounts_not_allowed")
    if bytes(instruction.data) != expected_memo:
        raise RuntimeError("devnet_memo_payload_mismatch")
    return {
        "kind": "memo_smoke", "wallet": expected_wallet,
        "program_id": memo_program_id, "instruction_count": 1,
        "account_count": 2, "value_transfer": False,
    }


async def sign_devnet_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_account_id: str,
    expected_public_key: str,
    transaction_kind: str | None = None,
    account_binding: str = "devnet_pump_account_id",
) -> dict[str, Any]:
    """Public generic entry point; only the fixed no-value Devnet memo is accepted."""
    if os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true":
        raise RuntimeError("devnet_signing_not_approved")
    if os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet":
        raise RuntimeError("signing_cluster_must_be_devnet")
    if not expected_account_id or not expected_public_key:
        raise RuntimeError("expected_wallet_binding_required")
    if account_binding not in {"paper_account_id", "devnet_pump_account_id"}:
        raise RuntimeError("turnkey_account_binding_field_invalid")
    config = _configuration()
    if config["public_key"] != expected_public_key:
        raise RuntimeError("turnkey_public_key_binding_mismatch")
    if config[account_binding] != expected_account_id:
        raise RuntimeError("turnkey_account_binding_mismatch")
    if transaction_kind != "memo_smoke":
        raise RuntimeError("generic_signer_transaction_kind_not_allowlisted")
    validate_devnet_memo_transaction(
        unsigned_transaction_b64, expected_wallet=expected_public_key,
    )
    return await _sign_validated_devnet_transaction(
        unsigned_transaction_b64,
        expected_account_id=expected_account_id,
        expected_public_key=expected_public_key,
        account_binding=account_binding,
    )


async def _sign_validated_devnet_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_account_id: str,
    expected_public_key: str,
    account_binding: str = "devnet_pump_account_id",
) -> dict[str, Any]:
    """Sign one Devnet transaction with Turnkey; never broadcasts or submits it.

    This is deliberately unavailable unless a separate Devnet-only approval flag is
    explicitly enabled. Mainnet is rejected here regardless of any other setting.
    """
    if os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true":
        raise RuntimeError("devnet_signing_not_approved")
    if os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet":
        raise RuntimeError("signing_cluster_must_be_devnet")
    if not expected_account_id or not expected_public_key:
        raise RuntimeError("expected_wallet_binding_required")
    if not isinstance(unsigned_transaction_b64, str) or not unsigned_transaction_b64:
        raise RuntimeError("unsigned_transaction_missing")
    try:
        raw = base64.b64decode(unsigned_transaction_b64, validate=True)
    except Exception:
        raise RuntimeError("unsigned_transaction_base64_invalid") from None
    if not raw or len(raw) > 1232:
        raise RuntimeError("unsigned_transaction_size_invalid")

    if account_binding not in {"paper_account_id", "devnet_pump_account_id"}:
        raise RuntimeError("turnkey_account_binding_field_invalid")
    config = _configuration()
    if config["public_key"] != expected_public_key:
        raise RuntimeError("turnkey_public_key_binding_mismatch")
    if config[account_binding] != expected_account_id:
        raise RuntimeError("turnkey_account_binding_mismatch")

    status = await turnkey_connection_status(
        expected_account_id=expected_account_id, force_refresh=True,
        account_binding=account_binding,
    )
    if not status.get("available") or status.get("wallet_public_key") != expected_public_key:
        raise RuntimeError("turnkey_signer_preflight_not_available")

    transaction = _decode_versioned_transaction(raw)
    signer = _create_turnkey_signer(config)
    if str(signer.pubkey) != expected_public_key:
        raise RuntimeError("turnkey_signer_pubkey_mismatch")
    if not await asyncio.wait_for(signer.is_available(), timeout=10.0):
        raise RuntimeError("turnkey_signer_unavailable")
    signed = await asyncio.wait_for(signer.sign_transaction(transaction), timeout=20.0)
    encoded = getattr(signed, "encoded_transaction", None)
    signature = getattr(signed, "signature", None)
    complete = getattr(signed, "is_complete", False)
    if not isinstance(encoded, str) or not encoded or signature is None or complete is not True:
        raise RuntimeError("turnkey_signed_transaction_incomplete")
    try:
        signed_bytes = base64.b64decode(encoded, validate=True)
    except Exception:
        raise RuntimeError("turnkey_signed_transaction_encoding_invalid") from None
    if not signed_bytes or len(signed_bytes) > 1232:
        raise RuntimeError("turnkey_signed_transaction_size_invalid")
    return {
        "provider": "turnkey",
        "cluster": "devnet",
        "wallet_public_key": expected_public_key,
        "signed_transaction": encoded,
        "signature": str(signature),
        "is_complete": True,
        "broadcasted": False,
        "execution_enabled": False,
    }



async def sign_devnet_pump_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_account_id: str,
    expected_public_key: str,
    expected_mint: str,
    expected_quote_mint: str,
    expected_curve_or_pool: str,
    expected_amount: int | str,
    expected_limit_amount: int | str,
    venue: str,
    leg: str,
    expected_pool_base_vault: str | None = None,
    expected_pool_quote_vault: str | None = None,
    expected_base_token_program: str | None = None,
    expected_quote_token_program: str | None = None,
) -> dict[str, Any]:
    """Validate one exact Pump/PumpSwap swap before Devnet-only Turnkey signing.

    The wrapper never broadcasts. The generic signer still enforces the explicit
    Devnet approval flag, cluster binding, account binding and Turnkey key match.
    """
    if expected_public_key != _configuration()["public_key"]:
        raise RuntimeError("turnkey_public_key_binding_mismatch")
    from .devnet_pump_signer_guard import validate_pump_devnet_transaction

    policy = validate_pump_devnet_transaction(
        unsigned_transaction_b64,
        expected_wallet=expected_public_key,
        expected_mint=expected_mint,
        expected_quote_mint=expected_quote_mint,
        expected_curve_or_pool=expected_curve_or_pool,
        expected_amount=expected_amount,
        expected_limit_amount=expected_limit_amount,
        venue=venue,
        leg=leg,
        expected_pool_base_vault=expected_pool_base_vault,
        expected_pool_quote_vault=expected_pool_quote_vault,
        expected_base_token_program=expected_base_token_program,
        expected_quote_token_program=expected_quote_token_program,
    )
    signed = await _sign_validated_devnet_transaction(
        unsigned_transaction_b64,
        expected_account_id=expected_account_id,
        expected_public_key=expected_public_key,
        account_binding="devnet_pump_account_id",
    )
    if signed.get("cluster") != "devnet" or signed.get("broadcasted") is not False:
        raise RuntimeError("turnkey_devnet_signer_response_contract_violation")
    return {
        **signed,
        "transaction_policy": policy,
        "broadcasted": False,
        "execution_enabled": False,
    }

def reset_turnkey_status_cache_for_tests() -> None:
    global _cache, _cache_at, _cache_account_id, _cache_account_binding
    _cache = None
    _cache_at = 0.0
    _cache_account_id = None
    _cache_account_binding = "paper_account_id"


async def sign_devnet_orca_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_account_id: str,
    expected_public_key: str,
    expected_pool: str,
    expected_input_mint: str,
    expected_output_mint: str,
    expected_input_amount: int | str,
    expected_min_output: int | str,
    expected_token_mint_a: str,
    expected_token_mint_b: str,
    expected_token_vault_a: str,
    expected_token_vault_b: str,
    expected_tick_arrays: list[str] | tuple[str, str, str],
    expected_oracle: str,
    expected_recent_blockhash: str,
) -> dict[str, Any]:
    """Validate one exact Orca SwapV2 Devnet transaction, then sign via Turnkey.

    This wrapper is the only supported Turnkey entry point for Orca swap plans.
    The compiled transaction is inspected before the existing Devnet-only signer
    is invoked. It never broadcasts.
    """
    if expected_public_key != _configuration()["public_key"]:
        raise RuntimeError("turnkey_public_key_binding_mismatch")
    from .devnet_orca_signer_guard import validate_orca_swap_v2_transaction

    policy = validate_orca_swap_v2_transaction(
        unsigned_transaction_b64,
        expected_wallet=expected_public_key,
        expected_pool=expected_pool,
        expected_input_mint=expected_input_mint,
        expected_output_mint=expected_output_mint,
        expected_input_amount=expected_input_amount,
        expected_min_output=expected_min_output,
        expected_token_mint_a=expected_token_mint_a,
        expected_token_mint_b=expected_token_mint_b,
        expected_token_vault_a=expected_token_vault_a,
        expected_token_vault_b=expected_token_vault_b,
        expected_tick_arrays=expected_tick_arrays,
        expected_oracle=expected_oracle,
        expected_recent_blockhash=expected_recent_blockhash,
    )
    signed = await _sign_validated_devnet_transaction(
        unsigned_transaction_b64,
        expected_account_id=expected_account_id,
        expected_public_key=expected_public_key,
    )
    if signed.get("cluster") != "devnet" or signed.get("broadcasted") is not False:
        raise RuntimeError("turnkey_devnet_signer_response_contract_violation")
    return {
        **signed,
        "transaction_policy": policy,
        "broadcasted": False,
        "execution_enabled": False,
    }


async def _sign_validated_mainnet_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_account_id: str,
    expected_public_key: str,
) -> dict[str, Any]:
    """Sign one Mainnet transaction with Turnkey; never broadcasts or submits it.

    This is deliberately unavailable unless the LIVE signing approval flag is
    explicitly enabled AND the execution cluster is mainnet-beta AND the
    Mainnet account binding matches. The caller (the LIVE runner) must also
    have passed the durable gate (armed account, released kill switch,
    limits) immediately before calling; this function re-checks only the
    deploy-time flags and bindings it can see.
    """
    if os.getenv("PUMPPILOT_LIVE_SIGNING_APPROVED", "").strip().lower() != "true":
        raise RuntimeError("live_signing_not_approved")
    if os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "mainnet-beta":
        raise RuntimeError("signing_cluster_must_be_mainnet")
    if not expected_account_id or not expected_public_key:
        raise RuntimeError("expected_wallet_binding_required")
    if not isinstance(unsigned_transaction_b64, str) or not unsigned_transaction_b64:
        raise RuntimeError("unsigned_transaction_missing")
    try:
        raw = base64.b64decode(unsigned_transaction_b64, validate=True)
    except Exception:
        raise RuntimeError("unsigned_transaction_base64_invalid") from None
    if not raw or len(raw) > 1232:
        raise RuntimeError("unsigned_transaction_size_invalid")

    config = _configuration()
    if config["public_key"] != expected_public_key:
        raise RuntimeError("turnkey_public_key_binding_mismatch")
    if config["mainnet_account_id"] != expected_account_id:
        raise RuntimeError("turnkey_account_binding_mismatch")

    status = await turnkey_connection_status(
        expected_account_id=expected_account_id, force_refresh=True,
        account_binding="mainnet_account_id",
    )
    if not status.get("available") or status.get("wallet_public_key") != expected_public_key:
        raise RuntimeError("turnkey_signer_preflight_not_available")

    transaction = _decode_versioned_transaction(raw)
    signer = _create_turnkey_signer(config)
    if str(signer.pubkey) != expected_public_key:
        raise RuntimeError("turnkey_signer_pubkey_mismatch")
    if not await asyncio.wait_for(signer.is_available(), timeout=10.0):
        raise RuntimeError("turnkey_signer_unavailable")
    signed = await asyncio.wait_for(signer.sign_transaction(transaction), timeout=20.0)
    encoded = getattr(signed, "encoded_transaction", None)
    signature = getattr(signed, "signature", None)
    complete = getattr(signed, "is_complete", False)
    if not isinstance(encoded, str) or not encoded or signature is None or complete is not True:
        raise RuntimeError("turnkey_signed_transaction_incomplete")
    try:
        signed_bytes = base64.b64decode(encoded, validate=True)
    except Exception:
        raise RuntimeError("turnkey_signed_transaction_encoding_invalid") from None
    if not signed_bytes or len(signed_bytes) > 1232:
        raise RuntimeError("turnkey_signed_transaction_size_invalid")
    return {
        "provider": "turnkey",
        "cluster": "mainnet-beta",
        "wallet_public_key": expected_public_key,
        "signed_transaction": encoded,
        "signature": str(signature),
        "is_complete": True,
        "broadcasted": False,
        "execution_enabled": False,
    }


async def sign_mainnet_pump_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_account_id: str,
    expected_public_key: str,
    expected_mint: str,
    expected_quote_mint: str,
    expected_curve_or_pool: str,
    expected_amount: int | str,
    expected_limit_amount: int | str,
    venue: str,
    leg: str,
    expected_pool_base_vault: str | None = None,
    expected_pool_quote_vault: str | None = None,
    expected_base_token_program: str | None = None,
    expected_quote_token_program: str | None = None,
) -> dict[str, Any]:
    """Validate one exact Pump/PumpSwap swap before Mainnet-only Turnkey signing.

    The structural validator is shared with the Devnet path: program IDs,
    PDA derivations, account bindings and instruction amounts are identical
    on Mainnet and Devnet, so its checks are cluster-agnostic. Only the
    returned policy label is re-emitted as mainnet-beta; the cluster binding
    itself is enforced by the LIVE runner (genesis hash + gates), not by this
    guard. The wrapper never broadcasts.
    """
    if expected_public_key != _configuration()["public_key"]:
        raise RuntimeError("turnkey_public_key_binding_mismatch")
    from .devnet_pump_signer_guard import validate_pump_devnet_transaction

    try:
        policy = validate_pump_devnet_transaction(
            unsigned_transaction_b64,
            expected_wallet=expected_public_key,
            expected_mint=expected_mint,
            expected_quote_mint=expected_quote_mint,
            expected_curve_or_pool=expected_curve_or_pool,
            expected_amount=expected_amount,
            expected_limit_amount=expected_limit_amount,
            venue=venue,
            leg=leg,
            expected_pool_base_vault=expected_pool_base_vault,
            expected_pool_quote_vault=expected_pool_quote_vault,
            expected_base_token_program=expected_base_token_program,
            expected_quote_token_program=expected_quote_token_program,
        )
    except Exception as exc:
        raise RuntimeError(str(exc)) from None
    signed = await _sign_validated_mainnet_transaction(
        unsigned_transaction_b64,
        expected_account_id=expected_account_id,
        expected_public_key=expected_public_key,
    )
    if signed.get("cluster") != "mainnet-beta" or signed.get("broadcasted") is not False:
        raise RuntimeError("turnkey_mainnet_signer_response_contract_violation")
    return {
        **signed,
        "transaction_policy": {**policy, "cluster": "mainnet-beta"},
        "broadcasted": False,
        "execution_enabled": False,
    }


async def sign_mainnet_jupiter_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_account_id: str,
    expected_public_key: str,
    resolved_lookup_tables: dict[str, list[str]] | None = None,
) -> dict[str, Any]:
    """Validate one exact Jupiter order transaction before Mainnet Turnkey signing.

    The Jupiter guard binds the transaction to the taker, the explicit program
    allowlist and the dual-RPC-resolved lookup tables. Amounts are bound at
    plan-build time (``live_order_preflight.parse_execution_order``) and
    re-checked by the runner against the execution request; this signer
    re-validates structure only. It never broadcasts.
    """
    if expected_public_key != _configuration()["public_key"]:
        raise RuntimeError("turnkey_public_key_binding_mismatch")
    from .live_jupiter_transaction_guard import validate_jupiter_unsigned_transaction

    raw_allowlist = os.getenv("PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS", "").strip()
    allowed_program_ids = {
        item.strip() for item in raw_allowlist.split(",") if item.strip()
    }
    if not allowed_program_ids:
        raise RuntimeError("jupiter_program_allowlist_missing")
    try:
        raw = base64.b64decode(unsigned_transaction_b64, validate=True)
    except Exception:
        raise RuntimeError("unsigned_transaction_base64_invalid") from None
    try:
        policy = validate_jupiter_unsigned_transaction(
            raw, expected_taker=expected_public_key,
            allowed_program_ids=allowed_program_ids,
            resolved_lookup_tables=resolved_lookup_tables,
        )
    except Exception as exc:
        raise RuntimeError(str(exc)) from None
    signed = await _sign_validated_mainnet_transaction(
        unsigned_transaction_b64,
        expected_account_id=expected_account_id,
        expected_public_key=expected_public_key,
    )
    if signed.get("cluster") != "mainnet-beta" or signed.get("broadcasted") is not False:
        raise RuntimeError("turnkey_mainnet_signer_response_contract_violation")
    return {
        **signed,
        "transaction_policy": {**policy, "cluster": "mainnet-beta"},
        "broadcasted": False,
        "execution_enabled": False,
    }
