"""Devnet-only Turnkey sign/simulate/broadcast/finality smoke test.

The transaction is a zero-value Memo instruction paid by the configured disposable
Turnkey wallet. It exercises the real signer and Solana RPC path without swapping
tokens, transferring SOL to another wallet, or touching Mainnet.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import time
from typing import Any
from urllib.parse import urlparse

import aiohttp
from solders.hash import Hash
from solders.instruction import Instruction
from solders.message import MessageV0, to_bytes_versioned
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from .turnkey_signer import sign_devnet_transaction

PUBLIC_DEVNET_RPC_URL = "https://api.devnet.solana.com"
DEVNET_GENESIS_HASH = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG"
MEMO_PROGRAM_ID = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"
MAX_TX_BYTES = 1232


class DevnetSmokeError(RuntimeError):
    pass


def configured_devnet_rpc_url() -> str:
    """Use a Devnet RPC provider with faucet support; the public endpoint returns HTTP 410."""
    url = os.getenv("DEVNET_RPC_URL", "").strip()
    if not url:
        raise DevnetSmokeError("devnet_faucet_provider_required_set_DEVNET_RPC_URL")
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname:
        raise DevnetSmokeError("devnet_rpc_url_must_be_https")
    if parsed.hostname in {"api.mainnet-beta.solana.com", "api.mainnet.solana.com"}:
        raise DevnetSmokeError("mainnet_rpc_forbidden")
    return url


class SolanaDevnetRpc:
    def __init__(self, session: aiohttp.ClientSession, url: str):
        self.session = session
        self.url = url
        self.request_id = 0

    async def call(self, method: str, params: list[Any]) -> Any:
        self.request_id += 1
        async with self.session.post(
            self.url,
            json={"jsonrpc": "2.0", "id": self.request_id, "method": method, "params": params},
        ) as response:
            if response.status == 410 and method == "requestAirdrop":
                raise DevnetSmokeError("devnet_faucet_provider_closed_http_410")
            if response.status != 200:
                raise DevnetSmokeError(f"devnet_rpc_{method}_http_{response.status}")
            payload = await response.json(content_type=None)
        if payload.get("error"):
            code = payload["error"].get("code")
            raise DevnetSmokeError(f"devnet_rpc_{method}_rejected_{code}")
        if "result" not in payload:
            raise DevnetSmokeError(f"devnet_rpc_{method}_result_missing")
        return payload["result"]


def _build_unsigned_memo_transaction(public_key: str, blockhash: str) -> tuple[VersionedTransaction, str]:
    payer = Pubkey.from_string(public_key)
    memo_program = Pubkey.from_string(MEMO_PROGRAM_ID)
    instruction = Instruction(
        program_id=memo_program,
        data=b"PumpPilot Devnet Turnkey signer smoke test",
        accounts=[],
    )
    message = MessageV0.try_compile(
        payer, [instruction], [], Hash.from_string(blockhash),
    )
    unsigned = VersionedTransaction.populate(message, [Signature.default()])
    encoded = base64.b64encode(bytes(unsigned)).decode("ascii")
    if len(base64.b64decode(encoded, validate=True)) > MAX_TX_BYTES:
        raise DevnetSmokeError("devnet_unsigned_transaction_too_large")
    return unsigned, encoded


def _decode_signed_transaction(result: dict[str, Any], unsigned: VersionedTransaction, expected_public_key: str) -> VersionedTransaction:
    encoded = result.get("signed_transaction")
    if not isinstance(encoded, str) or not encoded:
        raise DevnetSmokeError("turnkey_signed_transaction_missing")
    try:
        raw = base64.b64decode(encoded, validate=True)
        signed = VersionedTransaction.from_bytes(raw)
        returned_signature = Signature.from_string(str(result.get("signature", "")))
    except Exception:
        raise DevnetSmokeError("turnkey_signed_transaction_invalid") from None
    if not raw or len(raw) > MAX_TX_BYTES:
        raise DevnetSmokeError("turnkey_signed_transaction_size_invalid")
    if bytes(signed.message) != bytes(unsigned.message):
        raise DevnetSmokeError("turnkey_signed_message_changed")
    if not signed.signatures or signed.signatures[0] != returned_signature:
        raise DevnetSmokeError("turnkey_signature_binding_mismatch")
    if (result.get("cluster") != "devnet"
            or result.get("wallet_public_key") != expected_public_key
            or result.get("is_complete") is not True
            or result.get("broadcasted") is not False
            or result.get("execution_enabled") is not False):
        raise DevnetSmokeError("turnkey_signer_response_contract_violation")
    return signed


async def _ensure_devnet_fee_balance(
    rpc: SolanaDevnetRpc, public_key: str, balance_lamports: int, required_lamports: int,
) -> int:
    """Top up only the disposable Devnet wallet with faucet SOL when needed."""
    if balance_lamports >= required_lamports:
        return balance_lamports
    # Devnet faucet tokens have no Mainnet value. Request a bounded 0.02 SOL once;
    # the test never exports keys or transfers funds from another wallet.
    airdrop_signature = await rpc.call(
        "requestAirdrop",
        [public_key, 20_000_000, {"commitment": "confirmed"}],
    )
    if not isinstance(airdrop_signature, str) or not airdrop_signature:
        raise DevnetSmokeError("devnet_faucet_signature_missing")
    await _confirm_finalized(rpc, airdrop_signature)
    updated = await rpc.call(
        "getBalance", [public_key, {"commitment": "finalized"}],
    )
    updated_balance = (updated or {}).get("value")
    if not isinstance(updated_balance, int) or updated_balance < required_lamports:
        raise DevnetSmokeError("devnet_airdrop_insufficient_balance")
    return updated_balance


async def _confirm_finalized(rpc: SolanaDevnetRpc, signature: str) -> dict[str, Any]:
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        result = await rpc.call(
            "getSignatureStatuses",
            [[signature], {"searchTransactionHistory": True}],
        )
        status = (result.get("value") or [None])[0]
        if status:
            if status.get("err") is not None:
                raise DevnetSmokeError("devnet_transaction_failed")
            if status.get("confirmationStatus") == "finalized":
                return status
        await asyncio.sleep(2)
    raise DevnetSmokeError("devnet_finality_timeout")


def _validate_transaction_result(info: dict[str, Any], fee_quote: int, signature: str, expected_public_key: str) -> int:
    meta = info.get("meta") if isinstance(info, dict) else None
    transaction = info.get("transaction") if isinstance(info, dict) else None
    if not isinstance(meta, dict) or not isinstance(transaction, dict):
        raise DevnetSmokeError("devnet_transaction_reconciliation_missing")
    if meta.get("err") is not None:
        raise DevnetSmokeError("devnet_transaction_reconciliation_failed")
    actual_fee = meta.get("fee")
    if not isinstance(actual_fee, int) or actual_fee <= 0 or actual_fee != fee_quote:
        raise DevnetSmokeError("devnet_actual_fee_mismatch")
    pre = meta.get("preBalances")
    post = meta.get("postBalances")
    message = transaction.get("message") or {}
    account_keys = message.get("accountKeys")
    signatures = transaction.get("signatures")
    if not isinstance(account_keys, list) or not account_keys:
        raise DevnetSmokeError("devnet_transaction_account_keys_missing")
    if not isinstance(pre, list) or not isinstance(post, list) or len(pre) != len(account_keys) or len(post) != len(account_keys):
        raise DevnetSmokeError("devnet_memo_balance_reconciliation_invalid")
    payer = account_keys[0].get("pubkey") if isinstance(account_keys[0], dict) else account_keys[0]
    if payer != expected_public_key:
        raise DevnetSmokeError("devnet_transaction_payer_binding_mismatch")
    if not isinstance(signatures, list) or not signatures or signatures[0] != signature:
        raise DevnetSmokeError("devnet_transaction_signature_reconciliation_mismatch")
    if pre[0] - post[0] != actual_fee:
        raise DevnetSmokeError("devnet_payer_balance_delta_mismatch")
    if any(before != after for before, after in zip(pre[1:], post[1:])):
        raise DevnetSmokeError("devnet_non_payer_balance_changed")
    return actual_fee


async def run_turnkey_devnet_smoke(expected_account_id: str, expected_public_key: str) -> dict[str, Any]:
    # Audit §6 F4: this smoke test broadcasts a real Devnet transaction, so
    # signing approval alone is not enough. Broadcast needs its own explicit
    # flag, checked here before any signing or RPC call.
    if os.getenv("PUMPPILOT_DEVNET_SMOKE_BROADCAST_APPROVED", "").strip().lower() != "true":
        raise DevnetSmokeError("devnet_smoke_broadcast_not_approved")
    if os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true":
        raise DevnetSmokeError("devnet_signing_not_approved")
    if os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet":
        raise DevnetSmokeError("signing_cluster_must_be_devnet")
    if not expected_account_id or not expected_public_key:
        raise DevnetSmokeError("expected_turnkey_wallet_binding_required")
    try:
        payer = Pubkey.from_string(expected_public_key)
    except Exception:
        raise DevnetSmokeError("turnkey_wallet_public_key_invalid") from None
    if str(payer) != expected_public_key:
        raise DevnetSmokeError("turnkey_wallet_public_key_noncanonical")

    rpc_url = configured_devnet_rpc_url()
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        rpc = SolanaDevnetRpc(session, rpc_url)
        genesis = await rpc.call("getGenesisHash", [])
        if genesis != DEVNET_GENESIS_HASH:
            raise DevnetSmokeError("devnet_genesis_hash_mismatch")

        balance_before = int((await rpc.call(
            "getBalance", [expected_public_key, {"commitment": "confirmed"}],
        ))["value"])
        # Estimate the fee to decide whether the disposable wallet needs a faucet top-up.
        latest = await rpc.call("getLatestBlockhash", [{"commitment": "confirmed"}])
        blockhash = latest["value"]["blockhash"]
        unsigned, unsigned_b64 = _build_unsigned_memo_transaction(expected_public_key, blockhash)
        fee_response = await rpc.call(
            "getFeeForMessage",
            [base64.b64encode(to_bytes_versioned(unsigned.message)).decode("ascii"), {"commitment": "confirmed"}],
        )
        initial_fee_quote = (fee_response or {}).get("value")
        if not isinstance(initial_fee_quote, int) or initial_fee_quote <= 0:
            raise DevnetSmokeError("devnet_transaction_fee_unavailable")
        balance_before = await _ensure_devnet_fee_balance(
            rpc, expected_public_key, balance_before, initial_fee_quote + 10_000,
        )

        # Faucet finality can take minutes. Never sign a blockhash obtained before
        # funding; refresh it and re-quote the exact message immediately before signing.
        latest = await rpc.call("getLatestBlockhash", [{"commitment": "confirmed"}])
        blockhash = latest["value"]["blockhash"]
        unsigned, unsigned_b64 = _build_unsigned_memo_transaction(expected_public_key, blockhash)
        fee_response = await rpc.call(
            "getFeeForMessage",
            [base64.b64encode(to_bytes_versioned(unsigned.message)).decode("ascii"), {"commitment": "confirmed"}],
        )
        fee_quote = (fee_response or {}).get("value")
        if not isinstance(fee_quote, int) or fee_quote <= 0:
            raise DevnetSmokeError("devnet_transaction_fee_unavailable")
        if balance_before < fee_quote + 10_000:
            raise DevnetSmokeError("devnet_balance_below_fresh_fee_quote")

        signed_result = await sign_devnet_transaction(
            unsigned_b64,
            expected_account_id=expected_account_id,
            expected_public_key=expected_public_key,
            transaction_kind="memo_smoke",
            account_binding="devnet_pump_account_id",
        )
        signed = _decode_signed_transaction(signed_result, unsigned, expected_public_key)
        signature = str(signed.signatures[0])

        encoded_signed = base64.b64encode(bytes(signed)).decode("ascii")
        simulation = await rpc.call(
            "simulateTransaction",
            [encoded_signed, {
                "encoding": "base64", "commitment": "confirmed",
                "sigVerify": True, "replaceRecentBlockhash": False,
            }],
        )
        sim_value = (simulation or {}).get("value") or {}
        if sim_value.get("err") is not None:
            raise DevnetSmokeError("devnet_signed_transaction_simulation_failed")

        broadcast_signature = await rpc.call(
            "sendTransaction",
            [encoded_signed, {
                "encoding": "base64", "skipPreflight": False,
                "preflightCommitment": "confirmed", "maxRetries": 3,
            }],
        )
        if broadcast_signature != signature:
            raise DevnetSmokeError("devnet_broadcast_signature_mismatch")

        finality = await _confirm_finalized(rpc, signature)
        transaction_info = await rpc.call(
            "getTransaction",
            [signature, {
                "encoding": "json", "commitment": "finalized",
                "maxSupportedTransactionVersion": 0,
            }],
        )
        actual_fee = _validate_transaction_result(transaction_info, fee_quote, signature, expected_public_key)
        balance_after = int((await rpc.call(
            "getBalance", [expected_public_key, {"commitment": "finalized"}],
        ))["value"])
        if balance_before - balance_after != actual_fee:
            raise DevnetSmokeError("devnet_final_balance_delta_mismatch")

        return {
            "status": "success",
            "cluster": "devnet",
            "wallet_public_key": expected_public_key,
            "account_binding_verified": True,
            "transaction_kind": "memo_no_value_transfer",
            "transaction_signature": signature,
            "simulation": "passed",
            "broadcast": "accepted",
            "confirmation": finality.get("confirmationStatus"),
            "finality": "finalized",
            "network_fee_lamports": actual_fee,
            "balance_before_lamports": balance_before,
            "balance_after_lamports": balance_after,
            "balance_delta_reconciled": True,
            "private_key_exported": False,
            "mainnet_access": False,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run an explicit Turnkey Devnet signer-to-finality smoke test")
    parser.add_argument("--run-devnet", action="store_true")
    args = parser.parse_args()
    if not args.run_devnet:
        parser.error("requires --run-devnet")
    account_id = os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip()
    public_key = os.getenv("TURNKEY_SOLANA_PUBLIC_KEY", "").strip()
    try:
        result = asyncio.run(run_turnkey_devnet_smoke(account_id, public_key))
    except Exception as exc:
        # Surface only known-safe machine error codes. Turnkey SDK and transport
        # exceptions may contain request metadata, so never print arbitrary text.
        message = str(exc) if type(exc) is RuntimeError else ""
        is_safe_code = (
            0 < len(message) <= 96
            and message.replace("_", "").isalnum()
            and message == message.lower()
        )
        safe_error = (
            exc.args[0] if isinstance(exc, DevnetSmokeError) and exc.args
            else message if is_safe_code
            else type(exc).__name__
        )
        print(json.dumps({"status": "failed", "error": safe_error}), flush=True)
        return 1
    print(json.dumps(result, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
