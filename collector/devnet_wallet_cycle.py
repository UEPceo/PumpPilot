"""Devnet-only fee-payer smoke test funded manually from Phantom.

A fresh fee-payer keypair is generated in runner memory. It signs one transfer
that returns the funded balance minus the measured network fee to the user's
configured Phantom address. The ephemeral key is then discarded.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

import aiohttp
from solders.hash import Hash
from solders.keypair import Keypair
from solders.pubkey import Pubkey
from solders.system_program import TransferParams, transfer
from solders.transaction import Transaction

DEVNET_RPC_URL = "https://api.devnet.solana.com"
DEVNET_GENESIS_HASH = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG"
LAMPORTS_PER_SOL = 1_000_000_000
MIN_FUNDING_LAMPORTS = 2_000_000  # 0.002 Devnet SOL; user should send 0.01.
MAX_WAIT_SECONDS = 1_200


class DevnetCycleError(RuntimeError):
    pass


class SolanaDevnetRpc:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self._request_id = 0

    async def call(self, method: str, params: list[Any]) -> Any:
        self._request_id += 1
        async with self.session.post(
            DEVNET_RPC_URL,
            json={"jsonrpc": "2.0", "id": self._request_id, "method": method, "params": params},
        ) as response:
            if response.status != 200:
                raise DevnetCycleError(f"devnet_rpc_{method}_http_{response.status}")
            payload = await response.json(content_type=None)
        if payload.get("error"):
            error_code = payload["error"].get("code")
            raise DevnetCycleError(f"devnet_rpc_{method}_rejected_{error_code}")
        if "result" not in payload:
            raise DevnetCycleError(f"devnet_rpc_{method}_result_missing")
        return payload["result"]


def _publish_funding_address(address: str) -> None:
    message = (
        "## PumpPilot Devnet test wallet\n\n"
        f"**Network:** Solana Devnet (not Mainnet)\n\n"
        f"**Address:** `{address}`\n\n"
        "**Action:** In Phantom, switch to Devnet and send **0.01 Devnet SOL** "
        "to this address within 20 minutes. The workflow pays the network fee and "
        "returns the remaining balance to your configured Phantom address.\n\n"
        "The private key is generated only in this runner process, is never printed "
        "or uploaded, and is discarded when the job ends."
    )
    summary_path = os.getenv("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as summary:
            summary.write(message + "\n")

    # Publish the public address to the PR conversation as a live fallback:
    # Actions log archives are not downloadable until the job finishes.
    token = os.getenv("GITHUB_TOKEN")
    repository = os.getenv("GITHUB_REPOSITORY")
    run_id = os.getenv("GITHUB_RUN_ID")
    pr_number = os.getenv("PUMPPILOT_PR_NUMBER")
    if not all((token, repository, run_id, pr_number)):
        raise DevnetCycleError("github_live_address_publication_config_missing")
    expires_at = (datetime.now(timezone.utc) + timedelta(seconds=MAX_WAIT_SECONDS)).strftime("%Y-%m-%d %H:%M:%S UTC")
    run_url = f"https://github.com/{repository}/actions/runs/{run_id}"
    comment = (
        "## PumpPilot Devnet funding address (temporary)\n\n"
        f"**Network:** Solana Devnet only\n\n"
        f"**Public address:** `{address}`\n\n"
        f"**Expires:** approximately {expires_at} (20-minute funding window)\n\n"
        f"**Workflow:** {run_url}\n\n"
        "Send only 0.01 Devnet SOL, and only while this exact run is still waiting. "
        "The workflow returns the balance minus the measured fee to the configured Phantom address. "
        "Never send Mainnet SOL. The private key remains only in runner memory and is not published."
    )
    request = urllib.request.Request(
        f"https://api.github.com/repos/{repository}/issues/{pr_number}/comments",
        data=json.dumps({"body": comment}).encode("utf-8"),
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            if response.status not in (200, 201):
                raise DevnetCycleError("github_live_address_publication_failed")
    except (urllib.error.URLError, TimeoutError):
        raise DevnetCycleError("github_live_address_publication_failed") from None

    print(json.dumps({
        "status": "awaiting_devnet_funding",
        "cluster": "devnet",
        "address": address,
        "minimum_lamports": MIN_FUNDING_LAMPORTS,
        "recommended_amount_sol": 0.01,
        "expires_in_seconds": MAX_WAIT_SECONDS,
    }), flush=True)


async def _wait_balance(rpc: SolanaDevnetRpc, address: str, minimum: int) -> int:
    deadline = time.monotonic() + MAX_WAIT_SECONDS
    while time.monotonic() < deadline:
        result = await rpc.call("getBalance", [address, {"commitment": "confirmed"}])
        balance = int(result["value"])
        if balance >= minimum:
            return balance
        await asyncio.sleep(5)
    raise DevnetCycleError("devnet_funding_timeout_send_0_01_devnet_sol_and_rerun")


async def _confirm(rpc: SolanaDevnetRpc, signature: str) -> dict:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        result = await rpc.call(
            "getSignatureStatuses",
            [[signature], {"searchTransactionHistory": True}],
        )
        status = (result.get("value") or [None])[0]
        if status:
            if status.get("err") is not None:
                raise DevnetCycleError("devnet_transaction_failed")
            if status.get("confirmationStatus") in ("confirmed", "finalized"):
                return status
        await asyncio.sleep(2)
    raise DevnetCycleError("devnet_confirmation_timeout")


def validate_refund_address(value: str) -> str:
    try:
        address = str(Pubkey.from_string(value.strip()))
    except Exception:
        raise DevnetCycleError("devnet_refund_address_invalid") from None
    if address != value.strip():
        raise DevnetCycleError("devnet_refund_address_noncanonical")
    return address


async def run_devnet_wallet_cycle(refund_address: str) -> dict:
    # The payer key is ephemeral. All funded balance except the actual network fee
    # is swept back to the user's configured Phantom address before process exit.
    payer = Keypair()
    payer_address = str(payer.pubkey())
    refund_address = validate_refund_address(refund_address)
    if refund_address == payer_address:
        raise DevnetCycleError("devnet_refund_address_matches_ephemeral_payer")
    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        rpc = SolanaDevnetRpc(session)
        genesis = await rpc.call("getGenesisHash", [])
        if genesis != DEVNET_GENESIS_HASH:
            raise DevnetCycleError("devnet_genesis_hash_mismatch")

        _publish_funding_address(payer_address)
        funded_balance = await _wait_balance(rpc, payer_address, MIN_FUNDING_LAMPORTS)
        refund_before = int((await rpc.call(
            "getBalance", [refund_address, {"commitment": "confirmed"}]
        ))["value"])
        latest = await rpc.call("getLatestBlockhash", [{"commitment": "confirmed"}])
        blockhash = Hash.from_string(latest["value"]["blockhash"])

        # Obtain the exact network fee before sweeping the remainder.
        placeholder_instruction = transfer(TransferParams(
            from_pubkey=payer.pubkey(), to_pubkey=Pubkey.from_string(refund_address), lamports=1,
        ))
        placeholder = Transaction.new_signed_with_payer(
            [placeholder_instruction], payer.pubkey(), [payer], blockhash
        )
        fee_response = await rpc.call(
            "getFeeForMessage",
            [base64.b64encode(placeholder.message_data()).decode("ascii"),
             {"commitment": "confirmed"}],
        )
        fee_lamports = (fee_response or {}).get("value")
        if not isinstance(fee_lamports, int) or fee_lamports <= 0:
            raise DevnetCycleError("devnet_transaction_fee_unavailable")
        refund_lamports = funded_balance - fee_lamports
        if refund_lamports <= 0:
            raise DevnetCycleError("devnet_funding_below_fee_reserve")

        refund_instruction = transfer(TransferParams(
            from_pubkey=payer.pubkey(),
            to_pubkey=Pubkey.from_string(refund_address),
            lamports=refund_lamports,
        ))
        transaction = Transaction.new_signed_with_payer(
            [refund_instruction], payer.pubkey(), [payer], blockhash
        )
        exact_fee_response = await rpc.call(
            "getFeeForMessage",
            [base64.b64encode(transaction.message_data()).decode("ascii"),
             {"commitment": "confirmed"}],
        )
        if (exact_fee_response or {}).get("value") != fee_lamports:
            raise DevnetCycleError("devnet_refund_fee_changed")
        encoded = base64.b64encode(bytes(transaction)).decode("ascii")
        signature = await rpc.call(
            "sendTransaction",
            [encoded, {"encoding": "base64", "skipPreflight": False,
                       "preflightCommitment": "confirmed", "maxRetries": 3}],
        )
        confirmation = await _confirm(rpc, signature)
        transaction_info = await rpc.call(
            "getTransaction",
            [signature, {"encoding": "json", "commitment": "confirmed",
                         "maxSupportedTransactionVersion": 0}],
        )
        meta = (transaction_info or {}).get("meta") or {}
        actual_fee = meta.get("fee")
        payer_after = int((await rpc.call(
            "getBalance", [payer_address, {"commitment": "confirmed"}]
        ))["value"])
        refund_after = int((await rpc.call(
            "getBalance", [refund_address, {"commitment": "confirmed"}]
        ))["value"])
        if actual_fee != fee_lamports:
            raise DevnetCycleError("devnet_actual_fee_mismatch")
        if payer_after != 0:
            raise DevnetCycleError("devnet_ephemeral_balance_not_swept")
        if refund_after - refund_before != refund_lamports:
            raise DevnetCycleError("devnet_refund_balance_delta_mismatch")
        return {
            "cluster": "devnet",
            "payer": payer_address,
            "refund_to": refund_address,
            "funded_lamports": funded_balance,
            "network_fee_lamports": actual_fee,
            "refunded_lamports": refund_lamports,
            "refund_signature": signature,
            "payer_balance_after_lamports": payer_after,
            "confirmation": confirmation.get("confirmationStatus"),
            "signed_and_broadcast": True,
            "mainnet_access": False,
            "private_keys_persisted": False,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run an explicit Solana Devnet wallet-cycle smoke test")
    parser.add_argument("--run-devnet", action="store_true", help="explicitly request a Devnet wallet cycle")
    args = parser.parse_args()
    refund_address = os.getenv("PUMPPILOT_DEVNET_REFUND_ADDRESS", "").strip()
    if not args.run_devnet or os.getenv("PUMPPILOT_ALLOW_DEVNET_WALLET_TEST") != "1":
        parser.error("requires --run-devnet and PUMPPILOT_ALLOW_DEVNET_WALLET_TEST=1")
    if not refund_address:
        parser.error("PUMPPILOT_DEVNET_REFUND_ADDRESS is required")
    try:
        result = asyncio.run(run_devnet_wallet_cycle(refund_address))
    except Exception as exc:
        safe_error = exc.args[0] if isinstance(exc, DevnetCycleError) and exc.args else type(exc).__name__
        print(json.dumps({"status": "failed", "error": safe_error}), flush=True)
        return 1
    print(json.dumps({"status": "success", **result}, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
