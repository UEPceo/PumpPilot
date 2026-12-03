"""Devnet-only wallet round-trip funded manually from Phantom.

A fresh fee-payer keypair is generated inside the GitHub Actions runner.
Only its public address is printed. The private key remains in process memory
and is discarded when the job ends. The workflow waits for a small Devnet SOL
transfer from the user, then signs a 1,000-lamport System Program transfer to
a second ephemeral receiver and verifies the confirmed balance delta.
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
from solders.system_program import TransferParams, transfer
from solders.transaction import Transaction

DEVNET_RPC_URL = "https://api.devnet.solana.com"
DEVNET_GENESIS_HASH = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG"
LAMPORTS_PER_SOL = 1_000_000_000
MIN_FUNDING_LAMPORTS = 2_000_000  # 0.002 Devnet SOL; user should send 0.01.
TRANSFER_LAMPORTS = 1_000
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
        "to this address within 20 minutes. The workflow will continue automatically.\n\n"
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
        "## PumpPilot Devnet funding address (temporary)\\n\\n"
        f"**Network:** Solana Devnet only\\n\\n"
        f"**Public address:** `{address}`\\n\\n"
        f"**Expires:** approximately {expires_at} (20-minute funding window)\\n\\n"
        f"**Workflow:** {run_url}\\n\\n"
        "Send only 0.01 Devnet SOL, and only while this exact run is still waiting. "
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


async def run_devnet_wallet_cycle() -> dict:
    # Both keypairs are ephemeral. No private-key file, artifact, or secret is created.
    payer = Keypair()
    receiver = Keypair()
    payer_address = str(payer.pubkey())
    receiver_address = str(receiver.pubkey())
    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        rpc = SolanaDevnetRpc(session)
        genesis = await rpc.call("getGenesisHash", [])
        if genesis != DEVNET_GENESIS_HASH:
            raise DevnetCycleError("devnet_genesis_hash_mismatch")

        _publish_funding_address(payer_address)
        funded_balance = await _wait_balance(rpc, payer_address, MIN_FUNDING_LAMPORTS)
        before_receiver = int((await rpc.call(
            "getBalance", [receiver_address, {"commitment": "confirmed"}]
        ))["value"])
        latest = await rpc.call("getLatestBlockhash", [{"commitment": "confirmed"}])
        blockhash = Hash.from_string(latest["value"]["blockhash"])
        instruction = transfer(TransferParams(
            from_pubkey=payer.pubkey(),
            to_pubkey=receiver.pubkey(),
            lamports=TRANSFER_LAMPORTS,
        ))
        transaction = Transaction.new_signed_with_payer(
            [instruction], payer.pubkey(), [payer], blockhash
        )
        encoded = base64.b64encode(bytes(transaction)).decode("ascii")
        signature = await rpc.call(
            "sendTransaction",
            [encoded, {"encoding": "base64", "skipPreflight": False,
                       "preflightCommitment": "confirmed", "maxRetries": 3}],
        )
        confirmation = await _confirm(rpc, signature)
        after_receiver = int((await rpc.call(
            "getBalance", [receiver_address, {"commitment": "confirmed"}]
        ))["value"])
        if after_receiver - before_receiver != TRANSFER_LAMPORTS:
            raise DevnetCycleError("devnet_receiver_balance_delta_mismatch")
        return {
            "cluster": "devnet",
            "payer": payer_address,
            "receiver": receiver_address,
            "payer_balance_before_transfer_lamports": funded_balance,
            "transfer_signature": signature,
            "transfer_lamports": TRANSFER_LAMPORTS,
            "receiver_balance_delta_lamports": after_receiver - before_receiver,
            "confirmation": confirmation.get("confirmationStatus"),
            "signed_and_broadcast": True,
            "mainnet_access": False,
            "private_keys_persisted": False,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run an explicit Solana Devnet wallet-cycle smoke test")
    parser.add_argument("--run-devnet", action="store_true", help="explicitly request a Devnet wallet cycle")
    args = parser.parse_args()
    if not args.run_devnet or os.getenv("PUMPPILOT_ALLOW_DEVNET_WALLET_TEST") != "1":
        parser.error("requires --run-devnet and PUMPPILOT_ALLOW_DEVNET_WALLET_TEST=1")
    try:
        result = asyncio.run(run_devnet_wallet_cycle())
    except Exception as exc:
        safe_error = exc.args[0] if isinstance(exc, DevnetCycleError) and exc.args else type(exc).__name__
        print(json.dumps({"status": "failed", "error": safe_error}), flush=True)
        return 1
    print(json.dumps({"status": "success", **result}, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
