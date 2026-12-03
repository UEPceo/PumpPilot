"""Devnet-only wallet round-trip using Solana's Proof-of-Work faucet.

A dedicated Devnet fee-payer keypair is supplied as a GitHub Actions secret.
The key is never printed or persisted in the repository. The public Devnet RPC
is used for all chain traffic; no provider credentials or Mainnet endpoint are
accepted. The PoW faucet sends its reward to the fee payer, which then signs a
small System Program transfer to a fresh receiver keypair.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

import aiohttp
from solders.hash import Hash
from solders.keypair import Keypair
from solders.system_program import TransferParams, transfer
from solders.transaction import Transaction

DEVNET_RPC_URL = "https://api.devnet.solana.com"
DEVNET_GENESIS_HASH = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG"
LAMPORTS_PER_SOL = 1_000_000_000
POW_REWARD_LAMPORTS = 20_000_000
MIN_INITIAL_FEE_PAYER_LAMPORTS = 100_000
TRANSFER_LAMPORTS = 1_000
MAX_WAIT_SECONDS = 90


class DevnetCycleError(RuntimeError):
    pass


EXPECTED_FEE_PAYER_PUBKEY = "6tdpXFYyeNCjNhrpkPZkYhGupU6uSiDAJigZRhiSG4tk"\n\n\ndef load_fee_payer_secret(value: str | None = None) -> Keypair:
    encoded = (value if value is not None else os.getenv("DEVNET_POW_FEE_PAYER_KEYPAIR", "")).strip()
    if not encoded:
        raise DevnetCycleError(
            "devnet_pow_fee_payer_secret_required: configure DEVNET_POW_FEE_PAYER_KEYPAIR "
            "as base64-encoded Solana keypair JSON for a dedicated Devnet-only wallet"
        )
    try:
        raw = base64.b64decode(encoded, validate=True)
        secret_array = json.loads(raw.decode("utf-8"))
        if not isinstance(secret_array, list) or len(secret_array) != 64:
            raise ValueError("invalid keypair array")
        keypair = Keypair.from_bytes(bytes(secret_array))\n        if str(keypair.pubkey()) != EXPECTED_FEE_PAYER_PUBKEY:\n            raise DevnetCycleError("devnet_pow_fee_payer_pubkey_mismatch")\n        return keypair
    except DevnetCycleError:
        raise
    except Exception as exc:
        raise DevnetCycleError("devnet_pow_fee_payer_secret_invalid") from exc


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


async def _wait_balance(rpc: SolanaDevnetRpc, address: str, minimum: int) -> int:
    deadline = time.monotonic() + MAX_WAIT_SECONDS
    while time.monotonic() < deadline:
        result = await rpc.call("getBalance", [address, {"commitment": "confirmed"}])
        balance = int(result["value"])
        if balance >= minimum:
            return balance
        await asyncio.sleep(2)
    raise DevnetCycleError("devnet_pow_reward_balance_timeout")


async def _confirm(rpc: SolanaDevnetRpc, signature: str) -> dict:
    deadline = time.monotonic() + MAX_WAIT_SECONDS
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


def _run_pow_faucet(payer: Keypair) -> None:
    with tempfile.TemporaryDirectory(prefix="pumppilot-devnet-") as temp_dir:
        keypair_path = Path(temp_dir) / "fee-payer.json"
        keypair_path.write_text(json.dumps(list(bytes(payer))), encoding="utf-8")
        keypair_path.chmod(0o600)
        command = [
            "devnet-pow", "-u", "dev", "-k", str(keypair_path),
            "mine", "-d", "3", "--reward", "0.02", "--no-infer",
            "-t", str(POW_REWARD_LAMPORTS),
        ]
        try:
            completed = subprocess.run(
                command, check=False, capture_output=True, text=True, timeout=600
            )
        except FileNotFoundError as exc:
            raise DevnetCycleError("devnet_pow_cli_not_installed") from exc
        except subprocess.TimeoutExpired as exc:
            raise DevnetCycleError("devnet_pow_mining_timeout") from exc
        # Never forward stdout/stderr: CLI output is not needed and may contain
        # addresses or provider diagnostics. Key material is not printed by CLI.
        if completed.returncode != 0:
            raise DevnetCycleError("devnet_pow_mining_failed_check_faucet_balance_and_fee_payer_seed")


async def run_devnet_wallet_cycle() -> dict:
    payer = load_fee_payer_secret()
    receiver = Keypair()
    payer_address = str(payer.pubkey())
    receiver_address = str(receiver.pubkey())
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        rpc = SolanaDevnetRpc(session)
        genesis = await rpc.call("getGenesisHash", [])
        if genesis != DEVNET_GENESIS_HASH:
            raise DevnetCycleError("devnet_genesis_hash_mismatch")
        initial_balance = int((await rpc.call(
            "getBalance", [payer_address, {"commitment": "confirmed"}]
        ))["value"])
        if initial_balance < MIN_INITIAL_FEE_PAYER_LAMPORTS:
            raise DevnetCycleError(
                "devnet_pow_fee_payer_needs_seed_lamports_5000: fund this dedicated Devnet test wallet once"
            )

        _run_pow_faucet(payer)
        funded_balance = await _wait_balance(
            rpc, payer_address, initial_balance + POW_REWARD_LAMPORTS - 1_000_000
        )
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
            "fee_payer_is_dedicated_test_wallet": True,
            "receiver_keypair_generated_ephemerally": True,
            "payer": payer_address,
            "receiver": receiver_address,
            "pow_reward_lamports": POW_REWARD_LAMPORTS,
            "payer_balance_after_pow_lamports": funded_balance,
            "transfer_signature": signature,
            "transfer_lamports": TRANSFER_LAMPORTS,
            "receiver_balance_delta_lamports": after_receiver - before_receiver,
            "confirmation": confirmation.get("confirmationStatus"),
            "signed_and_broadcast": True,
            "mainnet_access": False,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run an explicit Solana Devnet PoW faucet and transfer smoke test")
    parser.add_argument("--run-devnet", action="store_true", help="explicitly request Devnet PoW and transfer")
    args = parser.parse_args()
    if not args.run_devnet or os.getenv("PUMPPILOT_ALLOW_DEVNET_WALLET_TEST") != "1":
        parser.error("requires --run-devnet and PUMPPILOT_ALLOW_DEVNET_WALLET_TEST=1")
    try:
        result = asyncio.run(run_devnet_wallet_cycle())
    except Exception as exc:
        safe_error = exc.args[0] if isinstance(exc, DevnetCycleError) and exc.args else type(exc).__name__
        print(json.dumps({"status": "failed", "error": safe_error}))
        return 1
    print(json.dumps({"status": "success", **result}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
