"""Launch a loopback Solana test validator with pinned Pump program/account clones.

The remote RPC is used only by solana-test-validator to read public program and
pool accounts while initializing the local ledger. All transactions are later
sent only to the loopback validator by LocalValidatorExecutionBackend.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from solders.pubkey import Pubkey

from .pump_instruction_builder import BUYBACK_FEE_RECIPIENT_WALLETS

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
PUMP_FEE_PROGRAM_ID = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ"
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"
ASSOCIATED_TOKEN_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"

PUMP_STATIC = {
    "global", "base_mint", "quote_mint", "base_token_program", "quote_token_program",
    "bonding_curve", "associated_base_bonding_curve", "associated_quote_bonding_curve",
    "fee_config", "buyback_fee_recipient", "system_program", "event_authority", "program",
}
PUMPSWAP_STATIC = {
    "pool", "global_config", "base_mint", "quote_mint", "pool_base_token_account",
    "pool_quote_token_account", "base_token_program", "quote_token_program",
    "system_program", "fee_config", "buyback_fee_recipient", "event_authority", "program",
}
BUILTINS = {
    TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, SYSTEM_PROGRAM_ID,
    ASSOCIATED_TOKEN_PROGRAM_ID, PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID,
}


def _rpc(
    url: str, method: str, params: list[Any] | None = None,
    bearer_token: str | None = None,
) -> Any:
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []}).encode()
    headers = {"content-type": "application/json"}
    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"
    request = urllib.request.Request(url, data=body, headers=headers)
    with urllib.request.urlopen(request, timeout=5) as response:
        payload = json.loads(response.read())
    if not isinstance(payload, dict) or payload.get("error") or "result" not in payload:
        raise RuntimeError(f"fixture_rpc_{method}_failed")
    return payload["result"]


def _pda(seeds: list[bytes], program_id: str | Pubkey) -> str:
    program = program_id if isinstance(program_id, Pubkey) else Pubkey.from_string(program_id)
    return str(Pubkey.find_program_address(seeds, program)[0])


def _ata(owner: str | Pubkey, mint: str | Pubkey, token_program: str | Pubkey) -> str:
    owner_key = owner if isinstance(owner, Pubkey) else Pubkey.from_string(owner)
    mint_key = mint if isinstance(mint, Pubkey) else Pubkey.from_string(mint)
    token_key = token_program if isinstance(token_program, Pubkey) else Pubkey.from_string(token_program)
    return _pda([bytes(owner_key), bytes(token_key), bytes(mint_key)], ASSOCIATED_TOKEN_PROGRAM_ID)


# The PumpSwap global config is cloned even for pump-curve fixtures
# (graduation can CPI into PumpSwap). It was referenced by
# launch_fixture without ever being defined, so every pump-venue
# fixture launch raised NameError; the pumpswap venue never hit the
# branch. Derived, not hardcoded: seeds [b"global_config"] under the
# PumpSwap program (ADyA8hdefvWN2dbGGWFotbzWxrAvLW83WG6QCVXvJKqw).
PUMPSWAP_GLOBAL_CONFIG = _pda([b"global_config"], PUMPSWAP_PROGRAM_ID)


def _load_manifest(path: Path) -> tuple[str, dict[str, str], list[str]]:
    manifest = json.loads(path.read_text(encoding="utf-8"))
    venue = manifest.get("venue")
    if venue not in ("pump", "pumpswap"):
        raise ValueError("manifest_venue_must_be_pump_or_pumpswap")
    supplied = manifest.get("accounts")
    if not isinstance(supplied, dict):
        raise ValueError("manifest_accounts_required")
    accounts = dict(supplied)
    quote_mint = accounts.get("quote_mint", "")
    if quote_mint != "So11111111111111111111111111111111111111112":
        raise ValueError("p0_localnet_requires_wrapped_sol_quote")
    base_token_program = accounts.get("base_token_program", TOKEN_PROGRAM_ID)
    quote_token_program = accounts.get("quote_token_program", TOKEN_PROGRAM_ID)
    # Batch 51: the base mint may be Token-2022 (policy + fee accounting
    # are enforced by the runner/backend on the cloned bytes). The quote
    # mint is WSOL and must stay classic SPL.
    if base_token_program not in (TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID) \
            or quote_token_program != TOKEN_PROGRAM_ID:
        raise ValueError("p0_localnet_base_token_program_or_wsol_quote_unsupported")
    accounts["base_token_program"] = base_token_program
    accounts["quote_token_program"] = quote_token_program

    wallet = manifest.get("buyback_fee_recipient_wallet")
    try:
        wallet_key = Pubkey.from_string(wallet or "")
    except Exception:
        raise ValueError("manifest_buyback_fee_recipient_wallet_invalid") from None
    if wallet_key not in BUYBACK_FEE_RECIPIENT_WALLETS:
        raise ValueError("manifest_buyback_fee_recipient_wallet_not_in_pinned_allowlist")

    if venue == "pump":
        base_mint = Pubkey.from_string(accounts["base_mint"])
        quote_key = Pubkey.from_string(quote_mint)
        curve = _pda([b"bonding-curve", bytes(base_mint)], PUMP_PROGRAM_ID)
        derived = {
            "global": _pda([b"global"], PUMP_PROGRAM_ID),
            "bonding_curve": curve,
            "associated_base_bonding_curve": _ata(curve, base_mint, base_token_program),
            "associated_quote_bonding_curve": _ata(curve, quote_key, quote_token_program),
            "fee_config": _pda([b"fee_config", bytes(Pubkey.from_string(PUMP_PROGRAM_ID))], PUMP_FEE_PROGRAM_ID),
            "buyback_fee_recipient": str(wallet_key),
            "system_program": SYSTEM_PROGRAM_ID,
            "event_authority": _pda([b"__event_authority"], PUMP_PROGRAM_ID),
            "program": PUMP_PROGRAM_ID,
        }
        required = PUMP_STATIC
    else:
        pool = Pubkey.from_string(accounts["pool"])
        base_mint = Pubkey.from_string(accounts["base_mint"])
        quote_key = Pubkey.from_string(quote_mint)
        derived = {
            "global_config": _pda([b"global_config"], PUMPSWAP_PROGRAM_ID),
            "fee_config": _pda([b"fee_config", bytes(Pubkey.from_string(PUMPSWAP_PROGRAM_ID))], PUMP_FEE_PROGRAM_ID),
            "buyback_fee_recipient": _ata(wallet_key, quote_key, quote_token_program),
            "system_program": SYSTEM_PROGRAM_ID,
            "event_authority": _pda([b"__event_authority"], PUMPSWAP_PROGRAM_ID),
            "program": PUMPSWAP_PROGRAM_ID,
        }
        expected_base_vault = _ata(pool, base_mint, base_token_program)
        expected_quote_vault = _ata(pool, quote_key, quote_token_program)
        for name, expected in (
            ("pool_base_token_account", expected_base_vault),
            ("pool_quote_token_account", expected_quote_vault),
        ):
            if accounts.get(name) not in (None, expected):
                raise ValueError(f"manifest_pumpswap_vault_not_pool_ata:{name}")
            accounts[name] = expected
        required = PUMPSWAP_STATIC

    for name, value in derived.items():
        existing = accounts.get(name)
        if existing is not None and existing != value:
            raise ValueError(f"manifest_derived_account_mismatch:{name}")
        accounts[name] = value
    if set(accounts) != required:
        missing = sorted(required - set(accounts))
        extra = sorted(set(accounts) - required)
        raise ValueError(f"manifest_static_accounts_mismatch:missing={missing}:extra={extra}")

    addresses: list[str] = []
    lookup_tables = manifest.get("lookup_tables", [])
    if not isinstance(lookup_tables, list) or len(lookup_tables) > 32:
        raise ValueError("manifest_lookup_tables_invalid")
    normalized_lookup_tables: list[str] = []
    for table in lookup_tables:
        try:
            normalized = str(Pubkey.from_string(table))
        except Exception:
            raise ValueError("manifest_lookup_table_address_invalid") from None
        if normalized in normalized_lookup_tables:
            raise ValueError("manifest_lookup_table_duplicate")
        normalized_lookup_tables.append(normalized)
    for name, value in accounts.items():
        try:
            Pubkey.from_string(value)
        except Exception:
            raise ValueError(f"manifest_invalid_pubkey:{name}") from None
        # Pump v3 SOL-paired curves require this derived address in the
        # instruction, but the quote ATA is intentionally not created.
        if (venue == "pump" and name == "associated_quote_bonding_curve"
                and quote_mint == "So11111111111111111111111111111111111111112"):
            continue
        # PumpSwap's buyback quote ATA is deterministically created locally by
        # the ephemeral payer; cloning a funded mainnet ATA is unnecessary.
        if venue == "pumpswap" and name == "buyback_fee_recipient":
            continue
        if value not in BUILTINS and value not in addresses:
            addresses.append(value)
    # Jupiter v0 address lookup table accounts are cloned into the disposable
    # local validator as accounts, never trusted from manifest-provided addresses
    # alone: the caller must first resolve and compare table bytes over dual RPC.
    for table in normalized_lookup_tables:
        if table not in addresses:
            addresses.append(table)
    if not addresses:
        raise ValueError("manifest_clone_account_set_empty")
    return venue, accounts, addresses


def _start_source_proxy(
    source_rpc: str, bearer_token: str | None = None,
) -> tuple[ThreadingHTTPServer, threading.Thread, str]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            payload = self.rfile.read(length)
            headers = {"content-type": "application/json"}
            if bearer_token:
                headers["Authorization"] = f"Bearer {bearer_token}"
            request = urllib.request.Request(
                source_rpc, data=payload, headers=headers,
            )
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    body = response.read()
                    status = response.status
            except urllib.error.HTTPError as error:
                body, status = error.read(), error.code
            except Exception:
                body, status = b'{"error":"source_rpc_proxy_failed"}', 502
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, f"http://127.0.0.1:{server.server_address[1]}"


def launch_fixture(manifest_path: Path, ledger_path: Path, *, rpc_port: int = 8899,
                   fresh: bool = False, startup_timeout: float = 90.0,
                   ticks_per_slot: int | None = None) -> subprocess.Popen:
    source_rpc = os.environ.get("PUMP_LOCALNET_SOURCE_RPC", "").strip()
    if not source_rpc.startswith("https://"):
        raise ValueError("PUMP_LOCALNET_SOURCE_RPC_must_be_https_read_only_clone_source")
    binary = shutil.which("solana-test-validator")
    if not binary:
        raise RuntimeError("solana-test-validator_not_installed")
    venue, account_map, accounts = _load_manifest(manifest_path)
    ledger_path.mkdir(parents=True, exist_ok=True)
    local_url = f"http://127.0.0.1:{rpc_port}"
    # A persistent ledger makes subsequent starts use the same cloned account snapshot.
    # --reset is opt-in and should only be used to create a fresh initial snapshot.
    source_proxy, source_thread, source_url = _start_source_proxy(
        source_rpc, os.environ.get("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip() or None,
    )
    clone_accounts = list(accounts)
    # Pump v3 graduation can CPI into PumpSwap to create the migrated pool.
    if venue == "pump" and PUMPSWAP_GLOBAL_CONFIG not in clone_accounts:
        clone_accounts.append(PUMPSWAP_GLOBAL_CONFIG)
    command = [
        binary, "--ledger", str(ledger_path), "--bind-address", "127.0.0.1",
        "--rpc-port", str(rpc_port), "--url", source_url,
        "--clone-upgradeable-program", PUMP_PROGRAM_ID,
        "--clone-upgradeable-program", PUMPSWAP_PROGRAM_ID,
        "--clone-upgradeable-program", PUMP_FEE_PROGRAM_ID,
    ]
    for address in clone_accounts:
        command.extend(["--clone", address])
    if ticks_per_slot is not None:
        # Fork clock speed only: at the default 64 ticks/slot the local
        # validator needs ~13-21 s to finalize, beyond the backend's
        # sealed 3 s simulation-to-finalized evidence window, so no
        # round trip can ever seal on this host. Fewer ticks per slot
        # shorten slot time (8 ticks ~= 50 ms) without changing any
        # account state, fee schedule epoch at these slot counts, or
        # the evidence checks themselves.
        if isinstance(ticks_per_slot, bool) or not isinstance(ticks_per_slot, int) \
                or not 1 <= ticks_per_slot <= 64:
            raise ValueError("ticks_per_slot_out_of_range")
        command.extend(["--ticks-per-slot", str(ticks_per_slot)])
    if fresh:
        command.append("--reset")
    log_path = ledger_path / "validator.log"
    log = log_path.open("ab")
    process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, close_fds=True)
    deadline = time.monotonic() + startup_timeout
    last_error = "not_started"
    try:
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"solana_test_validator_exited:{process.returncode}; inspect {log_path}")
            try:
                _rpc(local_url, "getHealth")
                for address in [PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID, *clone_accounts]:
                    result = _rpc(local_url, "getAccountInfo", [address, {"encoding": "base64"}])
                    if result.get("value") is None:
                        raise RuntimeError(f"cloned_account_missing:{address}")
                print(json.dumps({
                    "status": "ready", "cluster": "localnet", "venue": venue,
                    "rpc_url": local_url, "pid": process.pid,
                    "cloned_account_count": len(clone_accounts), "ledger_path": str(ledger_path),
                    "source_rpc_used_for_clone_only": True,
                    "source_rpc_url_hidden_from_validator_process_args": True,
                }, sort_keys=True))
                return process
            except Exception as error:
                last_error = type(error).__name__
                time.sleep(1)
        process.terminate()
        raise TimeoutError(f"local_validator_startup_timeout:{last_error}; inspect {log_path}")
    finally:
        source_proxy.shutdown()
        source_proxy.server_close()
        source_thread.join(timeout=2)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--ledger", required=True, type=Path)
    parser.add_argument("--rpc-port", type=int, default=8899)
    parser.add_argument("--fresh", action="store_true", help="discard the existing local snapshot and clone again")
    args = parser.parse_args()
    if not 1024 <= args.rpc_port <= 65535:
        parser.error("--rpc-port must be between 1024 and 65535")
    try:
        process = launch_fixture(args.manifest, args.ledger, rpc_port=args.rpc_port, fresh=args.fresh)
        print(f"validator_pid={process.pid}")
        return 0
    except Exception as error:
        print(str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
