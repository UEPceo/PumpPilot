"""Sequential localnet Pump/PumpSwap BUY→SELL fixture runner.

This is a test harness only. It funds a disposable in-memory payer, creates
canonical user ATAs, wraps local SOL as WSOL, then executes a guarded BUY and
an exact-quantity SELL through the journaled loopback-only backend.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
import time
from uuid import UUID
from typing import Any, Mapping

import aiohttp
from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import Message
from solders.pubkey import Pubkey
from solders.transaction import VersionedTransaction

from .auth import internal_request_signature
from .local_validator_paper import LocalValidatorError, LocalValidatorExecutionBackend
from .pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID, BUYBACK_FEE_RECIPIENT_WALLETS,
    PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID,
    SYSTEM_PROGRAM_ID as BUILDER_SYSTEM_PROGRAM_ID, TOKEN_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    build_unsigned_swap_transaction,
)
from .token2022_localnet_policy import evaluate_mint_localnet_policy
from .devnet_pump_signer_guard import validate_pump_devnet_transaction

WSOL_MINT = "So11111111111111111111111111111111111111112"


async def _rpc(session: aiohttp.ClientSession, url: str, method: str, params: list[Any]) -> Any:
    async with session.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}) as response:
        response.raise_for_status()
        body = await response.json()
    if not isinstance(body, dict) or body.get("error") or "result" not in body:
        raise LocalValidatorError(f"local_fixture_rpc_{method}_failed")
    return body["result"]


def _ata(owner: Pubkey, mint: Pubkey, token_program: Pubkey) -> Pubkey:
    return Pubkey.find_program_address(
        [bytes(owner), bytes(token_program), bytes(mint)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]


def _signed_transaction(instructions: list[Instruction], payer: Pubkey, keypair, blockhash: str) -> str:
    message = Message.new_with_blockhash(instructions, payer, Hash.from_string(blockhash))
    transaction = VersionedTransaction(message, [keypair])
    return base64.b64encode(bytes(transaction)).decode("ascii")


def _stateful_roundtrip_provenance(
    *, round_trip_id: str, venue: str, mint: str, quote_mint: str,
    token_account: str, quote_account: str, buy: Mapping[str, Any],
    sell: Mapping[str, Any],
) -> dict[str, Any]:
    """Bind the two finalized localnet legs to one ordered state transition trace."""
    def required_text(row: Mapping[str, Any], key: str) -> str:
        value = row.get(key)
        if not isinstance(value, str) or not value:
            raise LocalValidatorError(f"local_fixture_stateful_{key}_missing")
        return value

    def required_int(row: Mapping[str, Any], key: str) -> int:
        value = row.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise LocalValidatorError(f"local_fixture_stateful_{key}_invalid")
        return value

    if venue not in {"pump", "pumpswap"} or not isinstance(round_trip_id, str) or not round_trip_id:
        raise LocalValidatorError("local_fixture_stateful_context_invalid")
    if buy.get("origin") != "local_validator_confirmed_execution" or sell.get("origin") != "local_validator_confirmed_execution":
        raise LocalValidatorError("local_fixture_stateful_origin_invalid")
    if buy.get("cluster") != "localnet" or sell.get("cluster") != "localnet":
        raise LocalValidatorError("local_fixture_stateful_cluster_invalid")

    genesis_hash = required_text(buy, "genesis_hash")
    if required_text(sell, "genesis_hash") != genesis_hash:
        raise LocalValidatorError("local_fixture_stateful_genesis_mismatch")
    state_account_addresses_sha256 = required_text(buy, "state_account_addresses_sha256")
    if len(state_account_addresses_sha256) != 64 or any(
        ch not in "0123456789abcdef" for ch in state_account_addresses_sha256.lower()
    ):
        raise LocalValidatorError("local_fixture_stateful_account_manifest_digest_invalid")
    if required_text(sell, "state_account_addresses_sha256") != state_account_addresses_sha256:
        raise LocalValidatorError("local_fixture_stateful_account_manifest_mismatch")
    state_account_count = required_int(buy, "state_account_count")
    if required_int(sell, "state_account_count") != state_account_count:
        raise LocalValidatorError("local_fixture_stateful_account_count_mismatch")
    payer = required_text(buy, "payer")
    if required_text(sell, "payer") != payer:
        raise LocalValidatorError("local_fixture_stateful_payer_mismatch")

    buy_pre = required_text(buy, "pre_state_digest")
    buy_post = required_text(buy, "post_state_digest")
    sell_pre = required_text(sell, "pre_state_digest")
    sell_post = required_text(sell, "post_state_digest")
    for label, digest in (("buy_pre", buy_pre), ("buy_post", buy_post),
                          ("sell_pre", sell_pre), ("sell_post", sell_post)):
        if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest.lower()):
            raise LocalValidatorError(f"local_fixture_stateful_{label}_digest_invalid")
    if buy_post != sell_pre:
        raise LocalValidatorError("local_fixture_stateful_buy_sell_state_discontinuity")

    buy_output = required_int(buy, "output_amount_raw")
    sell_input = required_int(sell, "input_amount_raw")
    if buy_output != sell_input:
        raise LocalValidatorError("local_fixture_stateful_sell_quantity_mismatch")
    buy_slot = required_int(buy, "slot")
    sell_slot = required_int(sell, "slot")
    buy_sim_slot = required_int(buy, "simulation_slot")
    sell_sim_slot = required_int(sell, "simulation_slot")
    if sell_slot < buy_slot or sell_sim_slot < buy_sim_slot:
        raise LocalValidatorError("local_fixture_stateful_transition_order_invalid")

    context = {
        "schema_version": 1, "cluster": "localnet", "mode": "sequential_fork",
        "genesis_hash": genesis_hash, "payer": payer, "mint": mint,
        "quote_mint": quote_mint, "venue": venue, "round_trip_id": round_trip_id,
        "token_account": token_account, "quote_account": quote_account,
        "initial_state_digest": buy_pre,
        "state_account_count": state_account_count,
        "state_account_addresses_sha256": state_account_addresses_sha256,
    }
    canonical = lambda value: json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")
    context_digest = hashlib.sha256(canonical(context)).hexdigest()
    session_id = hashlib.sha256(
        b"pumppilot-localnet-stateful-session:v1:" + context_digest.encode("ascii")
    ).hexdigest()
    transitions = []
    for index, (leg, row) in enumerate((("buy", buy), ("sell", sell))):
        transaction_digest = required_text(row, "transaction_digest")
        if len(transaction_digest) != 64 or any(
            ch not in "0123456789abcdef" for ch in transaction_digest.lower()
        ):
            raise LocalValidatorError(f"local_fixture_stateful_{leg}_transaction_digest_invalid")
        transitions.append({
            "index": index, "leg": leg,
            "transaction_signature": required_text(row, "transaction_signature"),
            "transaction_digest": transaction_digest,
            "pre_state_digest": required_text(row, "pre_state_digest"),
            "post_state_digest": required_text(row, "post_state_digest"),
            "simulation_slot": required_int(row, "simulation_slot"),
            "finalized_slot": required_int(row, "slot"),
            "state_account_count": required_int(row, "state_account_count"),
            "state_account_addresses_sha256": required_text(row, "state_account_addresses_sha256"),
            "input_amount_raw": required_int(row, "input_amount_raw"),
            "output_amount_raw": required_int(row, "output_amount_raw"),
            "network_fees_lamports": required_int(row, "network_fees_lamports"),
        })
    trace = {
        "schema_version": 1, "cluster": "localnet",
        "stateful_session_id": session_id,
        "stateful_context_sha256": context_digest,
        "state_transition_count": 2, "transitions": transitions,
    }
    trace_digest = hashlib.sha256(canonical(trace)).hexdigest()
    return {
        "stateful_execution": True,
        "stateful_execution_mode": "sequential_fork",
        "stateful_cluster": "localnet",
        "stateful_session_id": session_id,
        "stateful_context_sha256": context_digest,
        "stateful_trace_sha256": trace_digest,
        "state_transition_count": 2,
        "buy_state_transition_index": 0,
        "sell_state_transition_index": 1,
        "state_continuity_verified": True,
        "stateful_trace": trace,
    }


async def fetch_strategy_input_envelope(
    mint: str, account_id: str, *, api_base_url: str | None = None, internal_secret: str | None = None,
    timeout: aiohttp.ClientTimeout | None = None,
) -> str:
    """Fetch the exact HMAC-authenticated StrategyInput envelope for this local round trip."""
    base_url = (api_base_url or os.environ.get("PUMPPILOT_INTERNAL_API_URL", "http://api:8080")).rstrip("/")
    secret = internal_secret or os.environ.get("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    if len(secret.encode("utf-8")) < 32:
        raise LocalValidatorError("local_fixture_internal_paper_secret_missing")
    if not isinstance(account_id, str) or not 36 <= len(account_id) <= 36:
        raise LocalValidatorError("local_fixture_paper_account_id_invalid")
    path = f"/internal/v1/market/{mint}/strategy-input-evidence"
    request_url = f"{base_url}{path}?account_id={quote(account_id, safe='')}"
    timestamp = str(int(time.time()))
    nonce = secrets.token_urlsafe(24)
    signature = internal_request_signature(secret, timestamp, nonce, "GET", path, b"")
    headers = {
        "X-PumpPilot-Timestamp": timestamp,
        "X-PumpPilot-Nonce": nonce,
        "X-PumpPilot-Signature": signature,
    }
    async with aiohttp.ClientSession(timeout=timeout or aiohttp.ClientTimeout(total=15)) as session:
        async with session.get(request_url, headers=headers) as response:
            if response.status != 200:
                raise LocalValidatorError(f"local_fixture_strategy_input_http_{response.status}")
            envelope = await response.text()
    if not envelope.lstrip().startswith("{") or not envelope.rstrip().endswith("}"):
        raise LocalValidatorError("local_fixture_strategy_input_response_invalid")
    if len(envelope) > 28_000:
        raise LocalValidatorError("local_fixture_strategy_input_response_too_large")
    return envelope


async def _latest_blockhash(session: aiohttp.ClientSession, url: str) -> str:
    result = await _rpc(session, url, "getLatestBlockhash", [{"commitment": "confirmed"}])
    return result["value"]["blockhash"]


async def _confirm(session: aiohttp.ClientSession, url: str, signature: str, polls: int = 240) -> None:
    # Finalization on the local test-validator takes ~21 s measured
    # (2026-12-27, Agave 4.4.2 under the runner's limits); the previous
    # 40 x 0.25 s window (10 s) always timed out before finalization,
    # so no fixture setup transaction could ever confirm.
    for _ in range(polls):
        result = await _rpc(session, url, "getSignatureStatuses", [[signature], {"searchTransactionHistory": True}])
        statuses = result.get("value", [])
        status = statuses[0] if statuses else None
        if isinstance(status, dict):
            if status.get("err") is not None:
                raise LocalValidatorError("local_fixture_setup_transaction_failed")
            if status.get("confirmationStatus") == "finalized":
                return
        await __import__("asyncio").sleep(0.25)
    raise LocalValidatorError("local_fixture_setup_confirmation_timeout")


async def _send_setup(session: aiohttp.ClientSession, url: str, backend: LocalValidatorExecutionBackend,
                      instructions: list[Instruction]) -> int:
    blockhash = await _latest_blockhash(session, url)
    encoded = _signed_transaction(instructions, backend.payer.pubkey(), backend.payer, blockhash)
    signature = await _rpc(session, url, "sendTransaction", [
        encoded, {"encoding": "base64", "skipPreflight": False, "preflightCommitment": "confirmed", "maxRetries": 0},
    ])
    await _confirm(session, url, signature)
    tx_result = await _rpc(session, url, "getTransaction", [
        signature, {"encoding": "jsonParsed", "commitment": "finalized", "maxSupportedTransactionVersion": 0},
    ])
    fee = tx_result.get("meta", {}).get("fee") if isinstance(tx_result, dict) else None
    if isinstance(fee, bool) or not isinstance(fee, int) or fee < 0:
        raise LocalValidatorError("local_fixture_setup_fee_missing")
    return fee


async def _ensure_user_accounts(backend: LocalValidatorExecutionBackend, mint: str, token_program: str,
                                quote_budget_lamports: int, venue: str,
                                buyback_fee_recipient: str) -> tuple[str, str, int, int]:
    from solders.pubkey import Pubkey

    url = backend.rpc_url
    owner = backend.payer.pubkey()
    base_mint = Pubkey.from_string(mint)
    quote_mint = Pubkey.from_string(WSOL_MINT)
    base_program = Pubkey.from_string(token_program)
    quote_program = TOKEN_PROGRAM_ID
    base_ata = _ata(owner, base_mint, base_program)
    quote_ata = _ata(owner, quote_mint, quote_program)
    async with aiohttp.ClientSession(timeout=backend.timeout) as session:
        airdrop = await _rpc(session, url, "requestAirdrop", [str(owner), max(1_000_000_000, quote_budget_lamports + 50_000_000)])
        await _confirm(session, url, airdrop)
        buyback_ata = Pubkey.from_string(buyback_fee_recipient)
        buyback_wallet = None
        if venue == "pumpswap":
            buyback_wallet = next((
                wallet for wallet in BUYBACK_FEE_RECIPIENT_WALLETS
                if _ata(wallet, quote_mint, quote_program) == buyback_ata
            ), None)
            if buyback_wallet is None:
                raise LocalValidatorError("local_fixture_buyback_ata_not_in_pinned_allowlist")
            lookup_addresses = [str(base_ata), str(quote_ata), str(buyback_ata)]
        else:
            lookup_addresses = [str(base_ata), str(quote_ata)]
        account_result = await _rpc(session, url, "getMultipleAccounts", [
            lookup_addresses, {"encoding": "base64", "commitment": "confirmed"},
        ])
        values = account_result.get("value") if isinstance(account_result, dict) else None
        if not isinstance(values, list) or len(values) != len(lookup_addresses):
            raise LocalValidatorError("local_fixture_user_account_lookup_failed")
        base_info, quote_info = values[:2]
        buyback_info = values[2] if venue == "pumpswap" else None
        setup: list[Instruction] = []
        account_specs = [(base_ata, base_info, base_mint, base_program, owner)]
        if venue == "pumpswap":
            account_specs.extend([
                (quote_ata, quote_info, quote_mint, quote_program, owner),
                (buyback_ata, buyback_info, quote_mint, quote_program, buyback_wallet),
            ])
        for address, info, mint_key, program, token_owner in account_specs:
            if info is None:
                setup.append(Instruction(
                    ASSOCIATED_TOKEN_PROGRAM_ID, b"",
                    [
                        AccountMeta(owner, True, True), AccountMeta(address, False, True),
                        AccountMeta(token_owner, False, False), AccountMeta(mint_key, False, False),
                        AccountMeta(BUILDER_SYSTEM_PROGRAM_ID, False, False),
                        AccountMeta(program, False, False),
                    ],
                ))
        rent_lamports = 0
        setup_network_fees = 0
        if setup:
            setup_network_fees += await _send_setup(session, url, backend, setup)
            # Batch 51: Token-2022 ATAs are larger than the classic 165
            # bytes (account-type byte + ImmutableOwner/TransferFeeAmount
            # TLV), so the 165-based estimate understates their rent.
            # Re-measure the lamports the validator actually funded into
            # the accounts this setup created; pre-existing accounts
            # contribute the classic estimate only if they were created
            # here, which they were not.
            created = [str(address) for address, info, *_rest in account_specs if info is None]
            if created:
                funded = await _rpc(session, url, "getMultipleAccounts", [
                    created, {"encoding": "base64", "commitment": "confirmed"},
                ])
                funded_values = funded.get("value") if isinstance(funded, dict) else None
                if not isinstance(funded_values, list) or len(funded_values) != len(created):
                    raise LocalValidatorError("local_fixture_created_account_lookup_failed")
                measured = 0
                for info in funded_values:
                    if not isinstance(info, dict) or not isinstance(info.get("lamports"), int):
                        raise LocalValidatorError("local_fixture_created_account_missing")
                    measured += int(info["lamports"])
                rent_lamports = measured
        # Pump v3 SOL-paired trades debit payer lamports directly. PumpSwap
        # trades debit the wrapped-SOL ATA, so only that venue wraps local SOL.
        if venue == "pumpswap":
            transfer_data = (2).to_bytes(4, "little") + int(quote_budget_lamports).to_bytes(8, "little")
            transfer = Instruction(
                BUILDER_SYSTEM_PROGRAM_ID, transfer_data,
                [AccountMeta(owner, True, True), AccountMeta(quote_ata, False, True)],
            )
            sync_native = Instruction(quote_program, bytes((17,)), [AccountMeta(quote_ata, False, True)])
            setup_network_fees += await _send_setup(session, url, backend, [transfer, sync_native])
    return str(base_ata), str(quote_ata), rent_lamports, setup_network_fees


async def _localnet_mint_policy(backend: LocalValidatorExecutionBackend, mint: str,
                                token_program: str):
    """Judge the cloned mint's real bytes against the localnet policy.

    Returns (policy, fee_for_local_epoch). The fee schedule must be the
    one the *local validator's* clock selects: a cloned fork starts at
    a low epoch, so it can differ from the mainnet quote's schedule;
    executed amounts are then reconciled against intent minimums by
    the importer, fail-closed.
    """
    async with aiohttp.ClientSession(timeout=backend.timeout) as session:
        result = await _rpc(session, backend.rpc_url, "getAccountInfo", [
            mint, {"encoding": "base64", "commitment": "confirmed"},
        ])
        value = result.get("value") if isinstance(result, dict) else None
        if not isinstance(value, dict):
            raise LocalValidatorError("local_fixture_mint_account_missing")
        if value.get("owner") != token_program:
            raise LocalValidatorError("local_fixture_mint_owner_mismatch")
        data = value.get("data")
        encoded = data[0] if isinstance(data, list) and data else ""
        try:
            raw = base64.b64decode(encoded, validate=True)
        except Exception:
            raise LocalValidatorError("local_fixture_mint_data_invalid") from None
        policy = evaluate_mint_localnet_policy(token_program, raw)
        if not policy.supported:
            raise LocalValidatorError(f"local_fixture_mint_policy_unsupported:{policy.reason}")
        epoch_info = await _rpc(session, backend.rpc_url, "getEpochInfo", [])
        epoch = epoch_info.get("epoch") if isinstance(epoch_info, dict) else None
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise LocalValidatorError("local_fixture_epoch_invalid")
        try:
            fee = policy.fee_for_epoch(epoch)
        except Exception:
            raise LocalValidatorError("local_fixture_transfer_fee_epoch_invalid") from None
    return policy, fee


# Account sizes include the Anchor 8-byte discriminator and are derived from
# the pinned official Pump/PumpSwap IDL struct field layouts.
PUMP_USER_VOLUME_ACCOUNT_SIZE = 106
PUMPSWAP_USER_VOLUME_ACCOUNT_SIZE = 90
PUMP_BONDING_CURVE_V3_ACCOUNT_SIZE = 206
PUMPSWAP_POOL_ACCOUNT_SIZE = 287


async def _execution_rent_requirements(
    backend: LocalValidatorExecutionBackend, *, venue: str, user_volume_accumulator: str,
    bonding_curve: str | None = None, pool: str | None = None,
) -> int:
    async with aiohttp.ClientSession(timeout=backend.timeout) as session:
        rent_total = 0
        volume_size = PUMP_USER_VOLUME_ACCOUNT_SIZE if venue == "pump" else PUMPSWAP_USER_VOLUME_ACCOUNT_SIZE
        volume_owner = str(PUMP_PROGRAM_ID) if venue == "pump" else str(PUMPSWAP_PROGRAM_ID)
        volume_info = await _rpc(session, backend.rpc_url, "getAccountInfo", [
            user_volume_accumulator, {"encoding": "base64", "commitment": "confirmed"},
        ])
        value = volume_info.get("value")
        if value is None:
            rent_total += int(await _rpc(
                session, backend.rpc_url, "getMinimumBalanceForRentExemption", [volume_size],
            ))
        else:
            if value.get("owner") != volume_owner:
                raise LocalValidatorError("local_fixture_user_volume_accumulator_owner_mismatch")
            data = value.get("data")
            encoded = data[0] if isinstance(data, list) and data else ""
            data_len = len(base64.b64decode(encoded)) if encoded else 0
            if data_len < volume_size:
                minimum = int(await _rpc(
                    session, backend.rpc_url, "getMinimumBalanceForRentExemption", [volume_size],
                ))
                rent_total += max(0, minimum - int(value.get("lamports", 0)))
        if venue == "pumpswap" and pool:
            pool_info = await _rpc(session, backend.rpc_url, "getAccountInfo", [
                pool, {"encoding": "base64", "commitment": "confirmed"},
            ])
            pool_value = pool_info.get("value")
            if not isinstance(pool_value, dict) or pool_value.get("owner") != str(PUMPSWAP_PROGRAM_ID):
                raise LocalValidatorError("local_fixture_pumpswap_pool_owner_mismatch")
            pool_data = pool_value.get("data")
            pool_encoded = pool_data[0] if isinstance(pool_data, list) and pool_data else ""
            pool_data_len = len(base64.b64decode(pool_encoded)) if pool_encoded else 0
            if pool_data_len < PUMPSWAP_POOL_ACCOUNT_SIZE:
                minimum = int(await _rpc(
                    session, backend.rpc_url, "getMinimumBalanceForRentExemption",
                    [PUMPSWAP_POOL_ACCOUNT_SIZE],
                ))
                rent_total += max(0, minimum - int(pool_value.get("lamports", 0)))
        if venue == "pump" and bonding_curve:
            curve_info = await _rpc(session, backend.rpc_url, "getAccountInfo", [
                bonding_curve, {"encoding": "base64", "commitment": "confirmed"},
            ])
            curve = curve_info.get("value")
            if not isinstance(curve, dict) or curve.get("owner") != str(PUMP_PROGRAM_ID):
                raise LocalValidatorError("local_fixture_bonding_curve_owner_mismatch")
            data = curve.get("data")
            encoded = data[0] if isinstance(data, list) and data else ""
            data_len = len(base64.b64decode(encoded)) if encoded else 0
            if data_len < PUMP_BONDING_CURVE_V3_ACCOUNT_SIZE:
                minimum = int(await _rpc(
                    session, backend.rpc_url, "getMinimumBalanceForRentExemption",
                    [PUMP_BONDING_CURVE_V3_ACCOUNT_SIZE],
                ))
                rent_total += max(0, minimum - int(curve.get("lamports", 0)))
        return rent_total

async def execute_local_pump_round_trip(
    backend: LocalValidatorExecutionBackend,
    *,
    venue: str,
    accounts: Mapping[str, str],
    mint: str,
    token_program: str,
    quote_budget_lamports: int,
    buy_token_amount_raw: int,
    minimum_buy_token_raw: int,
    minimum_sell_quote_raw: int,
    round_trip_id: str,
    strategy_input_envelope: str | None = None,
    paper_account_id: str | None = None,
) -> dict[str, Any]:
    """Run a localnet BUY and an exact-quantity SELL, both journaled and finalized."""
    if not isinstance(backend, LocalValidatorExecutionBackend) or backend.journal_pool is None:
        raise LocalValidatorError("local_fixture_requires_journaled_localnet_backend")
    if venue not in ("pump", "pumpswap") or mint == WSOL_MINT:
        raise LocalValidatorError("local_fixture_venue_or_mint_invalid")
    if not 16 <= len(round_trip_id) <= 90:
        raise LocalValidatorError("local_fixture_round_trip_id_invalid")
    if not isinstance(paper_account_id, str):
        raise LocalValidatorError("local_fixture_paper_account_id_required")
    try:
        if str(UUID(paper_account_id)) != paper_account_id.lower():
            raise ValueError()
    except (ValueError, TypeError, AttributeError):
        raise LocalValidatorError("local_fixture_paper_account_id_invalid") from None
    if strategy_input_envelope is not None and (
        not isinstance(strategy_input_envelope, str) or not 2 <= len(strategy_input_envelope) <= 28_000
        or not strategy_input_envelope.lstrip().startswith("{") or not strategy_input_envelope.rstrip().endswith("}")
    ):
        raise LocalValidatorError("local_fixture_strategy_input_envelope_invalid")
    if accounts.get("base_mint") != mint or accounts.get("quote_mint") != WSOL_MINT:
        raise LocalValidatorError("local_fixture_account_mint_binding_mismatch")
    if accounts.get("quote_token_program") != str(TOKEN_PROGRAM_ID):
        raise LocalValidatorError("local_fixture_wsol_token_program_mismatch")
    if token_program not in (str(TOKEN_PROGRAM_ID), str(TOKEN_2022_PROGRAM_ID)) \
            or accounts.get("base_token_program") != token_program:
        raise LocalValidatorError("local_fixture_base_token_program_unsupported")
    if quote_budget_lamports <= 0 or buy_token_amount_raw <= 0 or minimum_buy_token_raw <= 0 or minimum_sell_quote_raw <= 0:
        raise LocalValidatorError("local_fixture_amounts_invalid")
    if minimum_buy_token_raw > buy_token_amount_raw:
        raise LocalValidatorError("local_fixture_buy_minimum_exceeds_target")

    base_ata, quote_ata, rent_lamports, setup_network_fees = await _ensure_user_accounts(
        backend, mint, token_program, quote_budget_lamports, venue,
        accounts["buyback_fee_recipient"],
    )
    if strategy_input_envelope is None:
        strategy_input_envelope = await fetch_strategy_input_envelope(
            mint, paper_account_id, timeout=backend.timeout,
        )
    decision_digest = hashlib.sha256(strategy_input_envelope.encode("utf-8")).hexdigest()
    try:
        paper_account_id = str(UUID(paper_account_id or os.environ.get("PAPER_ACCOUNT_ID", "")))
    except (ValueError, TypeError, AttributeError):
        raise LocalValidatorError("local_fixture_paper_account_id_required") from None
    bound = dict(accounts)
    if venue == "pump":
        bound["user"] = backend.payer_pubkey
        bound["associated_base_user"] = base_ata
        bound["associated_quote_user"] = quote_ata
        bound["user_volume_accumulator"] = str(Pubkey.find_program_address(
            [b"user_volume_accumulator", bytes(backend.payer.pubkey())],
            PUMP_PROGRAM_ID,
        )[0])
        program_id = str(PUMP_PROGRAM_ID)
    else:
        bound["user"] = backend.payer_pubkey
        bound["user_base_token_account"] = base_ata
        bound["user_quote_token_account"] = quote_ata
        bound["user_volume_accumulator"] = str(Pubkey.find_program_address(
            [b"user_volume_accumulator", bytes(backend.payer.pubkey())],
            Pubkey.from_string(PUMPSWAP_PROGRAM_ID),
        )[0])
        program_id = str(PUMPSWAP_PROGRAM_ID)

    # Batch 51: judge the cloned mint's actual bytes (extension allowlist)
    # and bind the transfer-fee schedule for the local validator's epoch
    # before any transaction is built. Unsupported extensions abort this
    # round trip with a named reason; the worker records it as this
    # intent's failure, nothing else is affected.
    _mint_policy, expected_transfer_fee = await _localnet_mint_policy(
        backend, mint, token_program,
    )
    transfer_fee_counterparty = (
        bound["pool_base_token_account"] if venue == "pumpswap"
        else bound["associated_base_bonding_curve"]
    )

    execution_rent_lamports = await _execution_rent_requirements(
        backend, venue=venue, user_volume_accumulator=bound["user_volume_accumulator"],
        bonding_curve=bound.get("bonding_curve"), pool=bound.get("pool"),
    )
    rent_lamports += execution_rent_lamports
    quote_mode = "lamports" if venue == "pump" else "token"
    quote_account = backend.payer_pubkey if quote_mode == "lamports" else quote_ata
    # Snapshot every route/venue account from the verified manifest on both
    # legs, not only the two user token accounts. This makes the cross-leg
    # digest continuity cover the curve/pool and vault state mutated by BUY.
    route_state_accounts = sorted(set(bound.values()) - {base_ata, quote_account})

    async with aiohttp.ClientSession(timeout=backend.timeout) as session:
        buy_blockhash = await _latest_blockhash(session, backend.rpc_url)
    buy_tx = build_unsigned_swap_transaction(
        venue=venue, leg="buy", accounts=bound,
        amount_raw=buy_token_amount_raw, limit_amount_raw=quote_budget_lamports,
        recent_blockhash=buy_blockhash,
    )
    validate_pump_devnet_transaction(
        buy_tx, expected_wallet=backend.payer_pubkey, expected_mint=mint,
        expected_quote_mint=WSOL_MINT,
        expected_curve_or_pool=bound["bonding_curve"] if venue == "pump" else bound["pool"],
        expected_amount=buy_token_amount_raw, expected_limit_amount=quote_budget_lamports,
        venue=venue, leg="buy",
        expected_pool_base_vault=bound.get("pool_base_token_account"),
        expected_pool_quote_vault=bound.get("pool_quote_token_account"),
        expected_base_token_program=bound["base_token_program"],
        expected_quote_token_program=bound["quote_token_program"],
    )
    buy = await backend.execute(
        encoded_transaction=buy_tx, expected_program_ids={program_id},
        mint=mint, quote_mint=WSOL_MINT, token_account=base_ata, quote_account=quote_account,
        leg="buy", expected_input_raw=quote_budget_lamports,
        minimum_output_raw=minimum_buy_token_raw,
        idempotency_key=f"{round_trip_id}:buy", decision_digest=decision_digest,
        strategy_input_envelope=strategy_input_envelope, paper_account_id=paper_account_id, rent_lamports=rent_lamports,
        additional_network_fees_lamports=setup_network_fees, quote_mode=quote_mode,
        rent_in_execution_lamports=execution_rent_lamports,
        route_state_accounts=route_state_accounts,
        expected_transfer_fee=expected_transfer_fee,
        transfer_fee_counterparty_account=transfer_fee_counterparty,
    )
    exact_bought_raw = int(buy["output_amount_raw"])
    if exact_bought_raw <= 0:
        raise LocalValidatorError("local_fixture_buy_output_invalid")
    async with aiohttp.ClientSession(timeout=backend.timeout) as session:
        sell_blockhash = await _latest_blockhash(session, backend.rpc_url)
    sell_tx = build_unsigned_swap_transaction(
        venue=venue, leg="sell", accounts=bound,
        amount_raw=exact_bought_raw, limit_amount_raw=minimum_sell_quote_raw,
        recent_blockhash=sell_blockhash,
    )
    validate_pump_devnet_transaction(
        sell_tx, expected_wallet=backend.payer_pubkey, expected_mint=mint,
        expected_quote_mint=WSOL_MINT,
        expected_curve_or_pool=bound["bonding_curve"] if venue == "pump" else bound["pool"],
        expected_amount=exact_bought_raw, expected_limit_amount=minimum_sell_quote_raw,
        venue=venue, leg="sell",
        expected_pool_base_vault=bound.get("pool_base_token_account"),
        expected_pool_quote_vault=bound.get("pool_quote_token_account"),
        expected_base_token_program=bound["base_token_program"],
        expected_quote_token_program=bound["quote_token_program"],
    )
    sell = await backend.execute(
        encoded_transaction=sell_tx, expected_program_ids={program_id},
        mint=mint, quote_mint=WSOL_MINT, token_account=base_ata, quote_account=quote_account,
        leg="sell", expected_input_raw=exact_bought_raw,
        minimum_output_raw=minimum_sell_quote_raw,
        idempotency_key=f"{round_trip_id}:sell", decision_digest=decision_digest,
        strategy_input_envelope=strategy_input_envelope, paper_account_id=paper_account_id,
        quote_mode=quote_mode, route_state_accounts=route_state_accounts,
        expected_transfer_fee=expected_transfer_fee,
        transfer_fee_counterparty_account=transfer_fee_counterparty,
    )
    if int(sell["input_amount_raw"]) != exact_bought_raw:
        raise LocalValidatorError("local_fixture_sell_not_exact_buy_quantity")
    provenance = _stateful_roundtrip_provenance(
        round_trip_id=round_trip_id, venue=venue, mint=mint, quote_mint=WSOL_MINT,
        token_account=base_ata, quote_account=quote_account, buy=buy, sell=sell,
    )
    from .local_execution_journal import append_event
    async with backend.journal_pool.acquire() as conn:
        await append_event(
            conn, UUID(sell["journal_execution_id"]),
            "stateful_round_trip_reconciled", "localnet",
            provenance,
            signature=sell["transaction_signature"], slot=sell["slot"],
        )
    buy = {**buy, **{key: value for key, value in provenance.items() if key != "stateful_trace"},
           "state_transition_index": 0}
    sell = {**sell, **provenance, "state_transition_index": 1}
    return {"origin": "local_validator_confirmed_execution", "cluster": "localnet",
            "round_trip_id": round_trip_id, "mint": mint,
            **provenance, "buy": buy, "sell": sell, "signed": True, "broadcast": True,
            "both_finalized_and_reconciled": True}
