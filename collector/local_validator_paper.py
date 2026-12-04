"""Read-only local-validator transaction simulation for PAPER evidence.
This module never signs, sends, or confirms transactions.
"""
from __future__ import annotations
import base64
import hashlib
from typing import Any
import aiohttp
from solders.transaction import VersionedTransaction
from solders.signature import Signature

TOKEN_PROGRAM_IDS = frozenset({
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
})
COMPUTE_BUDGET_PROGRAM = "ComputeBudget111111111111111111111111111111"

class LocalValidatorError(ValueError):
    pass

def _token_account(account: dict[str, Any], *, mint: str, owner: str) -> tuple[int, int]:
    if not isinstance(account, dict) or account.get("owner") not in TOKEN_PROGRAM_IDS:
        raise LocalValidatorError("token_account_program_unverified")
    data = account.get("data")
    parsed = data.get("parsed") if isinstance(data, dict) else None
    info = parsed.get("info") if isinstance(parsed, dict) else None
    amount = info.get("tokenAmount") if isinstance(info, dict) else None
    if not isinstance(info, dict) or not isinstance(amount, dict):
        raise LocalValidatorError("token_account_not_json_parsed")
    if info.get("mint") != mint or info.get("owner") != owner:
        raise LocalValidatorError("token_account_identity_mismatch")
    raw, decimals = amount.get("amount"), amount.get("decimals")
    if (not isinstance(raw, str) or not raw.isdigit()
            or isinstance(decimals, bool) or not isinstance(decimals, int)
            or not 0 <= decimals <= 18):
        raise LocalValidatorError("token_account_amount_invalid")
    return int(raw), decimals

def _transaction_programs(encoded: str, signer: str) -> tuple[bytes, tuple[str, ...], tuple[str, ...]]:
    try:
        raw = base64.b64decode(encoded, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
    except Exception as exc:
        raise LocalValidatorError("transaction_decode_failed") from exc
    message = tx.message
    keys = tuple(str(key) for key in message.account_keys)
    if message.header.num_required_signatures != 1 or not keys or keys[0] != signer:
        raise LocalValidatorError("transaction_signer_set_invalid")
    if getattr(message, "address_table_lookups", ()):
        raise LocalValidatorError("address_lookup_tables_not_supported")
    if len(tx.signatures) != 1 or tx.signatures[0] != Signature.default():
        raise LocalValidatorError("signed_transaction_not_allowed")
    try:
        if any(tx.verify_with_results()):
            raise LocalValidatorError("signed_transaction_not_allowed")
    except LocalValidatorError:
        raise
    except Exception as exc:
        raise LocalValidatorError("transaction_signature_state_invalid") from exc
    programs = []
    for instruction in message.instructions:
        try:
            programs.append(keys[instruction.program_id_index])
        except (IndexError, TypeError) as exc:
            raise LocalValidatorError("instruction_program_index_invalid") from exc
    if not programs:
        raise LocalValidatorError("transaction_has_no_instructions")
    return raw, tuple(programs), keys

def _account_at(response: dict[str, Any], index: int) -> dict[str, Any]:
    values = response.get("value") if isinstance(response, dict) else None
    if not isinstance(values, list) or index >= len(values) or not isinstance(values[index], dict):
        raise LocalValidatorError("simulation_account_missing")
    return values[index]

def validate_simulated_token_deltas(*, before: dict[str, Any], simulated: dict[str, Any],
    mint: str, quote_mint: str, owner: str, leg: str, expected_input_raw: int,
    minimum_output_raw: int) -> dict[str, int]:
    if leg not in {"buy", "sell"} or expected_input_raw <= 0 or minimum_output_raw <= 0:
        raise LocalValidatorError("simulation_intent_invalid")
    pre_slot = before.get("context", {}).get("slot")
    post_slot = simulated.get("context", {}).get("slot")
    if (isinstance(pre_slot, bool) or not isinstance(pre_slot, int) or pre_slot <= 0
            or isinstance(post_slot, bool) or not isinstance(post_slot, int)
            or post_slot < pre_slot or post_slot - pre_slot > 2):
        raise LocalValidatorError("simulation_slot_stale")
    pre_token, token_decimals = _token_account(_account_at(before, 0), mint=mint, owner=owner)
    pre_quote, quote_decimals = _token_account(_account_at(before, 1), mint=quote_mint, owner=owner)
    post_token, post_token_decimals = _token_account(_account_at(simulated, 0), mint=mint, owner=owner)
    post_quote, post_quote_decimals = _token_account(_account_at(simulated, 1), mint=quote_mint, owner=owner)
    if token_decimals != post_token_decimals or quote_decimals != post_quote_decimals:
        raise LocalValidatorError("token_decimals_changed_during_simulation")
    token_delta, quote_delta = post_token - pre_token, post_quote - pre_quote
    input_debit, output_credit = (-quote_delta, token_delta) if leg == "buy" else (-token_delta, quote_delta)
    if input_debit != expected_input_raw:
        raise LocalValidatorError("simulation_input_debit_not_exact")
    if output_credit < minimum_output_raw or output_credit <= 0:
        raise LocalValidatorError("simulation_output_below_minimum")
    return {"input_amount_raw": input_debit, "output_amount_raw": output_credit,
        "token_decimals": token_decimals, "quote_decimals": quote_decimals,
        "pre_slot": pre_slot, "simulation_slot": post_slot}

class LocalValidatorSimulationBackend:
    """Simulate a pre-built unsigned transaction against a loopback validator."""
    def __init__(self, rpc_url: str, *, timeout_seconds: float = 10.0):
        if not rpc_url.startswith(("http://127.0.0.1:", "http://localhost:")):
            raise LocalValidatorError("local_validator_loopback_url_required")
        if timeout_seconds <= 0:
            raise LocalValidatorError("local_validator_config_invalid")
        self.rpc_url = rpc_url
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)

    async def _rpc(self, session: aiohttp.ClientSession, method: str, params: list[Any]) -> dict[str, Any]:
        async with session.post(self.rpc_url, json={"jsonrpc":"2.0","id":1,"method":method,"params":params}) as response:
            response.raise_for_status()
            body = await response.json()
        if not isinstance(body, dict) or body.get("error") or "result" not in body:
            raise LocalValidatorError(f"local_validator_rpc_{method}_failed")
        return body["result"]

    async def simulate(self, *, encoded_transaction: str, expected_signer: str,
        expected_program_ids: set[str], mint: str, quote_mint: str,
        token_account: str, quote_account: str, leg: str,
        expected_input_raw: int, minimum_output_raw: int) -> dict[str, Any]:
        raw, invoked, account_keys = _transaction_programs(encoded_transaction, expected_signer)
        if not expected_program_ids:
            raise LocalValidatorError("transaction_program_allowlist_empty")
        if token_account not in account_keys or quote_account not in account_keys:
            raise LocalValidatorError("token_accounts_not_in_transaction")
        allowed = set(expected_program_ids) | {COMPUTE_BUDGET_PROGRAM}
        if set(invoked) - allowed or not set(expected_program_ids).issubset(set(invoked)):
            raise LocalValidatorError("transaction_program_allowlist_mismatch")
        addresses = [token_account, quote_account]
        async with aiohttp.ClientSession(timeout=self.timeout) as session:
            before = await self._rpc(session, "getMultipleAccounts",
                [addresses, {"encoding":"jsonParsed","commitment":"processed"}])
            sim = await self._rpc(session, "simulateTransaction", [
                base64.b64encode(raw).decode("ascii"),
                {"encoding":"base64","commitment":"processed","sigVerify":False,
                 "replaceRecentBlockhash":True,
                 "accounts":{"encoding":"jsonParsed","addresses":addresses}},
            ])
        value = sim.get("value", {}) if isinstance(sim, dict) else {}
        if value.get("err") is not None:
            raise LocalValidatorError("local_validator_simulation_failed")
        accounts = value.get("accounts")
        if not isinstance(accounts, list):
            raise LocalValidatorError("simulation_accounts_not_returned")
        deltas = validate_simulated_token_deltas(before=before,
            simulated={"context":sim.get("context"),"value":accounts}, mint=mint,
            quote_mint=quote_mint, owner=expected_signer, leg=leg,
            expected_input_raw=expected_input_raw, minimum_output_raw=minimum_output_raw)
        return {**deltas, "origin":"local_validator_simulation",
            "transaction_digest":hashlib.sha256(raw).hexdigest(),
            "network_fee_lamports":value.get("fee"), "simulation_only":True,
            "signed":False, "broadcast":False}
