"""Loopback-only local-validator PAPER simulation and ephemeral execution evidence.
The simulation backend is read-only. The execution backend signs only with a
disposable in-memory payer and submits only to a loopback test validator.
"""
from __future__ import annotations
import base64
import hashlib
import json
import time
from typing import Any
import aiohttp
from solders.transaction import VersionedTransaction
from solders.signature import Signature
from solders.pubkey import Pubkey

from .pump_account_decoders import TransferFee, calculate_transfer_fee
from .token2022_localnet_policy import evaluate_account_extensions

TOKEN_PROGRAM_IDS = frozenset({
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
})
COMPUTE_BUDGET_PROGRAM = "ComputeBudget111111111111111111111111111111"
ASSOCIATED_TOKEN_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"
WSOL_MINT = "So11111111111111111111111111111111111111112"

class LocalValidatorError(ValueError):
    pass

def _normalize_route_state_accounts(
    route_state_accounts: list[str] | None, *, token_account: str, quote_account: str,
) -> list[str]:
    if route_state_accounts is None:
        return []
    if not isinstance(route_state_accounts, list) or len(route_state_accounts) > 96:
        raise LocalValidatorError("local_validator_route_state_accounts_invalid")
    normalized: list[str] = []
    for value in route_state_accounts:
        try:
            address = str(Pubkey.from_string(value))
        except Exception:
            raise LocalValidatorError("local_validator_route_state_account_pubkey_invalid") from None
        if address != value or address in {token_account, quote_account} or address in normalized:
            raise LocalValidatorError("local_validator_route_state_account_duplicate_or_reserved")
        normalized.append(address)
    return sorted(normalized)


def _account_state_digest(accounts: list[dict[str, Any]], addresses: list[str]) -> str:
    if len(accounts) != len(addresses) or not accounts:
        raise LocalValidatorError("local_validator_state_digest_accounts_invalid")
    canonical = json.dumps(
        {"addresses": addresses, "accounts": accounts},
        sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("ascii")
    return hashlib.sha256(canonical).hexdigest()


def _token_account(account: dict[str, Any], *, mint: str, owner: str) -> tuple[int, int, int]:
    """Return (amount, decimals, withheld) for a jsonParsed token account.

    Token-2022 transfer-fee semantics (measured live on the local
    validator in the batch-54 synthetic lab): the parsed ``amount`` is
    the transferable balance and EXCLUDES the withheld fee; the
    withheld amount sits disjointly in the TransferFeeAmount
    extension. An incoming transfer of gross D therefore shows
    ``delta amount = D - fee(D)`` and ``delta withheld = fee(D)``.
    (The batch-51 model assumed amount included withheld, which
    double-subtracts the fee and can never reconcile a charging mint.)
    Account extensions are judged against the localnet allowlist; an
    unlisted or active blocking extension fails closed here.
    """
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
    supported, reason, withheld = evaluate_account_extensions(info.get("extensions"))
    if not supported:
        raise LocalValidatorError(f"token_account_{reason}")
    return int(raw), decimals, withheld


def _counterparty_withheld(account: dict[str, Any], *, mint: str) -> tuple[str, int]:
    """Withheld amount of a pool/curve vault token account (owner = vault authority).

    The vault's owner is the pool/curve address itself, which the caller
    does not know a priori; identity is bound by mint + token program and
    by requiring the same parsed owner before and after the leg.
    """
    if not isinstance(account, dict) or account.get("owner") not in TOKEN_PROGRAM_IDS:
        raise LocalValidatorError("counterparty_account_program_unverified")
    data = account.get("data")
    parsed = data.get("parsed") if isinstance(data, dict) else None
    info = parsed.get("info") if isinstance(parsed, dict) else None
    if not isinstance(info, dict) or info.get("mint") != mint:
        raise LocalValidatorError("counterparty_account_identity_mismatch")
    owner = info.get("owner")
    if not isinstance(owner, str) or not owner:
        raise LocalValidatorError("counterparty_account_identity_mismatch")
    supported, reason, withheld = evaluate_account_extensions(info.get("extensions"))
    if not supported:
        raise LocalValidatorError(f"counterparty_account_{reason}")
    return owner, withheld

def _assert_associated_token_account(address: str, *, mint: str, owner: str, token_program: str) -> None:
    """Require the canonical ATA for the supplied owner/mint/token-program tuple."""
    from solders.pubkey import Pubkey
    if token_program not in TOKEN_PROGRAM_IDS:
        raise LocalValidatorError("token_account_program_unverified")
    try:
        expected, _bump = Pubkey.find_program_address(
            [bytes(Pubkey.from_string(owner)), bytes(Pubkey.from_string(token_program)),
             bytes(Pubkey.from_string(mint))],
            Pubkey.from_string(ASSOCIATED_TOKEN_PROGRAM_ID),
        )
        actual = Pubkey.from_string(address)
    except Exception as exc:
        raise LocalValidatorError("token_account_address_invalid") from exc
    if actual != expected:
        raise LocalValidatorError("token_account_not_canonical_ata")

def _transaction_programs(
    encoded: str, signer: str, *,
    resolved_lookup_tables: dict[str, list[str]] | None = None,
) -> tuple[bytes, tuple[str, ...], tuple[str, ...]]:
    """Decode an unsigned v0/legacy transaction and expand verified ALT addresses.

    ALT account bytes must be resolved and dual-provider validated by the caller.
    This function only binds each compiled index to the supplied table contents.
    """
    try:
        raw = base64.b64decode(encoded, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
    except Exception as exc:
        raise LocalValidatorError("transaction_decode_failed") from exc
    message = tx.message
    static_keys = [str(key) for key in message.account_keys]
    if message.header.num_required_signatures != 1 or not static_keys or static_keys[0] != signer:
        raise LocalValidatorError("transaction_signer_set_invalid")
    lookups = list(getattr(message, "address_table_lookups", ()) or ())
    resolved = resolved_lookup_tables or {}
    if len({str(item.account_key) for item in lookups}) != len(lookups):
        raise LocalValidatorError("address_lookup_table_duplicate")
    if set(resolved) != {str(item.account_key) for item in lookups}:
        if lookups:
            raise LocalValidatorError("address_lookup_table_resolution_incomplete")
        if resolved:
            raise LocalValidatorError("unexpected_address_lookup_table_resolution")
    loaded_writable: list[str] = []
    loaded_readonly: list[str] = []
    for lookup in lookups:
        table_key = str(lookup.account_key)
        addresses = resolved.get(table_key)
        if not isinstance(addresses, list) or not addresses or len(addresses) > 256:
            raise LocalValidatorError("address_lookup_table_addresses_invalid")
        for address in addresses:
            try:
                from solders.pubkey import Pubkey
                Pubkey.from_string(address)
            except Exception:
                raise LocalValidatorError("address_lookup_table_address_invalid") from None
        writable_indexes = list(bytes(lookup.writable_indexes))
        readonly_indexes = list(bytes(lookup.readonly_indexes))
        if (len(set(writable_indexes)) != len(writable_indexes)
                or len(set(readonly_indexes)) != len(readonly_indexes)
                or set(writable_indexes) & set(readonly_indexes)
                or any(index >= len(addresses) for index in writable_indexes + readonly_indexes)):
            raise LocalValidatorError("address_lookup_table_index_invalid")
        loaded_writable.extend(addresses[index] for index in writable_indexes)
        loaded_readonly.extend(addresses[index] for index in readonly_indexes)
    keys = tuple(static_keys + loaded_writable + loaded_readonly)
    if len(set(keys)) != len(keys):
        raise LocalValidatorError("transaction_account_key_duplicate")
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
            # Program IDs must be static message keys; ALT-loaded accounts are
            # account metas only and cannot expand the invoked-program allowlist.
            if instruction.program_id_index >= len(static_keys):
                raise IndexError()
            programs.append(static_keys[instruction.program_id_index])
            for account_index in instruction.accounts:
                if account_index >= len(keys):
                    raise IndexError()
        except (IndexError, TypeError) as exc:
            raise LocalValidatorError("instruction_program_or_account_index_invalid") from exc
    if not programs:
        raise LocalValidatorError("transaction_has_no_instructions")
    return raw, tuple(programs), keys

def _simulation_fee(sim_value: dict[str, Any]) -> int:
    """Network fee of a simulateTransaction result.

    Agave's simulateTransaction returns the fee at the top level of
    the result value (``value.fee``, measured on Agave 4.4.2); there
    is no ``meta`` object in a simulation response — that shape only
    exists on getTransaction, which is why the previous meta.fee read
    could never succeed against a real validator. A nested meta.fee
    is still accepted for robustness; anything else fails closed.
    """
    fee = sim_value.get("fee")
    if fee is None and isinstance(sim_value.get("meta"), dict):
        fee = sim_value["meta"].get("fee")
    if isinstance(fee, bool) or not isinstance(fee, int) or fee < 0:
        raise LocalValidatorError("local_validator_simulation_fee_missing")
    return fee


def _account_at(response: dict[str, Any], index: int) -> dict[str, Any]:
    values = response.get("value") if isinstance(response, dict) else None
    if not isinstance(values, list) or index >= len(values) or not isinstance(values[index], dict):
        raise LocalValidatorError("simulation_account_missing")
    return values[index]

def validate_simulated_token_deltas(*, before: dict[str, Any], simulated: dict[str, Any],
    mint: str, quote_mint: str, owner: str, leg: str, expected_input_raw: int,
    minimum_output_raw: int, max_slot_gap: int = 2) -> dict[str, int]:
    if leg not in {"buy", "sell"} or expected_input_raw <= 0 or minimum_output_raw <= 0:
        raise LocalValidatorError("simulation_intent_invalid")
    pre_slot = before.get("context", {}).get("slot")
    post_slot = simulated.get("context", {}).get("slot")
    if (isinstance(pre_slot, bool) or not isinstance(pre_slot, int) or pre_slot <= 0
            or isinstance(post_slot, bool) or not isinstance(post_slot, int)
            or isinstance(max_slot_gap, bool) or not isinstance(max_slot_gap, int)
            or max_slot_gap < 0 or post_slot < pre_slot or post_slot - pre_slot > max_slot_gap):
        raise LocalValidatorError("simulation_slot_stale")
    pre_token, token_decimals, pre_token_withheld = _token_account(_account_at(before, 0), mint=mint, owner=owner)
    pre_quote, quote_decimals, pre_quote_withheld = _token_account(_account_at(before, 1), mint=quote_mint, owner=owner)
    post_token, post_token_decimals, post_token_withheld = _token_account(_account_at(simulated, 0), mint=mint, owner=owner)
    post_quote, post_quote_decimals, post_quote_withheld = _token_account(_account_at(simulated, 1), mint=quote_mint, owner=owner)
    if token_decimals != post_token_decimals or quote_decimals != post_quote_decimals:
        raise LocalValidatorError("token_decimals_changed_during_simulation")
    token_withheld_delta = post_token_withheld - pre_token_withheld
    quote_withheld_delta = post_quote_withheld - pre_quote_withheld
    if token_withheld_delta < 0 or quote_withheld_delta < 0:
        raise LocalValidatorError("token_withheld_decreased_during_leg")
    # Deltas are measured on the transferable balance (the parsed
    # amount, which excludes withheld fees). On a BUY the transfer fee
    # is withheld inside the user's own token account, so its withheld
    # delta IS the leg's fee. On a SELL the fee is withheld inside the
    # pool/curve vault instead; the execution backend measures it on
    # that counterparty account.
    token_delta = post_token - pre_token
    quote_delta = post_quote - pre_quote
    input_debit, output_credit = (-quote_delta, token_delta) if leg == "buy" else (-token_delta, quote_delta)
    # BUY's expected_input_raw is a hard quote-budget ceiling: Pump/PumpSwap
    # buy instructions encode max quote input, while the program determines the
    # exact debit from live pool state. SELL remains exact-quantity to prevent
    # partial disposal or consuming tokens outside the reconciled BUY.
    if leg == "buy":
        if input_debit <= 0 or input_debit > expected_input_raw:
            raise LocalValidatorError("simulation_input_debit_exceeds_budget")
    elif input_debit != expected_input_raw:
        raise LocalValidatorError("simulation_input_debit_not_exact")
    if output_credit < minimum_output_raw or output_credit <= 0:
        raise LocalValidatorError("simulation_output_below_minimum")
    return {"input_amount_raw": input_debit, "output_amount_raw": output_credit,
        "token_decimals": token_decimals, "quote_decimals": quote_decimals,
        "transfer_fee_raw": token_withheld_delta if leg == "buy" else 0,
        "pre_slot": pre_slot, "simulation_slot": post_slot}

def validate_simulated_lamport_quote_deltas(*, before: dict[str, Any], simulated: dict[str, Any],
    mint: str, owner: str, leg: str, expected_input_raw: int, minimum_output_raw: int,
    network_fee_lamports: int, rent_in_execution_lamports: int = 0,
    max_slot_gap: int = 2) -> dict[str, int]:
    if leg not in {"buy", "sell"} or expected_input_raw <= 0 or minimum_output_raw <= 0:
        raise LocalValidatorError("simulation_intent_invalid")
    pre_slot = before.get("context", {}).get("slot")
    post_slot = simulated.get("context", {}).get("slot")
    if (isinstance(pre_slot, bool) or not isinstance(pre_slot, int) or pre_slot <= 0
            or isinstance(post_slot, bool) or not isinstance(post_slot, int)
            or isinstance(max_slot_gap, bool) or not isinstance(max_slot_gap, int)
            or max_slot_gap < 0 or post_slot < pre_slot or post_slot - pre_slot > max_slot_gap):
        raise LocalValidatorError("simulation_slot_stale")
    pre_token, token_decimals, pre_token_withheld = _token_account(_account_at(before, 0), mint=mint, owner=owner)
    post_token, post_decimals, post_token_withheld = _token_account(_account_at(simulated, 0), mint=mint, owner=owner)
    payer_before = _account_at(before, 1)
    payer_after = _account_at(simulated, 1)
    if payer_before.get("owner") != SYSTEM_PROGRAM_ID or payer_after.get("owner") != SYSTEM_PROGRAM_ID:
        raise LocalValidatorError("quote_payer_system_account_unverified")
    pre_lamports, post_lamports = payer_before.get("lamports"), payer_after.get("lamports")
    for value in (pre_lamports, post_lamports, network_fee_lamports, rent_in_execution_lamports):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise LocalValidatorError("quote_payer_lamport_delta_invalid")
    if token_decimals != post_decimals:
        raise LocalValidatorError("token_decimals_changed_during_simulation")
    token_withheld_delta = post_token_withheld - pre_token_withheld
    if token_withheld_delta < 0:
        raise LocalValidatorError("token_withheld_decreased_during_leg")
    token_delta = post_token - pre_token
    if leg == "buy":
        input_debit = pre_lamports - post_lamports - network_fee_lamports - rent_in_execution_lamports
        output_credit = token_delta
        if input_debit <= 0 or input_debit > expected_input_raw:
            raise LocalValidatorError("simulation_input_debit_exceeds_budget")
    else:
        input_debit = -token_delta
        output_credit = post_lamports - pre_lamports + network_fee_lamports
        if input_debit != expected_input_raw:
            raise LocalValidatorError("simulation_input_debit_not_exact")
    if output_credit < minimum_output_raw or output_credit <= 0:
        raise LocalValidatorError("simulation_output_below_minimum")
    return {"input_amount_raw": input_debit, "output_amount_raw": output_credit,
        "token_decimals": token_decimals, "quote_decimals": 9,
        "transfer_fee_raw": token_withheld_delta if leg == "buy" else 0,
        "pre_slot": pre_slot, "simulation_slot": post_slot}


async def _attest_transaction_lookup_tables(
    *, encoded_transaction: str, expected_signer: str, rpc_url: str,
    supplied: dict[str, list[str]] | None,
) -> dict[str, list[str]]:
    """Require dual-RPC plus exact loopback-byte attestation for every v0 ALT."""
    from solders.transaction import VersionedTransaction
    try:
        raw = base64.b64decode(encoded_transaction, validate=True)
        transaction = VersionedTransaction.from_bytes(raw)
        has_lookups = bool(list(getattr(transaction.message, "address_table_lookups", ()) or ()))
    except Exception:
        raise LocalValidatorError("transaction_decode_failed") from None
    if not has_lookups:
        if supplied:
            raise LocalValidatorError("unexpected_address_lookup_table_resolution")
        return {}
    from .localnet_jupiter_alt import resolve_and_attest_localnet_jupiter_alts
    verified, _evidence = await resolve_and_attest_localnet_jupiter_alts(
        encoded_transaction=encoded_transaction,
        expected_signer=expected_signer,
        localnet_rpc_url=rpc_url,
    )
    if supplied is not None and supplied != verified:
        raise LocalValidatorError("caller_lookup_table_mapping_differs_from_attested_state")
    return verified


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
        expected_input_raw: int, minimum_output_raw: int,
        resolved_lookup_tables: dict[str, list[str]] | None = None) -> dict[str, Any]:
        resolved_lookup_tables = await _attest_transaction_lookup_tables(
            encoded_transaction=encoded_transaction, expected_signer=expected_signer,
            rpc_url=self.rpc_url, supplied=resolved_lookup_tables,
        )
        raw, invoked, account_keys = _transaction_programs(
            encoded_transaction, expected_signer, resolved_lookup_tables=resolved_lookup_tables)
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


class LocalValidatorExecutionBackend(LocalValidatorSimulationBackend):
    """Stateful round-trip backend restricted to a local test validator.

    The caller must build a real program instruction transaction using this
    backend's disposable payer. This backend signs only in-memory test
    transactions, simulates with signature verification, submits only to
    loopback, waits for confirmation, then reconciles confirmed account state.
    It is deliberately not a production or Devnet signer.
    """
    def __init__(self, rpc_url: str, *, timeout_seconds: float = 10.0,
                 confirmation_polls: int = 20, poll_interval_seconds: float = 0.25,
                 journal_pool=None):
        from solders.keypair import Keypair
        super().__init__(rpc_url, timeout_seconds=timeout_seconds)
        if (isinstance(confirmation_polls, bool) or not isinstance(confirmation_polls, int)
                or not 1 <= confirmation_polls <= 120
                or poll_interval_seconds <= 0 or poll_interval_seconds > 2):
            raise LocalValidatorError("local_validator_confirmation_config_invalid")
        self._payer = Keypair()
        self.confirmation_polls = confirmation_polls
        self.poll_interval_seconds = poll_interval_seconds
        self.journal_pool = journal_pool

    async def _journal_transition(self, execution_id, expected_status, next_status, *,
            event_type, payload, signature=None, signed_hash=None, final_evidence=None,
            failure_code=None, slot=None):
        if self.journal_pool is None:
            return
        from .local_execution_journal import transition_execution, append_event
        async with self.journal_pool.acquire() as conn:
            async with conn.transaction():
                await transition_execution(conn, execution_id, expected_status, next_status,
                    signature=signature, signed_hash=signed_hash,
                    final_evidence=final_evidence, failure_code=failure_code)
                await append_event(conn, execution_id, event_type, "localnet", payload,
                    signature=signature, slot=slot)

    @property
    def payer(self):
        """Disposable in-memory keypair; never serialize or persist this value."""
        return self._payer

    @property
    def payer_pubkey(self) -> str:
        return str(self._payer.pubkey())

    async def execute(self, *, encoded_transaction: str, expected_program_ids: set[str],
        mint: str, quote_mint: str, token_account: str, quote_account: str,
        leg: str, expected_input_raw: int, minimum_output_raw: int,
        idempotency_key: str | None = None, decision_digest: str | None = None,
        strategy_input_envelope: str | None = None, rent_lamports: int = 0,
        additional_network_fees_lamports: int = 0, quote_mode: str = "token",
        rent_in_execution_lamports: int = 0, paper_account_id: str | None = None,
        route_state_accounts: list[str] | None = None,
        expected_transfer_fee: TransferFee | None = None,
        transfer_fee_counterparty_account: str | None = None,
        resolved_lookup_tables: dict[str, list[str]] | None = None) -> dict[str, Any]:
        import asyncio
        from uuid import NAMESPACE_URL, UUID, uuid5
        from solders.transaction import VersionedTransaction
        from solders.signature import Signature

        if self.journal_pool is None:
            raise LocalValidatorError("local_validator_journal_required")
        resolved_lookup_tables = await _attest_transaction_lookup_tables(
            encoded_transaction=encoded_transaction, expected_signer=self.payer_pubkey,
            rpc_url=self.rpc_url, supplied=resolved_lookup_tables,
        )
        raw, invoked, account_keys = _transaction_programs(
            encoded_transaction, self.payer_pubkey, resolved_lookup_tables=resolved_lookup_tables)
        if not expected_program_ids:
            raise LocalValidatorError("transaction_program_allowlist_empty")
        if token_account not in account_keys or quote_account not in account_keys:
            raise LocalValidatorError("token_accounts_not_in_transaction")
        normalized_route_accounts = _normalize_route_state_accounts(
            route_state_accounts, token_account=token_account, quote_account=quote_account,
        )
        allowed = set(expected_program_ids) | {COMPUTE_BUDGET_PROGRAM}
        if set(invoked) - allowed or not set(expected_program_ids).issubset(set(invoked)):
            raise LocalValidatorError("transaction_program_allowlist_mismatch")

        journal_execution_id = None
        if self.journal_pool is not None:
            if not isinstance(idempotency_key, str) or not 16 <= len(idempotency_key) <= 128:
                raise LocalValidatorError("local_validator_journal_idempotency_key_required")
            if not isinstance(paper_account_id, str):
                raise LocalValidatorError("local_validator_paper_account_id_required")
            try:
                if str(UUID(paper_account_id)) != paper_account_id.lower():
                    raise ValueError()
            except (ValueError, TypeError, AttributeError):
                raise LocalValidatorError("local_validator_paper_account_id_invalid") from None
            if not isinstance(strategy_input_envelope, str) or not 2 <= len(strategy_input_envelope) <= 28_000:
                raise LocalValidatorError("local_validator_strategy_input_envelope_required")
            if not strategy_input_envelope.lstrip().startswith("{") or not strategy_input_envelope.rstrip().endswith("}"):
                raise LocalValidatorError("local_validator_strategy_input_envelope_invalid")
            envelope_digest = hashlib.sha256(strategy_input_envelope.encode("utf-8")).hexdigest()
            if decision_digest != envelope_digest:
                raise LocalValidatorError("local_validator_strategy_input_digest_mismatch")
            try:
                paper_account_id = str(UUID(paper_account_id or ""))
            except (ValueError, TypeError, AttributeError):
                raise LocalValidatorError("local_validator_paper_account_id_required") from None
            for name, value in (("rent_lamports", rent_lamports),
                                ("additional_network_fees_lamports", additional_network_fees_lamports),
                                ("rent_in_execution_lamports", rent_in_execution_lamports)):
                if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > 0xFFFFFFFFFFFFFFFF:
                    raise LocalValidatorError(f"local_validator_{name}_invalid")
            if quote_mode not in {"token", "lamports"} or (quote_mode == "lamports" and quote_mint != WSOL_MINT):
                raise LocalValidatorError("local_validator_quote_mode_invalid")
            execution_id = uuid5(NAMESPACE_URL, f"pumppilot-localnet:{idempotency_key}")
            from .local_execution_journal import reserve_execution, append_event
            request = {
                "execution_id": str(execution_id), "idempotency_key": idempotency_key,
                "cluster": "localnet", "payer": self.payer_pubkey, "mint": mint,
                "quote_mint": quote_mint, "leg": leg,
                "input_amount_raw": str(expected_input_raw), "minimum_output_raw": str(minimum_output_raw),
                "unsigned_transaction_sha256": hashlib.sha256(raw).hexdigest(),
                "request_evidence": {"paper_account_id": paper_account_id, "decision_digest": decision_digest, "program_ids": sorted(expected_program_ids),
                    "strategy_input_envelope": strategy_input_envelope, "rent_lamports": rent_lamports,
                    "additional_network_fees_lamports": additional_network_fees_lamports,
                    "quote_mode": quote_mode, "rent_in_execution_lamports": rent_in_execution_lamports,
                    "route_state_accounts": normalized_route_accounts},
            }
            async with self.journal_pool.acquire() as conn:
                async with conn.transaction():
                    reservation = await reserve_execution(conn, request)
                    if reservation["status"] != "planned":
                        raise LocalValidatorError("local_validator_journal_recovery_required")
                    await append_event(conn, execution_id, "execution_reserved", "localnet",
                        {"unsigned_transaction_sha256": request["unsigned_transaction_sha256"]})
            journal_execution_id = execution_id

        addresses = [token_account, quote_account, *normalized_route_accounts]
        async with aiohttp.ClientSession(timeout=self.timeout) as session:
            genesis_hash = await self._rpc(session, "getGenesisHash", [])
            if not isinstance(genesis_hash, str) or not 32 <= len(genesis_hash) <= 64:
                raise LocalValidatorError("local_validator_genesis_hash_invalid")
            before = await self._rpc(session, "getMultipleAccounts",
                [addresses, {"encoding":"jsonParsed","commitment":"confirmed"}])
            # Verify account ownership and canonical ATAs before signing or submission.
            before_values = before.get("value") if isinstance(before, dict) else None
            if not isinstance(before_values, list) or len(before_values) != len(addresses):
                raise LocalValidatorError("local_validator_prestate_accounts_missing")
            _token_account(before_values[0], mint=mint, owner=self.payer_pubkey)
            base_token_program = before_values[0].get("owner", "")
            if base_token_program not in TOKEN_PROGRAM_IDS:
                raise LocalValidatorError("token_account_program_unverified")
            _assert_associated_token_account(token_account, mint=mint, owner=self.payer_pubkey, token_program=base_token_program)
            if quote_mode == "token":
                _token_account(before_values[1], mint=quote_mint, owner=self.payer_pubkey)
                legacy_token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
                if before_values[1].get("owner") != legacy_token_program:
                    # The quote leg stays classic SPL in this runner: WSOL
                    # is a classic mint, and a Token-2022 quote mint would
                    # need its own policy/fee wiring (batch 51 scope is
                    # the base mint). Fail closed, never guess.
                    raise LocalValidatorError("local_validator_quote_mint_token2022_not_supported")
                _assert_associated_token_account(quote_account, mint=quote_mint, owner=self.payer_pubkey, token_program=before_values[1].get("owner", ""))
            elif quote_account != self.payer_pubkey or before_values[1].get("owner") != SYSTEM_PROGRAM_ID:
                raise LocalValidatorError("local_validator_lamport_quote_payer_binding_invalid")
            # Batch 51: a SELL's transfer fee is withheld inside the
            # counterparty vault (pool base vault / curve ATA), so that
            # account must be inside the snapshotted route accounts and
            # parse as a token account of the base mint before signing.
            counterparty_index: int | None = None
            counterparty_owner: str | None = None
            counterparty_withheld_before = 0
            if transfer_fee_counterparty_account is not None:
                if transfer_fee_counterparty_account not in addresses:
                    raise LocalValidatorError("local_validator_transfer_fee_counterparty_not_snapshotted")
                counterparty_index = addresses.index(transfer_fee_counterparty_account)
                counterparty_owner, counterparty_withheld_before = _counterparty_withheld(
                    before_values[counterparty_index], mint=mint)
            elif leg == "sell" and expected_transfer_fee is not None:
                raise LocalValidatorError("local_validator_transfer_fee_counterparty_required")
            # Sign only after the unsigned message and both account identities pass.
            unsigned = VersionedTransaction.from_bytes(raw)
            signed = VersionedTransaction(unsigned.message, [self._payer])
            signed_raw = bytes(signed)
            if len(signed.signatures) != 1 or signed.signatures[0] == Signature.default():
                raise LocalValidatorError("ephemeral_local_signature_missing")
            if not all(signed.verify_with_results()):
                raise LocalValidatorError("ephemeral_local_signature_invalid")
            encoded_signed = base64.b64encode(signed_raw).decode("ascii")
            signature = str(signed.signatures[0])
            signed_hash = hashlib.sha256(signed_raw).hexdigest()
            if journal_execution_id is not None:
                await self._journal_transition(journal_execution_id, "planned", "signed",
                    event_type="transaction_signed", payload={"signed_transaction_sha256": signed_hash},
                    signature=signature, signed_hash=signed_hash)
            sim = await self._rpc(session, "simulateTransaction", [
                encoded_signed, {"encoding":"base64","commitment":"confirmed",
                    "sigVerify":True,"replaceRecentBlockhash":False,
                    "accounts":{"encoding":"jsonParsed","addresses":addresses}},
            ])
            sim_value = sim.get("value", {}) if isinstance(sim, dict) else {}
            if sim_value.get("err") is not None:
                raise LocalValidatorError("local_validator_signed_simulation_failed")
            simulation_completed_monotonic = time.monotonic()
            simulated_accounts = sim_value.get("accounts")
            if not isinstance(simulated_accounts, list) or len(simulated_accounts) != len(addresses):
                raise LocalValidatorError("local_validator_simulation_accounts_missing")
            simulated_state = {"context": sim.get("context"), "value": simulated_accounts}
            simulation_fee = _simulation_fee(sim_value)
            if quote_mode == "token":
                simulation_deltas = validate_simulated_token_deltas(
                    before=before, simulated=simulated_state,
                    mint=mint, quote_mint=quote_mint, owner=self.payer_pubkey, leg=leg,
                    expected_input_raw=expected_input_raw, minimum_output_raw=minimum_output_raw)
            else:
                simulation_deltas = validate_simulated_lamport_quote_deltas(
                    before=before, simulated=simulated_state, mint=mint, owner=self.payer_pubkey,
                    leg=leg, expected_input_raw=expected_input_raw, minimum_output_raw=minimum_output_raw,
                    network_fee_lamports=simulation_fee, rent_in_execution_lamports=rent_in_execution_lamports)
            if journal_execution_id is not None:
                await self._journal_transition(journal_execution_id, "signed", "simulated",
                    event_type="simulation_passed",
                    payload={"input_amount_raw": simulation_deltas["input_amount_raw"],
                        "output_amount_raw": simulation_deltas["output_amount_raw"],
                        "simulation_slot": simulation_deltas["simulation_slot"]},
                    signature=signature, slot=simulation_deltas["simulation_slot"])
                await self._journal_transition(journal_execution_id, "simulated", "broadcast_attempted",
                    event_type="broadcast_attempted", payload={"signed_transaction_sha256": signed_hash},
                    signature=signature)
            # A simulation is a preflight only. It never counts as a fill.
            sent = await self._rpc(session, "sendTransaction", [
                encoded_signed, {"encoding":"base64","skipPreflight":False,
                    "preflightCommitment":"confirmed","maxRetries":0},
            ])
            if not isinstance(sent, str) or sent != signature:
                raise LocalValidatorError("local_validator_signature_mismatch")
            if journal_execution_id is not None:
                await self._journal_transition(journal_execution_id, "broadcast_attempted", "broadcast",
                    event_type="broadcast_accepted", payload={"rpc_accepted": True}, signature=signature)
            confirmed = False
            for _ in range(self.confirmation_polls):
                status_result = await self._rpc(session, "getSignatureStatuses",
                    [[sent], {"searchTransactionHistory":True}])
                statuses = status_result.get("value") if isinstance(status_result, dict) else None
                status = statuses[0] if isinstance(statuses, list) and statuses else None
                if isinstance(status, dict):
                    if status.get("err") is not None:
                        if journal_execution_id is not None:
                            await self._journal_transition(journal_execution_id, "broadcast", "failed",
                                event_type="execution_failed", payload={"reason":"onchain_transaction_error"},
                                signature=signature, failure_code="onchain_transaction_error")
                        raise LocalValidatorError("local_validator_transaction_failed")
                    if status.get("confirmationStatus") == "finalized":
                        confirmed = True
                        break
                await asyncio.sleep(self.poll_interval_seconds)
            if not confirmed:
                if journal_execution_id is not None:
                    await self._journal_transition(journal_execution_id, "broadcast", "unknown",
                        event_type="recovery_observed", payload={"reason":"confirmation_timeout"},
                        signature=signature, failure_code="confirmation_timeout")
                raise LocalValidatorError("local_validator_confirmation_timeout")
            tx_result = await self._rpc(session, "getTransaction", [
                sent, {"encoding":"jsonParsed","commitment":"finalized",
                    "maxSupportedTransactionVersion":0},
            ])
            if not isinstance(tx_result, dict) or not isinstance(tx_result.get("meta"), dict):
                raise LocalValidatorError("local_validator_transaction_metadata_missing")
            meta = tx_result["meta"]
            if meta.get("err") is not None:
                if journal_execution_id is not None:
                    await self._journal_transition(journal_execution_id, "broadcast", "failed",
                        event_type="execution_failed", payload={"reason":"finalized_transaction_error"},
                        signature=signature, failure_code="finalized_transaction_error")
                raise LocalValidatorError("local_validator_transaction_failed")
            tx_slot_for_journal = tx_result.get("slot")
            if journal_execution_id is not None:
                await self._journal_transition(journal_execution_id, "broadcast", "finalized",
                    event_type="provider_finalized", payload={"finalized": True},
                    signature=signature, slot=tx_slot_for_journal)
            after = await self._rpc(session, "getMultipleAccounts",
                [addresses, {"encoding":"jsonParsed","commitment":"finalized"}])

        before_slot = before.get("context", {}).get("slot")
        after_slot = after.get("context", {}).get("slot")
        tx_slot = tx_result.get("slot")
        if (isinstance(before_slot, bool) or not isinstance(before_slot, int)
                or isinstance(after_slot, bool) or not isinstance(after_slot, int)
                or isinstance(tx_slot, bool) or not isinstance(tx_slot, int)
                or tx_slot < before_slot or after_slot < tx_slot or after_slot - tx_slot > 32):
            raise LocalValidatorError("local_validator_reconciliation_slot_invalid")
        if quote_mode == "token":
            deltas = validate_simulated_token_deltas(
                before=before, simulated=after, mint=mint, quote_mint=quote_mint,
                owner=self.payer_pubkey, leg=leg, expected_input_raw=expected_input_raw,
                minimum_output_raw=minimum_output_raw, max_slot_gap=32)
        else:
            deltas = validate_simulated_lamport_quote_deltas(
                before=before, simulated=after, mint=mint, owner=self.payer_pubkey,
                leg=leg, expected_input_raw=expected_input_raw, minimum_output_raw=minimum_output_raw,
                network_fee_lamports=meta.get("fee"), rent_in_execution_lamports=rent_in_execution_lamports,
                max_slot_gap=32)
        before_values = before.get("value", [])
        after_values = after.get("value", [])
        network_fee = meta.get("fee")
        # Batch 51: reconcile the measured transfer fee against the mint's
        # own schedule (selected by the caller for the local validator's
        # epoch). BUY: the fee is the withheld delta inside the user's
        # token account and the gross moved amount is net output + fee.
        # SELL: the fee is the withheld delta inside the counterparty
        # vault and the gross moved amount is the exact input debit.
        # Any mismatch means the cloned mint state is not the state the
        # policy was evaluated on: fail closed, seal nothing.
        if leg == "buy":
            measured_transfer_fee = int(deltas.get("transfer_fee_raw", 0))
            gross_moved_raw = int(deltas["output_amount_raw"]) + measured_transfer_fee
        elif counterparty_index is not None:
            after_owner, counterparty_withheld_after = _counterparty_withheld(
                after_values[counterparty_index], mint=mint)
            if after_owner != counterparty_owner:
                raise LocalValidatorError("local_validator_counterparty_owner_changed")
            measured_transfer_fee = counterparty_withheld_after - counterparty_withheld_before
            if measured_transfer_fee < 0:
                raise LocalValidatorError("local_validator_counterparty_withheld_decreased")
            gross_moved_raw = int(deltas["input_amount_raw"])
        else:
            measured_transfer_fee = 0
            gross_moved_raw = int(deltas["input_amount_raw"])
        try:
            expected_fee_raw = (
                calculate_transfer_fee(gross_moved_raw, expected_transfer_fee)
                if expected_transfer_fee is not None else 0
            )
        except Exception:
            raise LocalValidatorError("local_validator_transfer_fee_schedule_invalid") from None
        if measured_transfer_fee != expected_fee_raw:
            raise LocalValidatorError("local_validator_transfer_fee_reconciliation_mismatch")
        if isinstance(network_fee, bool) or not isinstance(network_fee, int) or network_fee < 0:
            raise LocalValidatorError("local_validator_network_fee_missing")
        # The age is measured from the successful preflight simulation, not
        # from transaction setup or wallet funding. The finalized account-state
        # observation is separately bound to its own slot below.
        quote_age_ms = int((time.monotonic() - simulation_completed_monotonic) * 1000)
        if quote_age_ms > 3_000:
            raise LocalValidatorError("local_validator_preflight_evidence_stale")
        final_evidence = {**deltas, "origin": "local_validator_confirmed_execution",
            "cluster": "localnet", "payer": self.payer_pubkey,
            "mint": mint, "quote_mint": quote_mint, "leg": leg,
            "slot": after_slot, "transaction_slot": tx_slot,
            "simulation_slot": simulation_deltas["simulation_slot"],
            "network_fee_lamports": network_fee + additional_network_fees_lamports,
            "priority_fees_lamports": 0, "rent_lamports": rent_lamports,
            "jito_tip_lamports": 0, "protocol_fees_lamports": 0,
            "creator_fees_lamports": 0, "lp_fees_lamports": 0, "block0_fees_lamports": 0,
            "transfer_fee_raw": measured_transfer_fee, "quote_age_ms": quote_age_ms, "max_quote_age_ms": 3_000,
            "base_token_program": base_token_program,
            "quote_mode": quote_mode, "rent_in_execution_lamports": rent_in_execution_lamports,
            "transaction_signature": signature,
            "transaction_digest": hashlib.sha256(signed_raw).hexdigest(),
            "genesis_hash": genesis_hash,
            "state_account_count": len(addresses),
            "state_account_addresses_sha256": hashlib.sha256(
                json.dumps(addresses, separators=(",", ":"), ensure_ascii=True).encode("ascii")
            ).hexdigest(),
            "state_scope": "user_and_route_message_accounts",
            "pre_state_digest": _account_state_digest(before_values, addresses),
            "post_state_digest": _account_state_digest(after_values, addresses),
            "transaction_built": True, "simulation_succeeded": True,
            "blockhash_valid": True, "exact_account_delta_verified": True,
            "token_program_verified": True}
        if journal_execution_id is not None:
            await self._journal_transition(journal_execution_id, "finalized", "reconciled",
                event_type="account_deltas_reconciled", payload=final_evidence,
                signature=signature, final_evidence=final_evidence, slot=tx_slot)
        return {**deltas, "origin":"local_validator_confirmed_execution",
            "transaction_signature":sent,
            "transaction_digest":hashlib.sha256(signed_raw).hexdigest(),
            "pre_state_digest":final_evidence["pre_state_digest"],
            "post_state_digest":final_evidence["post_state_digest"],
            "simulation_slot":simulation_deltas["simulation_slot"],
            "slot":tx_slot, "genesis_hash":genesis_hash,
            "state_account_count":final_evidence["state_account_count"],
            "state_account_addresses_sha256":final_evidence["state_account_addresses_sha256"],
            "network_fee_lamports":meta.get("fee"),
            "transfer_fee_raw": measured_transfer_fee,
            "base_token_program": base_token_program,
            "network_fees_lamports":final_evidence["network_fee_lamports"],
            "priority_fees_lamports":final_evidence["priority_fees_lamports"],
            "rent_lamports":final_evidence["rent_lamports"],
            "jito_tip_lamports":final_evidence["jito_tip_lamports"],
            "simulation_only":False, "signed":True, "broadcast":True,
            "cluster":"localnet", "payer":self.payer_pubkey,
            "journal_execution_id":str(journal_execution_id), "journal_status":"reconciled"}
