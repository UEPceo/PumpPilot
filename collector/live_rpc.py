        raise LiveExecutionError("live_finalized_attempt_provider_disagreement")
    return {
        **result_a, "dual_rpc_reconciled": True,
        "provider_count": 2, "provider_agreement": True,
    }



def reconcile_rent_account_history(
    attempts: list[dict[str, Any]],
    *,
    history_complete: bool = False,
) -> dict[str, Any]:
    """Aggregate rent lifecycle events by public account address across finalized attempts.

    The caller must attest that the supplied sequence covers each account from
    its creation through its latest observed close. Each attempt must already
    have been reconciled against two independent finalized RPC providers.
    Account indexes are deliberately ignored across transactions.
    """
    if history_complete is not True:
        raise LiveExecutionError("live_rent_history_coverage_unproven")
    if not isinstance(attempts, list) or not attempts:
        raise LiveExecutionError("live_rent_history_attempts_missing")

    # A replay of an identical finalized signature is idempotent. Conflicting
    # copies of the same signature indicate corrupt or mixed evidence.
    unique: dict[str, dict[str, Any]] = {}
    for attempt in attempts:
        if not isinstance(attempt, dict):
            raise LiveExecutionError("live_rent_history_attempt_invalid")
        signature = attempt.get("signature")
        slot = attempt.get("finalized_slot", attempt.get("slot"))
        if (not isinstance(signature, str) or not signature
                or isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0):
            raise LiveExecutionError("live_rent_history_binding_invalid")
        if attempt.get("dual_rpc_reconciled") is not True:
            raise LiveExecutionError("live_rent_history_dual_rpc_required")
        if attempt.get("rent_evidence_complete") is not True:
            raise LiveExecutionError("live_rent_history_rent_evidence_incomplete")
        status = attempt.get("attempt_status", attempt.get("status"))
        if status not in ("confirmed_success", "confirmed_failure"):
            raise LiveExecutionError("live_rent_history_finalized_status_invalid")
        deposits = attempt.get("rent_deposit_accounts")
        refunds = attempt.get("rent_refund_accounts")
        if not isinstance(deposits, list) or not isinstance(refunds, list):
            raise LiveExecutionError("live_rent_history_account_events_missing")
        if status == "confirmed_failure" and (deposits or refunds):
            raise LiveExecutionError("live_rent_history_failed_attempt_has_rent_events")
        normalized = {
            "signature": signature, "slot": slot, "status": status,
            "deposits": deposits, "refunds": refunds,
        }
        previous = unique.get(signature)
        if previous is not None and previous != normalized:
            raise LiveExecutionError("live_rent_history_duplicate_signature_conflict")
        unique[signature] = normalized

    events_by_account: dict[str, list[dict[str, Any]]] = {}
    for record in unique.values():
        slot, signature = record["slot"], record["signature"]
        deposits_by_address: dict[str, dict[str, Any]] = {}
        refunds_by_address: dict[str, dict[str, Any]] = {}
        for kind, entries in (("deposit", record["deposits"]), ("refund", record["refunds"])):
            seen_in_attempt: set[str] = set()
            for item in entries:
                if not isinstance(item, dict):
                    raise LiveExecutionError("live_rent_history_account_event_invalid")
                address, amount = item.get("account"), item.get("lamports")
                account_index = item.get("account_index")
                if (not isinstance(address, str) or not address
                        or isinstance(amount, bool) or not isinstance(amount, int) or amount <= 0
                        or isinstance(account_index, bool)
                        or not isinstance(account_index, int) or account_index < 0):
                    raise LiveExecutionError("live_rent_history_account_event_invalid")
                try:
                    from solders.pubkey import Pubkey
                    Pubkey.from_string(address)
                except Exception:
                    raise LiveExecutionError("live_rent_history_account_address_invalid") from None
                if address in seen_in_attempt:
                    raise LiveExecutionError("live_rent_history_duplicate_account_event")
                seen_in_attempt.add(address)
                same_kind = deposits_by_address if kind == "deposit" else refunds_by_address
                same_kind[address] = item
                events_by_account.setdefault(address, []).append({
                    "slot": slot, "signature": signature, "kind": kind,
                    "lamports": amount, "account_index": account_index,
                })
        for address in deposits_by_address.keys() & refunds_by_address.keys():
            if deposits_by_address[address]["account_index"] != refunds_by_address[address]["account_index"]:
                raise LiveExecutionError("live_rent_history_same_transaction_account_index_disagreement")
            if deposits_by_address[address]["lamports"] != refunds_by_address[address]["lamports"]:
                raise LiveExecutionError("live_rent_history_same_transaction_amount_mismatch")

    account_results: list[dict[str, Any]] = []
    total_deposits = total_refunds = total_locked = 0
    for address, events in sorted(events_by_account.items()):
        # Transaction indexes are not comparable across signatures. If the
        # same address changes in multiple transactions at one slot, ordering
        # cannot be proven from getTransaction metadata alone.
        by_slot: dict[int, set[str]] = {}
        for event in events:
            by_slot.setdefault(event["slot"], set()).add(event["signature"])
        if any(len(signatures) > 1 for signatures in by_slot.values()):
            raise LiveExecutionError("live_rent_history_same_slot_order_ambiguous")
        events.sort(key=lambda event: (
            event["slot"], 0 if event["kind"] == "deposit" else 1,
        ))
        locked: int | None = None
        account_deposits = account_refunds = 0
        for event in events:
            amount = event["lamports"]
            if event["kind"] == "deposit":
                if locked is not None:
                    raise LiveExecutionError("live_rent_history_duplicate_open_deposit")
                locked = amount
                account_deposits += amount
            else:
                if locked is None:
                    raise LiveExecutionError("live_rent_history_refund_without_deposit")
                if amount != locked:
                    raise LiveExecutionError("live_rent_history_refund_amount_mismatch")
                locked = None
                account_refunds += amount
        account_locked = locked or 0
        total_deposits += account_deposits
        total_refunds += account_refunds
        total_locked += account_locked
        account_results.append({
            "account": address,
            "rent_deposit_lamports": account_deposits,
            "rent_refund_lamports": account_refunds,
            "rent_still_locked_lamports": account_locked,
            "lifecycle_complete": True,
        })

    return {
        "rent_history_complete": True,
        "rent_history_source": "dual_rpc_finalized_attempts_by_public_account_address",
        "attempt_count": len(unique),
        "rent_deposit_lamports": total_deposits,
        "rent_refund_lamports": total_refunds,
        "rent_still_locked_lamports": total_locked,
        "rent_accounts": account_results,
        "duplicate_replay_count": len(attempts) - len(unique),
    }

def reconcile_finalized_swap(
    transaction: dict[str, Any],
    *,
    expected_signature: str,
    expected_wallet: str,
    input_mint: str,
    output_mint: str,
    input_amount_raw: int | str,
    minimum_output_raw: int | str,
) -> dict[str, Any]:
    """Reconcile the finalized transaction metadata against exact raw input/minimum output."""
    meta = transaction.get("meta") if isinstance(transaction, dict) else None
    tx = transaction.get("transaction") if isinstance(transaction, dict) else None
    if not isinstance(meta, dict) or not isinstance(tx, dict) or meta.get("err") is not None:
        raise LiveExecutionError("live_finalized_transaction_metadata_invalid")
    message = tx.get("message") or {}
    account_keys = message.get("accountKeys")
    signatures = tx.get("signatures")
    if not isinstance(account_keys, list) or not account_keys:
        raise LiveExecutionError("live_finalized_account_keys_missing")
    payer = account_keys[0].get("pubkey") if isinstance(account_keys[0], dict) else account_keys[0]
    if payer != expected_wallet or not isinstance(signatures, list) or not signatures or signatures[0] != expected_signature:
        raise LiveExecutionError("live_finalized_signature_binding_mismatch")
    fee = meta.get("fee")
    pre_lamports = meta.get("preBalances")
    post_lamports = meta.get("postBalances")
    if isinstance(fee, bool) or not isinstance(fee, int) or fee <= 0:
        raise LiveExecutionError("live_network_fee_missing")
    if not isinstance(pre_lamports, list) or not isinstance(post_lamports, list) or not pre_lamports or len(pre_lamports) != len(post_lamports):
        raise LiveExecutionError("live_lamport_balances_missing")
    if any(isinstance(x, bool) or not isinstance(x, int) or x < 0 for x in pre_lamports + post_lamports):
        raise LiveExecutionError("live_lamport_balance_invalid")
    native_delta = post_lamports[0] - pre_lamports[0]
    pre_tokens = meta.get("preTokenBalances") or []
    post_tokens = meta.get("postTokenBalances") or []
    input_before = _token_amount_for_owner_mint(pre_tokens, expected_wallet, input_mint)
    input_after = _token_amount_for_owner_mint(post_tokens, expected_wallet, input_mint)
    output_before = _token_amount_for_owner_mint(pre_tokens, expected_wallet, output_mint)
    output_after = _token_amount_for_owner_mint(post_tokens, expected_wallet, output_mint)
    expected_input = int(input_amount_raw)
    minimum_output = int(minimum_output_raw)

    if input_mint == WSOL_MINT:
        if output_after - output_before < minimum_output:
            raise LiveExecutionError("live_output_token_delta_below_minimum")
        token_input_delta = input_before - input_after
        if token_input_delta != expected_input and -native_delta < expected_input + fee:
            raise LiveExecutionError("live_input_and_fee_delta_mismatch")