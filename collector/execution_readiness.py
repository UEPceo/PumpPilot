"""Strict gate for net, simulated Solana swap evidence.

This module does not simulate or execute transactions. It validates evidence produced
by a transaction simulator and independent RPC observers. Missing, stale, conflicting,
or internally inconsistent evidence always keeps execution_ready false.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Any

MAINNET_GENESIS_HASH = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2"


class ExecutionEvidenceError(ValueError):
    pass


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_FEE_COMPONENTS = (
    "protocol_fee_lamports",
    "creator_fee_lamports",
    "lp_fee_lamports",
    "block0_fee_lamports",
    "network_fee_lamports",
    "priority_fee_lamports",
    "rent_lamports",
    "jito_tip_lamports",
    "token_transfer_fee_raw",
)


@dataclass(frozen=True)
class ExecutionReadiness:
    fee_schedule_complete: bool
    execution_ready: bool
    reasons: tuple[str, ...]
    buy_all_in_fees_lamports: int | None
    sell_all_in_fees_lamports: int | None


def _integer(value: Any, name: str, *, allow_negative: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ExecutionEvidenceError(f"{name}_invalid")
    if not allow_negative and value < 0:
        raise ExecutionEvidenceError(f"{name}_invalid")
    return value


def _timestamp(value: Any, name: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise ExecutionEvidenceError(f"{name}_invalid") from None
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ExecutionEvidenceError(f"{name}_invalid")
    return value.astimezone(timezone.utc)


def _check_fresh(value: Any, now: datetime, max_age_ms: int, name: str) -> None:
    observed = _timestamp(value, name)
    age_ms = (now - observed).total_seconds() * 1000
    if age_ms < -250 or age_ms > max_age_ms:
        raise ExecutionEvidenceError(f"{name}_stale")


def _check_provider_ids(value: Any, expected: set[str], name: str) -> None:
    if (not isinstance(value, list) or len(value) != 2
            or any(not isinstance(item, str) or not item for item in value)
            or len(set(value)) != 2 or set(value) != expected):
        raise ExecutionEvidenceError(f"{name}_provider_identity_mismatch")


def _check_mainnet_provider_context(evidence: dict[str, Any]) -> set[str]:
    if (evidence.get("cluster") != "mainnet-beta"
            or evidence.get("genesis_hash") != MAINNET_GENESIS_HASH):
        raise ExecutionEvidenceError("mainnet_cluster_identity_missing_or_mismatch")
    providers = evidence.get("providers")
    if not isinstance(providers, list) or len(providers) != 2:
        raise ExecutionEvidenceError("mainnet_dual_provider_context_missing")
    provider_ids: set[str] = set()
    for provider in providers:
        if not isinstance(provider, dict):
            raise ExecutionEvidenceError("mainnet_provider_context_invalid")
        provider_id = provider.get("provider_id")
        if (not isinstance(provider_id, str) or not provider_id.strip()
                or provider_id in provider_ids):
            raise ExecutionEvidenceError("mainnet_provider_identity_not_independent")
        provider_ids.add(provider_id)
        if (provider.get("genesis_hash") != MAINNET_GENESIS_HASH
                or provider.get("transport") != "https"):
            raise ExecutionEvidenceError("mainnet_provider_cluster_or_transport_mismatch")
    return provider_ids


def _check_fee_schedule(schedule: Any, now: datetime, max_age_ms: int, expected_provider_ids: set[str]) -> None:
    if not isinstance(schedule, dict) or schedule.get("complete") is not True:
        raise ExecutionEvidenceError("fee_schedule_incomplete")
    digest = schedule.get("account_digest")
    if not isinstance(digest, str) or not _SHA256.fullmatch(digest):
        raise ExecutionEvidenceError("fee_schedule_digest_invalid")
    source_slot = _integer(schedule.get("source_slot"), "fee_schedule_source_slot")
    observed_slot = _integer(schedule.get("observed_slot"), "fee_schedule_observed_slot")
    max_slot_age = _integer(schedule.get("max_slot_age"), "fee_schedule_max_slot_age")
    if source_slot <= 0 or observed_slot < source_slot or observed_slot - source_slot > max_slot_age:
        raise ExecutionEvidenceError("fee_schedule_slot_stale")
    if schedule.get("provider_count") != 2 or schedule.get("provider_agreement") is not True:
        raise ExecutionEvidenceError("fee_schedule_dual_rpc_quorum_missing")
    _check_provider_ids(schedule.get("provider_ids"), expected_provider_ids, "fee_schedule")
    provider_slots = schedule.get("provider_slots")
    if not isinstance(provider_slots, list) or len(provider_slots) != 2:
        raise ExecutionEvidenceError("fee_schedule_provider_slots_missing")
    slot_a = _integer(provider_slots[0], "fee_schedule_provider_slot_a")
    slot_b = _integer(provider_slots[1], "fee_schedule_provider_slot_b")
    if min(slot_a, slot_b) <= 0 or abs(slot_a - slot_b) > 2:
        raise ExecutionEvidenceError("fee_schedule_provider_slot_disagreement")
    if source_slot not in provider_slots or observed_slot not in provider_slots:
        raise ExecutionEvidenceError("fee_schedule_slot_provenance_mismatch")
    if schedule.get("token_program") not in ("spl_token", "token_2022"):
        raise ExecutionEvidenceError("fee_schedule_token_program_unknown")
    if schedule.get("token_program") == "token_2022":
        epoch = _integer(schedule.get("token_fee_epoch"), "token_fee_epoch")
        if epoch < 0:
            raise ExecutionEvidenceError("token_fee_epoch_invalid")
        transfer_digest = schedule.get("transfer_fee_config_digest")
        if not isinstance(transfer_digest, str) or not _SHA256.fullmatch(transfer_digest):
            raise ExecutionEvidenceError("token_2022_transfer_fee_config_missing")
        transfer_bps = _integer(schedule.get("transfer_fee_basis_points"), "token_2022_transfer_fee_bps")
        transfer_max = _integer(schedule.get("transfer_fee_max_raw"), "token_2022_transfer_fee_max")
        if transfer_bps > 10_000 or (transfer_bps > 0 and transfer_max <= 0):
            raise ExecutionEvidenceError("token_2022_transfer_fee_schedule_invalid")
    elif schedule.get("token_fee_epoch") is not None:
        raise ExecutionEvidenceError("spl_token_fee_epoch_unexpected")
    elif schedule.get("transfer_fee_basis_points", 0) != 0 or schedule.get("transfer_fee_max_raw", 0) != 0:
        raise ExecutionEvidenceError("spl_token_transfer_fee_schedule_unexpected")
    _check_fresh(schedule.get("observed_at"), now, max_age_ms, "fee_schedule")
    for field in ("protocol_fee_bps", "creator_fee_bps", "lp_fee_bps", "block0_fee_bps"):
        rate = _integer(schedule.get(field), f"fee_{field}")
        if rate > 10_000:
            raise ExecutionEvidenceError(f"fee_{field}_out_of_range")


def _check_blockhash(blockhash: Any, now: datetime, max_age_ms: int, direction: str, expected_provider_ids: set[str]) -> None:
    if not isinstance(blockhash, dict) or blockhash.get("checked") is not True:
        raise ExecutionEvidenceError(f"{direction}_blockhash_not_checked")
    if blockhash.get("provider_count") != 2 or blockhash.get("provider_agreement") is not True:
        raise ExecutionEvidenceError(f"{direction}_blockhash_rpc_quorum_missing")
    _check_provider_ids(blockhash.get("provider_ids"), expected_provider_ids, f"{direction}_blockhash")
    heights = blockhash.get("provider_block_heights")
    if not isinstance(heights, list) or len(heights) != 2:
        raise ExecutionEvidenceError(f"{direction}_blockhash_provider_heights_missing")
    height_a = _integer(heights[0], f"{direction}_blockhash_height_a")
    height_b = _integer(heights[1], f"{direction}_blockhash_height_b")
    last_valid = _integer(blockhash.get("last_valid_block_height"), f"{direction}_last_valid_block_height")
    remaining = _integer(blockhash.get("remaining_blocks"), f"{direction}_blockhash_remaining")
    minimum = _integer(blockhash.get("minimum_remaining_blocks"), f"{direction}_blockhash_minimum")
    if min(height_a, height_b, last_valid, minimum) <= 0 or abs(height_a - height_b) > 2:
        raise ExecutionEvidenceError(f"{direction}_blockhash_height_invalid")
    if remaining != last_valid - max(height_a, height_b) or remaining < minimum:
        raise ExecutionEvidenceError(f"{direction}_blockhash_expired_or_unsafe")
    _check_fresh(blockhash.get("observed_at"), now, max_age_ms, f"{direction}_blockhash")


def _check_ata(ata: Any, now: datetime, max_age_ms: int, *, expected_owner: str,
               expected_mint: str, expected_token_program: str) -> int:
    if not isinstance(ata, dict) or ata.get("state") not in ("existing", "create"):
        raise ExecutionEvidenceError("ata_state_unverified")
    if ata.get("account_state_verified") is not True:
        raise ExecutionEvidenceError("ata_account_state_unverified")
    rent = _integer(ata.get("rent_lamports"), "ata_rent_lamports")
    if ata["state"] == "existing" and rent != 0:
        raise ExecutionEvidenceError("existing_ata_must_have_zero_rent")
    if ata["state"] == "create" and rent <= 0:
        raise ExecutionEvidenceError("new_ata_rent_missing")
    _check_fresh(ata.get("observed_at"), now, max_age_ms, "ata")
    if not isinstance(ata.get("owner"), str) or not ata["owner"]:
        raise ExecutionEvidenceError("ata_owner_missing")
    if not isinstance(ata.get("mint"), str) or not ata["mint"]:
        raise ExecutionEvidenceError("ata_mint_missing")
    if not isinstance(ata.get("address"), str) or not ata["address"]:
        raise ExecutionEvidenceError("ata_address_missing")
    if ata.get("token_program") != expected_token_program:
        raise ExecutionEvidenceError("ata_token_program_mismatch")
    try:
        from solders.pubkey import Pubkey
        token_program_id = {
            "spl_token": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
            "token_2022": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
        }[expected_token_program]
        associated_program = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")
        expected_ata, _bump = Pubkey.find_program_address(
            [bytes(Pubkey.from_string(expected_owner)), bytes(Pubkey.from_string(token_program_id)),
             bytes(Pubkey.from_string(expected_mint))],
            associated_program,
        )
        if str(expected_ata) != ata["address"]:
            raise ExecutionEvidenceError("ata_canonical_address_mismatch")
    except ExecutionEvidenceError:
        raise
    except Exception:
        raise ExecutionEvidenceError("ata_derivation_failed") from None
    return rent


def _check_tip_policy(policy: Any, simulated_tip: int) -> None:
    if not isinstance(policy, dict):
        raise ExecutionEvidenceError("jito_tip_policy_missing")
    mode = policy.get("mode")
    if mode == "none":
        if policy.get("explicit") is not True or simulated_tip != 0:
            raise ExecutionEvidenceError("jito_zero_tip_not_explicit")
    elif mode == "bundle":
        if policy.get("explicit") is not True:
            raise ExecutionEvidenceError("jito_bundle_policy_not_explicit")
        bundle_hash = policy.get("bundle_sha256")
        if not isinstance(bundle_hash, str) or not _SHA256.fullmatch(bundle_hash):
            raise ExecutionEvidenceError("jito_bundle_hash_invalid")
        if simulated_tip <= 0:
            raise ExecutionEvidenceError("jito_bundle_tip_missing")
    else:
        raise ExecutionEvidenceError("jito_tip_policy_unknown")


def _check_leg(
    leg: Any, *, direction: str, now: datetime, max_age_ms: int,
    expected_mint: str, expected_owner: str, expected_provider_ids: set[str],
) -> tuple[int, int]:
    if not isinstance(leg, dict):
        raise ExecutionEvidenceError(f"{direction}_leg_missing")
    if leg.get("mint") != expected_mint or leg.get("owner") != expected_owner:
        raise ExecutionEvidenceError(f"{direction}_identity_mismatch")
    if leg.get("route_bound") is not True:
        raise ExecutionEvidenceError(f"{direction}_route_not_bound")
    route_hash = leg.get("route_fingerprint_sha256")
    if not isinstance(route_hash, str) or not _SHA256.fullmatch(route_hash):
        raise ExecutionEvidenceError(f"{direction}_route_fingerprint_invalid")
    tx_hash = leg.get("transaction_sha256")
    if not isinstance(tx_hash, str) or not _SHA256.fullmatch(tx_hash):
        raise ExecutionEvidenceError(f"{direction}_transaction_hash_invalid")
    _check_fresh(leg.get("observed_at"), now, max_age_ms, f"{direction}_quote")
    _check_blockhash(leg.get("blockhash"), now, max_age_ms, direction, expected_provider_ids)
    _check_fee_schedule(leg.get("fee_schedule"), now, max_age_ms, expected_provider_ids)
    ata_rent = _check_ata(
        leg.get("ata"), now, max_age_ms, expected_owner=expected_owner,
        expected_mint=expected_mint, expected_token_program=leg["fee_schedule"]["token_program"],
    )
    if leg["ata"].get("owner") != expected_owner or leg["ata"].get("mint") != expected_mint:
        raise ExecutionEvidenceError(f"{direction}_ata_identity_mismatch")

    simulation = leg.get("simulation")
    if not isinstance(simulation, dict) or simulation.get("status") != "success":
        raise ExecutionEvidenceError(f"{direction}_simulation_missing")
    if simulation.get("err") is not None:
        raise ExecutionEvidenceError(f"{direction}_simulation_failed")
    if simulation.get("transaction_sha256") != tx_hash:
        raise ExecutionEvidenceError(f"{direction}_simulation_transaction_mismatch")
    if simulation.get("route_fingerprint_sha256") != route_hash:
        raise ExecutionEvidenceError(f"{direction}_simulation_route_mismatch")
    if simulation.get("provider_count") != 2 or simulation.get("provider_agreement") is not True:
        raise ExecutionEvidenceError(f"{direction}_simulation_quorum_missing")
    _check_provider_ids(simulation.get("provider_ids"), expected_provider_ids, f"{direction}_simulation")
    slots = simulation.get("provider_slots")
    if not isinstance(slots, list) or len(slots) != 2:
        raise ExecutionEvidenceError(f"{direction}_simulation_slots_missing")
    slot_a = _integer(slots[0], f"{direction}_simulation_slot_a")
    slot_b = _integer(slots[1], f"{direction}_simulation_slot_b")
    if min(slot_a, slot_b) <= 0 or abs(slot_a - slot_b) > 2:
        raise ExecutionEvidenceError(f"{direction}_simulation_slot_disagreement")
    simulation_slot = _integer(simulation.get("simulation_slot"), f"{direction}_simulation_context_slot")
    if min(abs(simulation_slot - slot_a), abs(simulation_slot - slot_b)) > 2:
        raise ExecutionEvidenceError(f"{direction}_simulation_context_slot_provenance_mismatch")
    _check_fresh(simulation.get("observed_at"), now, max_age_ms, f"{direction}_simulation")

    pre_token = _integer(simulation.get("pre_token_raw"), f"{direction}_pre_token")
    post_token = _integer(simulation.get("post_token_raw"), f"{direction}_post_token")
    pre_quote = _integer(simulation.get("pre_quote_lamports"), f"{direction}_pre_quote")
    post_quote = _integer(simulation.get("post_quote_lamports"), f"{direction}_post_quote")
    token_delta = post_token - pre_token
    quote_delta = post_quote - pre_quote
    expected_token_delta = _integer(
        leg.get("expected_token_delta_raw"), f"{direction}_expected_token_delta",
        allow_negative=True,
    )
    expected_quote_delta = _integer(
        leg.get("expected_quote_delta_lamports"), f"{direction}_expected_quote_delta",
        allow_negative=True,
    )
    expected_transfer_fee = _integer(
        leg.get("expected_transfer_fee_raw"), f"{direction}_expected_transfer_fee",
    )
    if token_delta != expected_token_delta or quote_delta != expected_quote_delta:
        raise ExecutionEvidenceError(f"{direction}_exact_delta_mismatch")
    if direction == "buy" and (token_delta <= 0 or quote_delta >= 0):
        raise ExecutionEvidenceError("buy_delta_direction_invalid")
    if direction == "sell" and (token_delta >= 0 or quote_delta <= 0):
        raise ExecutionEvidenceError("sell_delta_direction_invalid")

    costs: dict[str, int] = {}
    for field in _FEE_COMPONENTS:
        costs[field] = _integer(simulation.get(field), f"{direction}_{field}")
    if costs["rent_lamports"] != ata_rent:
        raise ExecutionEvidenceError(f"{direction}_ata_rent_simulation_mismatch")
    rpc_total_fee = _integer(simulation.get("rpc_total_fee_lamports"), f"{direction}_rpc_total_fee")
    if costs["network_fee_lamports"] + costs["priority_fee_lamports"] != rpc_total_fee:
        raise ExecutionEvidenceError(f"{direction}_rpc_fee_components_mismatch")
    if costs["token_transfer_fee_raw"] != expected_transfer_fee:
        raise ExecutionEvidenceError(f"{direction}_transfer_fee_delta_mismatch")
    schedule = leg["fee_schedule"]
    if schedule["token_program"] == "spl_token":
        if expected_transfer_fee != 0:
            raise ExecutionEvidenceError(f"{direction}_spl_token_transfer_fee_must_be_zero")
    else:
        transfer_bps = schedule["transfer_fee_basis_points"]
        transfer_max = schedule["transfer_fee_max_raw"]
        gross_transfer_amount = abs(token_delta) + expected_transfer_fee if direction == "buy" else abs(token_delta)
        calculated_fee = min(transfer_max, (gross_transfer_amount * transfer_bps + 9_999) // 10_000)
        if calculated_fee != expected_transfer_fee:
            raise ExecutionEvidenceError(f"{direction}_token_2022_transfer_fee_calculation_mismatch")
    for field in ("protocol_fee_lamports", "creator_fee_lamports", "lp_fee_lamports", "block0_fee_lamports"):
        if costs[field] != _integer(leg["fee_schedule"].get(field), f"{direction}_schedule_{field}"):
            raise ExecutionEvidenceError(f"{direction}_{field}_schedule_mismatch")
    _check_tip_policy(leg.get("jito_tip_policy"), costs["jito_tip_lamports"])
    if simulation.get("fee_schedule_digest") != leg["fee_schedule"]["account_digest"]:
        raise ExecutionEvidenceError(f"{direction}_fee_schedule_digest_mismatch")
    total = sum(costs[field] for field in _FEE_COMPONENTS if field != "token_transfer_fee_raw")
    return total, costs["token_transfer_fee_raw"]


def _check_stateful_fork_lineage(
    simulation: dict[str, Any], *, direction: str,
    expected_provider_ids: set[str], expected_sequence: int,
    expected_parent_transaction_sha256: str | None,
) -> tuple[str, int, str]:
    """Require explicit lineage from a sequential stateful fork, not two isolated sims."""
    fork = simulation.get("stateful_fork")
    if not isinstance(fork, dict):
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_evidence_missing")
    if fork.get("mode") != "sequential_fork":
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_mode_invalid")
    session = fork.get("session_sha256")
    base_state = fork.get("base_state_sha256")
    if not isinstance(session, str) or not _SHA256.fullmatch(session):
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_session_invalid")
    if not isinstance(base_state, str) or not _SHA256.fullmatch(base_state):
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_base_state_invalid")
    base_slot = _integer(
        fork.get("base_slot"), f"{direction}_stateful_fork_base_slot",
    )
    simulation_slot = _integer(
        simulation.get("simulation_slot"), f"{direction}_simulation_slot",
    )
    if base_slot <= 0 or simulation_slot < base_slot:
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_slot_order_invalid")
    sequence = _integer(fork.get("sequence"), f"{direction}_stateful_fork_sequence")
    if sequence != expected_sequence:
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_sequence_invalid")
    if ("parent_transaction_sha256" not in fork
            or fork.get("parent_transaction_sha256") != expected_parent_transaction_sha256):
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_parent_transaction_mismatch")
    if fork.get("state_commitment_sha256") != simulation.get("post_state_sha256"):
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_state_commitment_mismatch")
    if direction == "buy" and simulation.get("pre_state_sha256") != base_state:
        raise ExecutionEvidenceError("buy_stateful_fork_base_state_mismatch")
    _check_provider_ids(
        fork.get("source_provider_ids"), expected_provider_ids,
        f"{direction}_stateful_fork_source",
    )
    source_slots = fork.get("source_provider_slots")
    if not isinstance(source_slots, list) or len(source_slots) != 2:
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_source_slots_missing")
    slots_by_provider: dict[str, int] = {}
    for item in source_slots:
        if not isinstance(item, dict):
            raise ExecutionEvidenceError(f"{direction}_stateful_fork_source_slot_invalid")
        provider_id = item.get("provider_id")
        if not isinstance(provider_id, str) or provider_id in slots_by_provider:
            raise ExecutionEvidenceError(f"{direction}_stateful_fork_source_slot_invalid")
        slots_by_provider[provider_id] = _integer(
            item.get("slot"), f"{direction}_stateful_fork_source_slot",
        )
    if set(slots_by_provider) != expected_provider_ids:
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_source_provider_mismatch")
    source_values = list(slots_by_provider.values())
    if (min(source_values) <= 0 or max(source_values) - min(source_values) > 2
            or base_slot not in source_values):
        raise ExecutionEvidenceError(f"{direction}_stateful_fork_source_slots_invalid")
    return session, base_slot, base_state


def assess_execution_readiness(
    evidence: Any, *, now: datetime | None = None, max_age_ms: int = 3_000,
) -> ExecutionReadiness:
    """Return readiness only for complete, fresh, dual-observed simulated legs.

    This is an evidence validator, not a simulator. It must only receive simulation
    output generated from the exact unsigned transaction bytes being assessed.
    """
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        raise ExecutionEvidenceError("current_time_must_be_timezone_aware")
    if isinstance(max_age_ms, bool) or not isinstance(max_age_ms, int) or max_age_ms <= 0:
        raise ExecutionEvidenceError("max_age_ms_invalid")
    if not isinstance(evidence, dict):
        return ExecutionReadiness(False, False, ("execution_evidence_missing",), None, None)
    try:
        expected_provider_ids = _check_mainnet_provider_context(evidence)
    except ExecutionEvidenceError as exc:
        return ExecutionReadiness(False, False, (str(exc),), None, None)
    mint, owner = evidence.get("mint"), evidence.get("owner")
    if not isinstance(mint, str) or not mint or not isinstance(owner, str) or not owner:
        return ExecutionReadiness(False, False, ("execution_identity_missing",), None, None)
    try:
        buy_cost, buy_transfer = _check_leg(
            evidence.get("buy"), direction="buy", now=current, max_age_ms=max_age_ms,
            expected_mint=mint, expected_owner=owner, expected_provider_ids=expected_provider_ids,
        )
        sell_cost, sell_transfer = _check_leg(
            evidence.get("sell"), direction="sell", now=current, max_age_ms=max_age_ms,
            expected_mint=mint, expected_owner=owner, expected_provider_ids=expected_provider_ids,
        )
        buy_leg, sell_leg = evidence["buy"], evidence["sell"]
        buy_sim, sell_sim = buy_leg["simulation"], sell_leg["simulation"]
        if buy_leg["transaction_sha256"] == sell_leg["transaction_sha256"]:
            raise ExecutionEvidenceError("round_trip_transaction_identity_reused")
        buy_fork = _check_stateful_fork_lineage(
            buy_sim, direction="buy", expected_provider_ids=expected_provider_ids,
            expected_sequence=1, expected_parent_transaction_sha256=None,
        )
        sell_fork = _check_stateful_fork_lineage(
            sell_sim, direction="sell", expected_provider_ids=expected_provider_ids,
            expected_sequence=2, expected_parent_transaction_sha256=buy_leg["transaction_sha256"],
        )
        if sell_fork != buy_fork:
            raise ExecutionEvidenceError("round_trip_stateful_fork_lineage_mismatch")
        # BUY and SELL are sequential on the same wallet state. The BUY may
        # create the ATA and pay rent, but by the SELL leg that ATA must already
        # exist; charging a second create/rent would describe an impossible
        # state transition and double-count refundable capital.
        if evidence["sell"]["ata"].get("state") != "existing":
            raise ExecutionEvidenceError("sell_ata_must_exist_after_buy")
        if buy_transfer < 0 or sell_transfer < 0:
            raise ExecutionEvidenceError("transfer_fee_invalid")
        buy_leg, sell_leg = evidence["buy"], evidence["sell"]
        buy_sim, sell_sim = buy_leg["simulation"], sell_leg["simulation"]
        buy_token_in = _integer(buy_sim.get("pre_token_raw"), "buy_pre_token")
        buy_token_out = _integer(buy_sim.get("post_token_raw"), "buy_post_token")
        sell_token_in = _integer(sell_sim.get("pre_token_raw"), "sell_pre_token")
        sell_token_out = _integer(sell_sim.get("post_token_raw"), "sell_post_token")
        if buy_token_out - buy_token_in <= 0 or sell_token_in - sell_token_out <= 0:
            raise ExecutionEvidenceError("round_trip_token_delta_invalid")
        if sell_token_in - sell_token_out != buy_token_out - buy_token_in:
            raise ExecutionEvidenceError("round_trip_sell_quantity_not_exact_buy_output")
        if sell_token_in != buy_token_out:
            raise ExecutionEvidenceError("round_trip_token_balance_discontinuity")
        if buy_sim.get("post_state_sha256") != sell_sim.get("pre_state_sha256"):
            raise ExecutionEvidenceError("round_trip_account_state_discontinuity")
        for direction, simulation in (("buy", buy_sim), ("sell", sell_sim)):
            for field in ("pre_state_sha256", "post_state_sha256"):
                value = simulation.get(field)
                if not isinstance(value, str) or not _SHA256.fullmatch(value):
                    raise ExecutionEvidenceError(f"{direction}_{field}_invalid")
        buy_slot = _integer(buy_sim.get("simulation_slot"), "buy_simulation_slot")
        sell_slot = _integer(sell_sim.get("simulation_slot"), "sell_simulation_slot")
        if sell_slot < buy_slot:
            raise ExecutionEvidenceError("round_trip_simulation_slot_order_invalid")
        if buy_leg["fee_schedule"]["token_program"] != sell_leg["fee_schedule"]["token_program"]:
            raise ExecutionEvidenceError("round_trip_token_program_mismatch")
        if buy_leg["fee_schedule"]["token_program"] == "token_2022":
            if (buy_leg["fee_schedule"].get("token_fee_epoch") != sell_leg["fee_schedule"].get("token_fee_epoch")
                    or buy_leg["fee_schedule"].get("transfer_fee_config_digest")
                    != sell_leg["fee_schedule"].get("transfer_fee_config_digest")):
                raise ExecutionEvidenceError("round_trip_token_2022_fee_config_changed")
        # Transfer taxes are raw token units; they are validated on each leg but
        # deliberately not added to lamport cost totals.
        return ExecutionReadiness(
            True, True, (), buy_cost, sell_cost,
        )
    except ExecutionEvidenceError as exc:
        return ExecutionReadiness(False, False, (str(exc),), None, None)
