import base64
import hashlib
import json
import unittest
from datetime import datetime, timezone

from collector.execution_readiness import assess_execution_readiness
from solders.pubkey import Pubkey


NOW = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
HASH = "a" * 64
MINT = "So11111111111111111111111111111111111111112"
OWNER = "11111111111111111111111111111111"
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
ATA_PROGRAM = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")
def ata_for(token_program):
    return str(Pubkey.find_program_address([bytes(Pubkey.from_string(OWNER)), bytes(Pubkey.from_string(token_program)), bytes(Pubkey.from_string(MINT))], ATA_PROGRAM)[0])


ATA = ata_for(TOKEN_PROGRAM)
VENUE_ID = "pump_fun"
POOL_ID = "test-pool-account-address"
VENUE_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"


def canonical_digest(domain, value):
    """Independent implementation of the manifest serialisation spec."""
    encoded = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(
        f"pumppilot.execution_readiness.v1:{domain}\n".encode("utf-8") + encoded
    ).hexdigest()


def data_digest(label):
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def manifest_accounts(direction, leg_payload, phase):
    simulation = leg_payload["simulation"]
    token_raw = simulation[f"{phase}_token_raw"]
    quote = simulation[f"{phase}_quote_lamports"]
    token_program_id = (
        TOKEN_2022_PROGRAM
        if leg_payload["fee_schedule"]["token_program"] == "token_2022"
        else TOKEN_PROGRAM
    )
    accounts = [
        {"address": OWNER, "owner": "11111111111111111111111111111111",
         "lamports": quote, "data_sha256": data_digest("owner-account")},
        {"address": POOL_ID, "owner": VENUE_PROGRAM,
         "lamports": 700_000_000 - quote,
         "data_sha256": data_digest(f"pool:{token_raw}:{quote}")},
        {"address": MINT, "owner": token_program_id, "lamports": 1_462_000,
         "data_sha256": data_digest("mint-account")},
    ]
    ata_exists = not (
        direction == "buy" and phase == "pre"
        and leg_payload["ata"]["state"] == "create"
    )
    if ata_exists:
        accounts.append({
            "address": leg_payload["ata"]["address"], "owner": token_program_id,
            "lamports": 2_039_280, "data_sha256": data_digest(f"ata:{token_raw}"),
        })
    return sorted(accounts, key=lambda account: account["address"])


def build_manifest(payload):
    """Attach a real verifiable manifest and rewrite every claimed digest
    from it, following the serialisation spec in execution_readiness."""
    manifest_legs = {}
    token_program_id = (
        TOKEN_2022_PROGRAM
        if payload["buy"]["fee_schedule"]["token_program"] == "token_2022"
        else TOKEN_PROGRAM
    )
    program_ids = sorted([VENUE_PROGRAM, token_program_id])
    for direction in ("buy", "sell"):
        leg_payload = payload[direction]
        simulation = leg_payload["simulation"]
        schedule = leg_payload["fee_schedule"]
        tx_bytes = f"pumppilot-test-{direction}-unsigned-transaction".encode("utf-8")
        tx_digest = hashlib.sha256(tx_bytes).hexdigest()
        route = {
            "direction": direction,
            "venue_id": VENUE_ID,
            "pool_id": POOL_ID,
            "program_ids": list(program_ids),
            "mint": MINT,
            "owner": OWNER,
            "expected_token_delta_raw": leg_payload["expected_token_delta_raw"],
            "expected_quote_delta_lamports": leg_payload["expected_quote_delta_lamports"],
            "expected_transfer_fee_raw": leg_payload["expected_transfer_fee_raw"],
            "ata_address": leg_payload["ata"]["address"],
            "token_program": schedule["token_program"],
        }
        route_digest = canonical_digest("route", route)
        pre_accounts = manifest_accounts(direction, leg_payload, "pre")
        post_accounts = manifest_accounts(direction, leg_payload, "post")
        manifest_schedule = {
            "token_program": schedule["token_program"],
            "protocol_fee_bps": schedule["protocol_fee_bps"],
            "creator_fee_bps": schedule["creator_fee_bps"],
            "lp_fee_bps": schedule["lp_fee_bps"],
            "block0_fee_bps": schedule["block0_fee_bps"],
            "protocol_fee_lamports": schedule["protocol_fee_lamports"],
            "creator_fee_lamports": schedule["creator_fee_lamports"],
            "lp_fee_lamports": schedule["lp_fee_lamports"],
            "block0_fee_lamports": schedule["block0_fee_lamports"],
            "source_slot": schedule["source_slot"],
            "provider_ids": sorted(schedule["provider_ids"]),
            "token_fee_epoch": schedule.get("token_fee_epoch"),
            "transfer_fee_basis_points": schedule.get("transfer_fee_basis_points", 0),
            "transfer_fee_max_raw": schedule.get("transfer_fee_max_raw", 0),
        }
        schedule_digest = canonical_digest("fee_schedule", manifest_schedule)
        leg_payload["transaction_sha256"] = tx_digest
        simulation["transaction_sha256"] = tx_digest
        leg_payload["route_fingerprint_sha256"] = route_digest
        simulation["route_fingerprint_sha256"] = route_digest
        simulation["pre_state_sha256"] = canonical_digest("account_state", pre_accounts)
        simulation["post_state_sha256"] = canonical_digest("account_state", post_accounts)
        schedule["account_digest"] = schedule_digest
        simulation["fee_schedule_digest"] = schedule_digest
        if schedule["token_program"] == "token_2022":
            schedule["transfer_fee_config_digest"] = canonical_digest(
                "transfer_fee_config",
                {
                    "token_program": "token_2022",
                    "token_fee_epoch": manifest_schedule["token_fee_epoch"],
                    "transfer_fee_basis_points": manifest_schedule["transfer_fee_basis_points"],
                    "transfer_fee_max_raw": manifest_schedule["transfer_fee_max_raw"],
                },
            )
        manifest_legs[direction] = {
            "transaction_bytes_base64": base64.b64encode(tx_bytes).decode("ascii"),
            "route": route,
            "pre_accounts": pre_accounts,
            "post_accounts": post_accounts,
            "fee_schedule": manifest_schedule,
        }
    context = {
        "cluster": payload["cluster"],
        "genesis_hash": payload["genesis_hash"],
        "mint": MINT,
        "owner": OWNER,
        "session_id": payload["buy"]["simulation"]["stateful_session_id"],
    }
    context_digest = canonical_digest("stateful_context", context)
    transitions = []
    for index, direction in enumerate(("buy", "sell")):
        simulation = payload[direction]["simulation"]
        transitions.append({
            "index": index,
            "direction": direction,
            "transaction_sha256": payload[direction]["transaction_sha256"],
            "pre_state_sha256": simulation["pre_state_sha256"],
            "post_state_sha256": simulation["post_state_sha256"],
            "pre_token_raw": simulation["pre_token_raw"],
            "post_token_raw": simulation["post_token_raw"],
            "pre_quote_lamports": simulation["pre_quote_lamports"],
            "post_quote_lamports": simulation["post_quote_lamports"],
        })
        simulation["stateful_context_sha256"] = context_digest
    trace = {
        "session_id": context["session_id"],
        "mode": "sequential_fork",
        "transitions": transitions,
    }
    trace_digest = canonical_digest("stateful_trace", trace)
    for direction in ("buy", "sell"):
        payload[direction]["simulation"]["stateful_trace_sha256"] = trace_digest
    payload["manifest"] = {
        "version": 1,
        "venue": {
            "venue_id": VENUE_ID,
            "pool_id": POOL_ID,
            "program_ids": list(program_ids),
        },
        "context": context,
        "trace": trace,
        "legs": manifest_legs,
    }
    return payload


def leg(direction):
    buy = direction == "buy"
    return {
        "mint": MINT,
        "owner": OWNER,
        "route_bound": True,
        "route_fingerprint_sha256": "d" * 64,
        "transaction_sha256": HASH,
        "observed_at": NOW,
        "blockhash": {
            "checked": True,
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": ["rpc-a.example", "rpc-b.example"],
            "provider_block_heights": [101, 102],
            "last_valid_block_height": 200,
            "remaining_blocks": 98,
            "minimum_remaining_blocks": 5,
            "observed_at": NOW,
        },
        "expected_token_delta_raw": 900 if buy else -900,
        "expected_quote_delta_lamports": -100_000_000 if buy else 105_000_000,
        "expected_transfer_fee_raw": 0,
        "fee_schedule": {
            "complete": True,
            "account_digest": "b" * 64,
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": ["rpc-a.example", "rpc-b.example"],
            "provider_slots": [101, 102],
            "token_program": "spl_token",
            "protocol_fee_lamports": 50_000,
            "creator_fee_lamports": 25_000,
            "lp_fee_lamports": 20_000,
            "block0_fee_lamports": 0,
            "source_slot": 101,
            "observed_slot": 102,
            "max_slot_age": 2,
            "observed_at": NOW,
            "protocol_fee_bps": 50,
            "creator_fee_bps": 25,
            "lp_fee_bps": 20,
            "block0_fee_bps": 0,
        },
        "ata": {
            "state": "existing",
            "account_state_verified": True,
            "rent_lamports": 0,
            "address": ATA,
            "observed_at": NOW,
            "owner": OWNER,
            "mint": MINT,
            "token_program": "spl_token",
        },
        "jito_tip_policy": {"mode": "none", "explicit": True},
        "simulation": {
            "status": "success",
            "err": None,
            "stateful_execution": True,
            "stateful_execution_mode": "sequential_fork",
            "stateful_session_id": "test-stateful-session-0001",
            "stateful_context_sha256": "e" * 64,
            "stateful_trace_sha256": "f" * 64,
            "state_transition_index": 0 if buy else 1,
            "state_transition_count": 2,
            "transaction_sha256": HASH,
            "route_fingerprint_sha256": "d" * 64,
            "rpc_total_fee_lamports": 15_000,
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": ["rpc-a.example", "rpc-b.example"],
            "provider_slots": [101, 102],
            "observed_at": NOW,
            "simulation_slot": 101 if buy else 103,
            "pre_state_sha256": ("1" if buy else "2") * 64,
            "post_state_sha256": ("2" if buy else "3") * 64,
            "pre_token_raw": 0 if buy else 900,
            "post_token_raw": 900 if buy else 0,
            "pre_quote_lamports": 200_000_000 if buy else 100_000_000,
            "post_quote_lamports": 100_000_000 if buy else 205_000_000,
            "protocol_fee_lamports": 50_000,
            "creator_fee_lamports": 25_000,
            "lp_fee_lamports": 20_000,
            "block0_fee_lamports": 0,
            "network_fee_lamports": 5_000,
            "priority_fee_lamports": 10_000,
            "rent_lamports": 0,
            "jito_tip_lamports": 0,
            "token_transfer_fee_raw": 0,
            "fee_schedule_digest": "b" * 64,
        },
    }


def evidence():
    return build_manifest({
        "cluster": "mainnet-beta",
        "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
        "providers": [
            {"provider_id": "rpc-a.example", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d", "transport": "https"},
            {"provider_id": "rpc-b.example", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d", "transport": "https"},
        ],
        "mint": MINT,
        "owner": OWNER,
        "buy": leg("buy"),
        "sell": leg("sell"),
    })


class ExecutionReadinessTests(unittest.TestCase):
    def assess(self, payload=None):
        return assess_execution_readiness(payload or evidence(), now=NOW)

    def test_complete_dual_simulated_round_trip_is_ready(self):
        result = self.assess()
        self.assertTrue(result.fee_schedule_complete)
        self.assertTrue(result.execution_ready)
        self.assertEqual(result.reasons, ())
        self.assertEqual(result.buy_all_in_fees_lamports, 110_000)
        self.assertEqual(result.sell_all_in_fees_lamports, 110_000)

    def test_missing_simulation_or_fee_schedule_fails_closed(self):
        payload = evidence()
        payload["buy"]["simulation"] = None
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("buy_simulation_missing", result.reasons)

        payload = evidence()
        payload["sell"]["fee_schedule"]["complete"] = False
        result = self.assess(payload)
        self.assertFalse(result.fee_schedule_complete)
        self.assertIn("fee_schedule_incomplete", result.reasons)

    def test_transaction_identity_and_exact_deltas_are_bound(self):
        payload = evidence()
        payload["buy"]["simulation"]["transaction_sha256"] = "c" * 64
        self.assertIn("buy_simulation_transaction_mismatch", self.assess(payload).reasons)

        payload = evidence()
        payload["sell"]["simulation"]["post_quote_lamports"] += 1
        self.assertIn("sell_exact_delta_mismatch", self.assess(payload).reasons)

    def test_rpc_quorum_and_slot_agreement_are_required(self):
        payload = evidence()
        payload["buy"]["simulation"]["provider_count"] = 1
        self.assertIn("buy_simulation_quorum_missing", self.assess(payload).reasons)

        payload = evidence()
        payload["sell"]["simulation"]["provider_slots"] = [100, 104]
        self.assertIn("sell_simulation_slot_disagreement", self.assess(payload).reasons)

    def test_ata_rent_and_jito_policy_must_reconcile(self):
        payload = evidence()
        payload["buy"]["ata"]["state"] = "create"
        payload["buy"]["ata"]["rent_lamports"] = 2_039_280
        self.assertIn("buy_ata_rent_simulation_mismatch", self.assess(payload).reasons)

        payload = evidence()
        payload["sell"]["jito_tip_policy"] = {"mode": "none", "explicit": False}
        self.assertIn("jito_zero_tip_not_explicit", self.assess(payload).reasons)

    def test_token_2022_transfer_fee_is_recomputed_from_epoch_schedule(self):
        payload = evidence()
        for side in ("buy", "sell"):
            schedule = payload[side]["fee_schedule"]
            schedule["token_program"] = "token_2022"
            payload[side]["ata"]["token_program"] = "token_2022"
            payload[side]["ata"]["address"] = ata_for(TOKEN_2022_PROGRAM)
            schedule["token_fee_epoch"] = 5
            schedule["transfer_fee_config_digest"] = "c" * 64
            schedule["transfer_fee_basis_points"] = 1000
            schedule["transfer_fee_max_raw"] = 1000
        payload["buy"]["expected_transfer_fee_raw"] = 100
        payload["buy"]["simulation"]["token_transfer_fee_raw"] = 100
        payload["sell"]["expected_transfer_fee_raw"] = 90
        payload["sell"]["simulation"]["token_transfer_fee_raw"] = 90
        build_manifest(payload)
        result = self.assess(payload)
        self.assertTrue(result.execution_ready)

    def test_token_2022_transfer_fee_math_mismatch_fails_closed(self):
        payload = evidence()
        for side in ("buy", "sell"):
            schedule = payload[side]["fee_schedule"]
            schedule["token_program"] = "token_2022"
            payload[side]["ata"]["token_program"] = "token_2022"
            payload[side]["ata"]["address"] = ata_for(TOKEN_2022_PROGRAM)
            schedule["token_fee_epoch"] = 5
            schedule["transfer_fee_config_digest"] = "c" * 64
            schedule["transfer_fee_basis_points"] = 1000
            schedule["transfer_fee_max_raw"] = 1000
        payload["buy"]["expected_transfer_fee_raw"] = 99
        payload["buy"]["simulation"]["token_transfer_fee_raw"] = 99
        payload["sell"]["expected_transfer_fee_raw"] = 90
        payload["sell"]["simulation"]["token_transfer_fee_raw"] = 90
        self.assertIn(
            "buy_token_2022_transfer_fee_calculation_mismatch",
            self.assess(payload).reasons,
        )

    def test_classic_spl_cannot_claim_a_token_transfer_tax(self):
        payload = evidence()
        payload["buy"]["expected_transfer_fee_raw"] = 1
        payload["buy"]["simulation"]["token_transfer_fee_raw"] = 1
        self.assertIn("buy_spl_token_transfer_fee_must_be_zero", self.assess(payload).reasons)

    def test_round_trip_requires_sell_to_consume_exact_buy_token_lot(self):
        payload = evidence()
        payload["sell"]["simulation"]["pre_token_raw"] = 901
        payload["sell"]["simulation"]["post_token_raw"] = 0
        payload["sell"]["expected_token_delta_raw"] = -901
        self.assertIn(
            "round_trip_sell_quantity_not_exact_buy_output",
            self.assess(payload).reasons,
        )

    def test_round_trip_requires_contiguous_account_state(self):
        payload = evidence()
        payload["sell"]["simulation"]["pre_state_sha256"] = "9" * 64
        self.assertIn(
            "round_trip_account_state_discontinuity",
            self.assess(payload).reasons,
        )

    def test_round_trip_requires_explicit_stateful_fork_provenance(self):
        payload = evidence()
        del payload["buy"]["simulation"]["stateful_execution"]
        self.assertIn("buy_stateful_simulation_required", self.assess(payload).reasons)

        payload = evidence()
        payload["sell"]["simulation"]["stateful_execution_mode"] = "independent_rpc"
        self.assertIn("sell_stateful_execution_mode_invalid", self.assess(payload).reasons)

    def test_round_trip_stateful_provenance_must_share_one_session_and_context(self):
        payload = evidence()
        payload["sell"]["simulation"]["stateful_session_id"] = "different-session-0002"
        self.assertIn("round_trip_stateful_session_mismatch", self.assess(payload).reasons)

        payload = evidence()
        payload["sell"]["simulation"]["stateful_context_sha256"] = "a" * 64
        self.assertIn("round_trip_stateful_context_mismatch", self.assess(payload).reasons)

        payload = evidence()
        payload["sell"]["simulation"]["stateful_trace_sha256"] = "b" * 64
        self.assertIn("round_trip_stateful_trace_mismatch", self.assess(payload).reasons)

    def test_round_trip_stateful_transition_order_is_buy_then_sell(self):
        payload = evidence()
        payload["sell"]["simulation"]["state_transition_index"] = 0
        self.assertIn("sell_state_transition_order_invalid", self.assess(payload).reasons)

    def test_sequential_round_trip_pays_ata_rent_only_on_buy(self):
        payload = evidence()
        payload["buy"]["ata"]["state"] = "create"
        payload["buy"]["ata"]["rent_lamports"] = 2_039_280
        payload["buy"]["simulation"]["rent_lamports"] = 2_039_280
        build_manifest(payload)
        result = self.assess(payload)
        self.assertTrue(result.execution_ready)
        self.assertEqual(result.buy_all_in_fees_lamports, 2_149_280)
        self.assertEqual(result.sell_all_in_fees_lamports, 110_000)

    def test_sell_cannot_create_a_second_ata_after_buy(self):
        payload = evidence()
        payload["sell"]["ata"]["state"] = "create"
        payload["sell"]["ata"]["rent_lamports"] = 2_039_280
        payload["sell"]["simulation"]["rent_lamports"] = 2_039_280
        self.assertIn("sell_ata_must_exist_after_buy", self.assess(payload).reasons)

    def test_ata_must_match_expected_mint_and_owner(self):
        payload = evidence()
        payload["buy"]["ata"]["mint"] = "So11111111111111111111111111111111111111113"
        self.assertIn("buy_ata_identity_mismatch", self.assess(payload).reasons)

    def test_expired_or_stale_blockhash_fails_closed(self):
        payload = evidence()
        payload["buy"]["blockhash"]["remaining_blocks"] = 0
        self.assertIn("buy_blockhash_expired_or_unsafe", self.assess(payload).reasons)

        payload = evidence()
        payload["sell"]["blockhash"]["provider_agreement"] = False
        self.assertIn("sell_blockhash_rpc_quorum_missing", self.assess(payload).reasons)

    def test_rpc_fee_components_must_match_simulation_total(self):
        payload = evidence()
        payload["buy"]["simulation"]["rpc_total_fee_lamports"] = 14_999
        self.assertIn("buy_rpc_fee_components_mismatch", self.assess(payload).reasons)

    def test_stale_evidence_never_becomes_execution_ready(self):
        payload = evidence()
        payload["buy"]["simulation"]["observed_at"] = datetime(
            2026, 12, 11, 11, 59, 50, tzinfo=timezone.utc
        )
        self.assertIn("buy_simulation_stale", self.assess(payload).reasons)


    def test_localnet_or_unknown_cluster_cannot_be_execution_ready(self):
        payload = evidence()
        payload["cluster"] = "localnet"
        self.assertIn("mainnet_cluster_identity_missing_or_mismatch", self.assess(payload).reasons)

        payload = evidence()
        payload["genesis_hash"] = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG"
        self.assertIn("mainnet_cluster_identity_missing_or_mismatch", self.assess(payload).reasons)

    def test_mainnet_provider_context_requires_distinct_https_rpc_identities(self):
        payload = evidence()
        payload["providers"][1]["provider_id"] = payload["providers"][0]["provider_id"]
        self.assertIn("mainnet_provider_identity_not_independent", self.assess(payload).reasons)

        payload = evidence()
        payload["providers"][1]["transport"] = "http"
        self.assertIn("mainnet_provider_cluster_or_transport_mismatch", self.assess(payload).reasons)

    def test_each_simulation_must_bind_the_same_mainnet_provider_pair(self):
        payload = evidence()
        payload["sell"]["simulation"]["provider_ids"] = ["rpc-a.example", "other.example"]
        self.assertIn("sell_simulation_provider_identity_mismatch", self.assess(payload).reasons)

    def test_synthetic_coherent_hashes_without_manifest_never_ready(self):
        # The old P0 fixture shape: every digest is a coherent hex string
        # ("a" * 64) with no material to reconstruct it from.
        payload = evidence()
        del payload["manifest"]
        for side in ("buy", "sell"):
            payload[side]["transaction_sha256"] = HASH
            payload[side]["route_fingerprint_sha256"] = HASH
            payload[side]["fee_schedule"]["account_digest"] = HASH
            simulation = payload[side]["simulation"]
            simulation["transaction_sha256"] = HASH
            simulation["route_fingerprint_sha256"] = HASH
            simulation["stateful_context_sha256"] = HASH
            simulation["stateful_trace_sha256"] = HASH
            simulation["pre_state_sha256"] = HASH
            simulation["post_state_sha256"] = HASH
            simulation["fee_schedule_digest"] = HASH
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn(
            "execution_manifest_missing_or_version_unsupported", result.reasons
        )

    def test_manifest_tampered_transaction_byte_is_rejected(self):
        payload = evidence()
        raw = bytearray(base64.b64decode(
            payload["manifest"]["legs"]["buy"]["transaction_bytes_base64"]
        ))
        raw[0] ^= 0x01
        payload["manifest"]["legs"]["buy"]["transaction_bytes_base64"] = (
            base64.b64encode(bytes(raw)).decode("ascii")
        )
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("buy_manifest_transaction_digest_mismatch", result.reasons)

    def test_manifest_tampered_account_is_rejected(self):
        payload = evidence()
        for account in payload["manifest"]["legs"]["buy"]["post_accounts"]:
            if account["address"] == OWNER:
                account["lamports"] += 1
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("buy_manifest_post_state_digest_mismatch", result.reasons)

        payload = evidence()
        payload["manifest"]["legs"]["sell"]["pre_accounts"][0]["data_sha256"] = HASH
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("sell_manifest_pre_state_digest_mismatch", result.reasons)

    def test_manifest_tampered_amount_is_rejected(self):
        # Coherent leg-level amount change that the manifest does not back.
        payload = evidence()
        payload["sell"]["simulation"]["post_quote_lamports"] += 1
        payload["sell"]["expected_quote_delta_lamports"] += 1
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("sell_manifest_route_binding_mismatch", result.reasons)

        # Amount changed only inside the trace manifest.
        payload = evidence()
        payload["manifest"]["trace"]["transitions"][1]["post_quote_lamports"] += 1
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("manifest_trace_transition_binding_mismatch", result.reasons)

    def test_round_trip_quote_balance_discontinuity_is_rejected(self):
        payload = evidence()
        payload["sell"]["simulation"]["pre_quote_lamports"] -= 1
        payload["sell"]["simulation"]["post_quote_lamports"] -= 1
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("round_trip_quote_balance_discontinuity", result.reasons)

    def test_manifest_venue_pool_program_binding_is_required(self):
        payload = evidence()
        del payload["manifest"]["venue"]
        self.assertIn(
            "manifest_venue_binding_missing", self.assess(payload).reasons
        )

        payload = evidence()
        payload["manifest"]["legs"]["sell"]["route"]["pool_id"] = "other-pool"
        self.assertIn(
            "sell_manifest_route_binding_mismatch", self.assess(payload).reasons
        )

        payload = evidence()
        payload["manifest"]["venue"]["program_ids"] = [VENUE_PROGRAM]
        self.assertIn(
            "buy_manifest_route_program_binding_mismatch",
            self.assess(payload).reasons,
        )

    def test_manifest_fee_schedule_digest_is_reconstructed(self):
        payload = evidence()
        payload["buy"]["fee_schedule"]["account_digest"] = "c" * 64
        payload["buy"]["simulation"]["fee_schedule_digest"] = "c" * 64
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("buy_manifest_fee_schedule_digest_mismatch", result.reasons)

    def test_manifest_jito_bundle_digest_is_reconstructed(self):
        payload = evidence()
        bundle_bytes = b"pumppilot-test-jito-bundle"
        payload["buy"]["jito_tip_policy"] = {
            "mode": "bundle", "explicit": True,
            "bundle_sha256": hashlib.sha256(bundle_bytes).hexdigest(),
        }
        payload["buy"]["simulation"]["jito_tip_lamports"] = 1_000
        # No bundle material in the manifest: fail closed.
        result = self.assess(payload)
        self.assertFalse(result.execution_ready)
        self.assertIn("buy_manifest_jito_bundle_bytes_missing", result.reasons)
        payload["manifest"]["legs"]["buy"]["jito_bundle_bytes_base64"] = (
            base64.b64encode(bundle_bytes).decode("ascii")
        )
        result = self.assess(payload)
        self.assertTrue(result.execution_ready)
        self.assertEqual(result.buy_all_in_fees_lamports, 111_000)

    def test_complete_valid_manifest_is_ready(self):
        payload = evidence()
        self.assertIn("manifest", payload)
        result = self.assess(payload)
        self.assertTrue(result.execution_ready)
        self.assertEqual(result.reasons, ())


if __name__ == "__main__":
    unittest.main()
