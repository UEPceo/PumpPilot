import base64
import hashlib
import json
import os
import unittest
from unittest.mock import patch
from datetime import datetime, timezone

from collector.execution_readiness import assess_execution_readiness
from solders.pubkey import Pubkey
from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.keypair import Keypair
from solders.message import Message
from solders.transaction import VersionedTransaction


NOW = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
HASH = "a" * 64
MINT = "So11111111111111111111111111111111111111112"
TEST_KEYPAIR = Keypair.from_seed(bytes(range(32)))
SIMULATOR_KEYPAIR = Keypair.from_seed(bytes(reversed(range(32))))
OWNER = str(TEST_KEYPAIR.pubkey())
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
ATA_PROGRAM = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")
def ata_for(token_program):
    return str(Pubkey.find_program_address([bytes(Pubkey.from_string(OWNER)), bytes(Pubkey.from_string(token_program)), bytes(Pubkey.from_string(MINT))], ATA_PROGRAM)[0])


ATA = ata_for(TOKEN_PROGRAM)


def transaction_fixture_bytes(direction):
    instruction = Instruction(
        Pubkey.from_string(TOKEN_PROGRAM), b"\\x01" if direction == "buy" else b"\\x02",
        [
            AccountMeta(Pubkey.from_string(OWNER), True, True),
            AccountMeta(Pubkey.from_string(MINT), False, False),
            AccountMeta(Pubkey.from_string(ATA), False, True),
        ],
    )
    message = Message.new_with_blockhash([instruction], TEST_KEYPAIR.pubkey(), Hash.default())
    return bytes(VersionedTransaction(message, [TEST_KEYPAIR]))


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
            "simulator_id": "agave-stateful-fork-v1",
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


def _canonical_digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()


def evidence():
    payload = {
        "cluster": "mainnet-beta",
        "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2",
        "providers": [
            {"provider_id": "rpc-a.example", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2", "transport": "https"},
            {"provider_id": "rpc-b.example", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2", "transport": "https"},
        ],
        "mint": MINT,
        "owner": OWNER,
        "buy": leg("buy"),
        "sell": leg("sell"),
    }
    accounts = sorted([OWNER, MINT, ATA, TOKEN_PROGRAM])
    account_digest = _canonical_digest(accounts)
    resolved_lookup_tables = {}
    lookup_digest = _canonical_digest(resolved_lookup_tables)
    manifest = {
        "schema_version": 1,
        "cluster": "mainnet-beta",
        "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2",
        "stateful_session_id": "test-stateful-session-0001",
        "payer": OWNER,
        "wallet_owner": OWNER,
        "mint": MINT,
        "quote_mint": MINT,
        "venue": "pump_curve",
        "route_fingerprint_sha256": "d" * 64,
        "source_snapshot_slot": 101,
        "route_state_accounts": accounts,
        "route_state_accounts_sha256": account_digest,
        "resolved_lookup_tables": resolved_lookup_tables,
        "resolved_lookup_tables_sha256": lookup_digest,
        "source_rpc_attestations": [
            {"provider_id": "rpc-a.example", "transport": "https", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2", "observed_slot": 101, "observed_at": NOW.isoformat(), "account_set_sha256": account_digest, "lookup_tables_sha256": lookup_digest},
            {"provider_id": "rpc-b.example", "transport": "https", "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2", "observed_slot": 102, "observed_at": NOW.isoformat(), "account_set_sha256": account_digest, "lookup_tables_sha256": lookup_digest},
        ],
    }
    context_digest = _canonical_digest(manifest)
    trace = []
    for index, direction in enumerate(("buy", "sell")):
        tx_bytes = transaction_fixture_bytes(direction)
        tx_digest = hashlib.sha256(tx_bytes).hexdigest()
        payload[direction]["transaction_sha256"] = tx_digest
        sim = payload[direction]["simulation"]
        sim["transaction_sha256"] = tx_digest
        sim["stateful_context_sha256"] = context_digest
        sim["stateful_session_id"] = manifest["stateful_session_id"]
        trace.append({
            "direction": direction,
            "transition_index": index,
            "stateful_session_id": manifest["stateful_session_id"],
            "context_sha256": context_digest,
            "route_fingerprint_sha256": "d" * 64,
            "transaction_bytes_base64": base64.b64encode(tx_bytes).decode(),
            "transaction_sha256": tx_digest,
            "pre_state_sha256": sim["pre_state_sha256"],
            "post_state_sha256": sim["post_state_sha256"],
            "simulation_slot": sim["simulation_slot"],
            "route_state_accounts_sha256": account_digest,
            "transaction_account_keys": [str(key) for key in VersionedTransaction.from_bytes(tx_bytes).message.account_keys],
            "resolved_lookup_tables": resolved_lookup_tables,
            "resolved_lookup_tables_sha256": lookup_digest,
            "pre_token_raw": sim["pre_token_raw"],
            "post_token_raw": sim["post_token_raw"],
            "pre_quote_lamports": sim["pre_quote_lamports"],
            "post_quote_lamports": sim["post_quote_lamports"],
            "token_delta_raw": sim["post_token_raw"] - sim["pre_token_raw"],
            "quote_delta_lamports": sim["post_quote_lamports"] - sim["pre_quote_lamports"],
            "fee_schedule_digest": payload[direction]["fee_schedule"]["account_digest"],
            "cost_components": {
                field: sim[field] for field in (
                    "protocol_fee_lamports", "creator_fee_lamports", "lp_fee_lamports",
                    "block0_fee_lamports", "network_fee_lamports", "priority_fee_lamports",
                    "rent_lamports", "jito_tip_lamports", "token_transfer_fee_raw",
                )
            },
        })
    trace_digest = _canonical_digest(trace)
    for direction in ("buy", "sell"):
        payload[direction]["simulation"]["stateful_trace_sha256"] = trace_digest
    payload["stateful_context_manifest"] = manifest
    payload["stateful_context_sha256"] = context_digest
    payload["stateful_trace"] = trace
    payload["stateful_trace_sha256"] = trace_digest
    simulator_attestation = {
        "schema_version": 1,
        "simulator_id": "agave-stateful-fork-v1",
        "execution_environment": "mainnet_fork",
        "source_genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2",
        "stateful_session_id": manifest["stateful_session_id"],
        "context_sha256": context_digest,
        "trace_sha256": trace_digest,
        "execution_trace_sha256": trace_digest,
        "simulator_build_sha256": "c" * 64,
        "fork_snapshot_sha256": "e" * 64,
        "observed_at": NOW.isoformat(),
        "signer_pubkey": str(SIMULATOR_KEYPAIR.pubkey()),
    }
    signed_bytes = json.dumps(
        simulator_attestation, sort_keys=True, separators=(",", ":"),
        ensure_ascii=True, allow_nan=False,
    ).encode("utf-8")
    simulator_attestation["signature_base58"] = str(SIMULATOR_KEYPAIR.sign_message(signed_bytes))
    payload["stateful_simulator_attestation"] = simulator_attestation
    return payload


def refresh_stateful_evidence(payload):
    """Rebuild signed stateful fixture provenance after a deliberate leg mutation."""
    manifest = payload["stateful_context_manifest"]
    accounts = set(manifest["route_state_accounts"])
    for side in ("buy", "sell"):
        accounts.add(payload[side]["ata"]["address"])
    manifest["route_state_accounts"] = sorted(accounts)
    account_digest = _canonical_digest(manifest["route_state_accounts"])
    manifest["route_state_accounts_sha256"] = account_digest
    for attestation in manifest["source_rpc_attestations"]:
        attestation["account_set_sha256"] = account_digest
    context_digest = _canonical_digest(manifest)
    payload["stateful_context_sha256"] = context_digest

    for transition, side in zip(payload["stateful_trace"], ("buy", "sell")):
        sim = payload[side]["simulation"]
        transition["context_sha256"] = context_digest
        transition["route_state_accounts_sha256"] = account_digest
        transition["pre_state_sha256"] = sim["pre_state_sha256"]
        transition["post_state_sha256"] = sim["post_state_sha256"]
        transition["simulation_slot"] = sim["simulation_slot"]
        for field in ("pre_token_raw", "post_token_raw", "pre_quote_lamports", "post_quote_lamports"):
            transition[field] = sim[field]
        transition["token_delta_raw"] = sim["post_token_raw"] - sim["pre_token_raw"]
        transition["quote_delta_lamports"] = sim["post_quote_lamports"] - sim["pre_quote_lamports"]
        transition["fee_schedule_digest"] = payload[side]["fee_schedule"]["account_digest"]
        transition["cost_components"] = {
            field: sim[field] for field in (
                "protocol_fee_lamports", "creator_fee_lamports", "lp_fee_lamports",
                "block0_fee_lamports", "network_fee_lamports", "priority_fee_lamports",
                "rent_lamports", "jito_tip_lamports", "token_transfer_fee_raw",
            )
        }

    trace_digest = _canonical_digest(payload["stateful_trace"])
    payload["stateful_trace_sha256"] = trace_digest
    for side in ("buy", "sell"):
        sim = payload[side]["simulation"]
        sim["stateful_context_sha256"] = context_digest
        sim["stateful_trace_sha256"] = trace_digest

    attestation = payload["stateful_simulator_attestation"]
    attestation["context_sha256"] = context_digest
    attestation["trace_sha256"] = trace_digest
    attestation["execution_trace_sha256"] = trace_digest
    attestation.pop("signature_base58", None)
    signed_bytes = json.dumps(
        attestation, sort_keys=True, separators=(",", ":"),
        ensure_ascii=True, allow_nan=False,
    ).encode("utf-8")
    attestation["signature_base58"] = str(SIMULATOR_KEYPAIR.sign_message(signed_bytes))


class ExecutionReadinessTests(unittest.TestCase):
    def assess(self, payload=None):
        with patch.dict(os.environ, {
            "PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY": str(SIMULATOR_KEYPAIR.pubkey()),
        }):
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

    def test_stateful_simulator_is_separate_from_source_rpc_quorum(self):
        payload = evidence()
        payload["buy"]["simulation"]["simulator_id"] = ""
        self.assertIn("buy_stateful_simulator_identity_missing", self.assess(payload).reasons)

        payload = evidence()
        for side in ("buy", "sell"):
            payload[side]["simulation"].pop("provider_count", None)
            payload[side]["simulation"].pop("provider_agreement", None)
            payload[side]["simulation"].pop("provider_ids", None)
            payload[side]["simulation"].pop("provider_slots", None)
        self.assertTrue(self.assess(payload).execution_ready)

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
        refresh_stateful_evidence(payload)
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
        refresh_stateful_evidence(payload)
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

    def test_source_manifest_must_bind_the_declared_mainnet_provider_pair(self):
        payload = evidence()
        payload["stateful_context_manifest"]["source_rpc_attestations"][1]["provider_id"] = "rpc-c.example"
        payload["stateful_context_sha256"] = _canonical_digest(payload["stateful_context_manifest"])
        self.assertIn("stateful_manifest_source_provider_pair_mismatch", self.assess(payload).reasons)


    def test_stateful_context_digest_is_recomputed(self):
        payload = evidence()
        payload["stateful_context_manifest"]["venue"] = "forged_venue"
        self.assertIn("stateful_context_digest_not_recomputable", self.assess(payload).reasons)

    def test_stateful_trace_digest_is_recomputed(self):
        payload = evidence()
        payload["stateful_trace"][0]["transition_index"] = 1
        self.assertIn("stateful_trace_transition_order_invalid", self.assess(payload).reasons)

    def test_transaction_bytes_are_bound_to_leg_hash(self):
        payload = evidence()
        payload["stateful_trace"][0]["transaction_bytes_base64"] = base64.b64encode(b"tampered").decode()
        self.assertIn("stateful_trace_transaction_digest_mismatch", self.assess(payload).reasons)

    def test_route_account_manifest_must_be_sorted_unique_and_recomputed(self):
        payload = evidence()
        payload["stateful_context_manifest"]["route_state_accounts"].append(OWNER)
        payload["stateful_context_sha256"] = _canonical_digest(payload["stateful_context_manifest"])
        self.assertIn("stateful_manifest_route_accounts_invalid", self.assess(payload).reasons)

    def test_source_rpc_attestations_must_be_independent_and_agree(self):
        payload = evidence()
        payload["stateful_context_manifest"]["source_rpc_attestations"][1]["provider_id"] = "rpc-a.example"
        payload["stateful_context_sha256"] = _canonical_digest(payload["stateful_context_manifest"])
        self.assertIn("stateful_manifest_source_providers_not_independent", self.assess(payload).reasons)

    def test_trace_account_keys_must_match_serialized_message(self):
        payload = evidence()
        payload["stateful_trace"][0]["transaction_account_keys"].reverse()
        self.assertIn("stateful_trace_buy_transaction_accounts_unverifiable", self.assess(payload).reasons)

    def test_stateful_simulator_requires_trusted_ed25519_attestation(self):
        payload = evidence()
        payload["stateful_simulator_attestation"]["signature_base58"] = str(TEST_KEYPAIR.sign_message(b"forged"))
        self.assertIn("stateful_simulator_attestation_signature_invalid", self.assess(payload).reasons)

        payload = evidence()
        payload["stateful_simulator_attestation"]["signer_pubkey"] = str(TEST_KEYPAIR.pubkey())
        self.assertIn("stateful_simulator_attestation_signer_untrusted", self.assess(payload).reasons)

        payload = evidence()
        with patch.dict(os.environ, {}, clear=True):
            result = assess_execution_readiness(payload, now=NOW)
        self.assertIn("stateful_simulator_trust_anchor_missing", result.reasons)

    def test_stateful_trace_binds_exact_balances_and_cost_components(self):
        payload = evidence()
        payload["stateful_trace"][0]["token_delta_raw"] += 1
        payload["stateful_trace_sha256"] = _canonical_digest(payload["stateful_trace"])
        for side in ("buy", "sell"):
            payload[side]["simulation"]["stateful_trace_sha256"] = payload["stateful_trace_sha256"]
        self.assertIn("stateful_trace_buy_token_delta_mismatch", self.assess(payload).reasons)

        payload = evidence()
        payload["stateful_trace"][1]["cost_components"]["priority_fee_lamports"] += 1
        payload["stateful_trace_sha256"] = _canonical_digest(payload["stateful_trace"])
        for side in ("buy", "sell"):
            payload[side]["simulation"]["stateful_trace_sha256"] = payload["stateful_trace_sha256"]
        self.assertIn("stateful_trace_sell_priority_fee_lamports_mismatch", self.assess(payload).reasons)

if __name__ == "__main__":
    unittest.main()
