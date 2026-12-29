"""Consolidated MainnetExecutionEvidence contract tests (drafts #414 + #490).

The base validator's own behaviour is covered by
test_execution_readiness.py. These tests cover what the consolidation
adds: the #490 trust layer (transaction account reconstruction from
serialized bytes, dual source-snapshot attestations, detached Ed25519
simulator attestation rooted in an operator trust anchor) and the
strict separation of the two trust domains -- a localnet verdict can
never elevate to mainnet_execution_ready, and the mainnet assessor
never reports a localnet validation.
"""
import base64
import hashlib
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from collector.mainnet_execution_evidence import (
    TRUSTED_SIMULATOR_PUBKEY_ENV,
    assess_mainnet_execution_evidence,
    localnet_paper_evidence,
)
from collector.stateful_evidence_dry import dry_stateful_evidence_assessment
from solders.address_lookup_table_account import AddressLookupTableAccount
from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.keypair import Keypair
from solders.message import Message, MessageV0
from solders.pubkey import Pubkey
from solders.transaction import VersionedTransaction


NOW = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
GENESIS = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
OWNER_KEYPAIR = Keypair.from_seed(bytes(range(32)))
SIMULATOR_KEYPAIR = Keypair.from_seed(bytes(reversed(range(32))))
OWNER = str(OWNER_KEYPAIR.pubkey())
TRUSTED_SIMULATOR = str(SIMULATOR_KEYPAIR.pubkey())
MINT = "So11111111111111111111111111111111111111112"
POOL = str(Keypair.from_seed(b"\x07" * 32).pubkey())
TABLE_KEY = str(Keypair.from_seed(b"\x09" * 32).pubkey())
OUTSIDER = str(Keypair.from_seed(b"\x0b" * 32).pubkey())
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
ATA_PROGRAM = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")
ATA = str(Pubkey.find_program_address(
    [bytes(Pubkey.from_string(OWNER)), bytes(Pubkey.from_string(TOKEN_PROGRAM)),
     bytes(Pubkey.from_string(MINT))], ATA_PROGRAM)[0])
VENUE_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
SIMULATOR_ID = "agave-stateful-fork-v1"
PROVIDERS = ["rpc-a.example", "rpc-b.example"]


def canonical_digest(domain, value):
    """Independent implementation of the manifest serialisation spec."""
    encoded = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(
        f"pumppilot.execution_readiness.v1:{domain}\n".encode("utf-8")
        + encoded
    ).hexdigest()


def data_digest(label):
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def reconstruct_keys(tx_bytes, resolved):
    """Independent reconstruction of ordered message account keys."""
    message = VersionedTransaction.from_bytes(tx_bytes).message
    keys = [str(key) for key in message.account_keys]
    lookups = list(getattr(message, "address_table_lookups", ()) or ())
    writable, readonly = [], []
    for lookup in lookups:
        addresses = resolved[str(lookup.account_key)]
        writable.extend(addresses[i] for i in bytes(lookup.writable_indexes))
        readonly.extend(addresses[i] for i in bytes(lookup.readonly_indexes))
    return keys + writable + readonly


def buy_transaction_bytes(extra_account=None):
    metas = [
        AccountMeta(Pubkey.from_string(OWNER), True, True),
        AccountMeta(Pubkey.from_string(POOL), False, True),
        AccountMeta(Pubkey.from_string(MINT), False, False),
        AccountMeta(Pubkey.from_string(ATA), False, True),
        AccountMeta(Pubkey.from_string(TOKEN_PROGRAM), False, False),
    ]
    if extra_account is not None:
        metas.append(
            AccountMeta(Pubkey.from_string(extra_account), False, False))
    instruction = Instruction(
        Pubkey.from_string(VENUE_PROGRAM), b"\x01", metas)
    message = Message.new_with_blockhash(
        [instruction], OWNER_KEYPAIR.pubkey(), Hash.default())
    return bytes(VersionedTransaction(message, [OWNER_KEYPAIR]))


def sell_transaction_bytes():
    instruction = Instruction(
        Pubkey.from_string(VENUE_PROGRAM), b"\x02",
        [
            AccountMeta(Pubkey.from_string(OWNER), True, True),
            AccountMeta(Pubkey.from_string(ATA), False, True),
            AccountMeta(Pubkey.from_string(POOL), False, True),
            AccountMeta(Pubkey.from_string(MINT), False, False),
            AccountMeta(Pubkey.from_string(TOKEN_PROGRAM), False, False),
        ])
    table = AddressLookupTableAccount(
        Pubkey.from_string(TABLE_KEY),
        [Pubkey.from_string(POOL), Pubkey.from_string(MINT),
         Pubkey.from_string(TOKEN_PROGRAM)])
    message = MessageV0.try_compile(
        OWNER_KEYPAIR.pubkey(), [instruction], [table], Hash.default())
    return bytes(VersionedTransaction(message, [OWNER_KEYPAIR]))


def manifest_accounts(direction, leg_payload, phase):
    simulation = leg_payload["simulation"]
    token_raw = simulation[f"{phase}_token_raw"]
    quote = simulation[f"{phase}_quote_lamports"]
    accounts = [
        {"address": OWNER, "owner": "11111111111111111111111111111111",
         "lamports": quote, "data_sha256": data_digest("owner-account")},
        {"address": POOL, "owner": VENUE_PROGRAM,
         "lamports": 700_000_000 - quote,
         "data_sha256": data_digest(f"pool:{token_raw}:{quote}")},
        {"address": MINT, "owner": TOKEN_PROGRAM, "lamports": 1_462_000,
         "data_sha256": data_digest("mint-account")},
        {"address": TOKEN_PROGRAM,
         "owner": "NativeLoader1111111111111111111111111111111",
         "lamports": 1_461_600, "data_sha256": data_digest("token-program")},
        {"address": VENUE_PROGRAM,
         "owner": "BPFLoaderUpgradeab1e11111111111111111111111",
         "lamports": 1_461_600, "data_sha256": data_digest("venue-program")},
    ]
    ata_exists = not (
        direction == "buy" and phase == "pre"
        and leg_payload["ata"]["state"] == "create")
    if ata_exists:
        accounts.append({
            "address": leg_payload["ata"]["address"],
            "owner": TOKEN_PROGRAM, "lamports": 2_039_280,
            "data_sha256": data_digest(f"ata:{token_raw}")})
    return sorted(accounts, key=lambda account: account["address"])


def build_manifest(payload, tx_bytes, resolved):
    manifest_legs = {}
    program_ids = sorted([VENUE_PROGRAM, TOKEN_PROGRAM])
    for direction in ("buy", "sell"):
        leg_payload = payload[direction]
        simulation = leg_payload["simulation"]
        schedule = leg_payload["fee_schedule"]
        raw = tx_bytes[direction]
        tx_digest = hashlib.sha256(raw).hexdigest()
        route = {
            "direction": direction,
            "venue_id": "pump_fun",
            "pool_id": POOL,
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
        simulation["pre_state_sha256"] = canonical_digest(
            "account_state", pre_accounts)
        simulation["post_state_sha256"] = canonical_digest(
            "account_state", post_accounts)
        schedule["account_digest"] = schedule_digest
        simulation["fee_schedule_digest"] = schedule_digest
        manifest_legs[direction] = {
            "transaction_bytes_base64": base64.b64encode(raw).decode("ascii"),
            "route": route,
            "pre_accounts": pre_accounts,
            "post_accounts": post_accounts,
            "fee_schedule": manifest_schedule,
            "transaction_account_keys": reconstruct_keys(
                raw, resolved[direction]),
            "resolved_lookup_tables": resolved[direction],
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
            "venue_id": "pump_fun",
            "pool_id": POOL,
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
        "transaction_sha256": "a" * 64,
        "observed_at": NOW,
        "blockhash": {
            "checked": True,
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": list(PROVIDERS),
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
            "provider_ids": list(PROVIDERS),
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
            "simulator_id": SIMULATOR_ID,
            "stateful_session_id": "test-stateful-session-0001",
            "stateful_context_sha256": "e" * 64,
            "stateful_trace_sha256": "f" * 64,
            "state_transition_index": 0 if buy else 1,
            "state_transition_count": 2,
            "transaction_sha256": "a" * 64,
            "route_fingerprint_sha256": "d" * 64,
            "rpc_total_fee_lamports": 15_000,
            "provider_count": 2,
            "provider_agreement": True,
            "provider_ids": list(PROVIDERS),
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


def attest(payload, *, signer_keypair=SIMULATOR_KEYPAIR,
           source_account_set_sha256=None):
    """Attach source attestations + a signed simulator attestation."""
    manifest = payload["manifest"]
    account_set = sorted(
        account["address"]
        for account in manifest["legs"]["buy"]["pre_accounts"])
    account_set_sha256 = source_account_set_sha256 or canonical_digest(
        "stateful_account_set", account_set)
    resolved = {
        direction: manifest["legs"][direction]["resolved_lookup_tables"]
        for direction in ("buy", "sell")
    }
    lookup_digest = canonical_digest("stateful_lookup_tables", resolved)
    payload["stateful_source_attestations"] = [
        {
            "provider_id": provider_id,
            "transport": "https",
            "genesis_hash": GENESIS,
            "account_set_sha256": account_set_sha256,
            "lookup_tables_sha256": lookup_digest,
            "observed_slot": slot,
            "observed_at": NOW,
        }
        for provider_id, slot in zip(PROVIDERS, (101, 102))
    ]
    buy_sim = payload["buy"]["simulation"]
    signed_payload = {
        "schema_version": 1,
        "execution_environment": "mainnet_fork",
        "source_genesis_hash": GENESIS,
        "stateful_session_id": manifest["context"]["session_id"],
        "context_sha256": buy_sim["stateful_context_sha256"],
        "trace_sha256": buy_sim["stateful_trace_sha256"],
        "simulator_build_sha256": data_digest("simulator-build"),
        "fork_snapshot_sha256": account_set_sha256,
        "lookup_tables_sha256": lookup_digest,
        "simulator_id": SIMULATOR_ID,
        "signer_pubkey": str(signer_keypair.pubkey()),
        "observed_at": NOW.isoformat(),
    }
    signed_bytes = json.dumps(
        signed_payload, sort_keys=True, separators=(",", ":"),
        ensure_ascii=True, allow_nan=False).encode("utf-8")
    signature = signer_keypair.sign_message(signed_bytes)
    payload["stateful_simulator_attestation"] = {
        **signed_payload, "signature_base58": str(signature)}
    return payload


def evidence():
    payload = {
        "cluster": "mainnet-beta",
        "genesis_hash": GENESIS,
        "providers": [
            {"provider_id": provider_id, "genesis_hash": GENESIS,
             "transport": "https"}
            for provider_id in PROVIDERS
        ],
        "mint": MINT,
        "owner": OWNER,
        "buy": leg("buy"),
        "sell": leg("sell"),
    }
    tx_bytes = {"buy": buy_transaction_bytes(), "sell": sell_transaction_bytes()}
    resolved = {
        "buy": {},
        "sell": {TABLE_KEY: [POOL, MINT, TOKEN_PROGRAM]},
    }
    build_manifest(payload, tx_bytes, resolved)
    return attest(payload)


def assess(payload, **kwargs):
    kwargs.setdefault("now", NOW)
    kwargs.setdefault("trusted_simulator_pubkey", TRUSTED_SIMULATOR)
    return assess_mainnet_execution_evidence(payload, **kwargs)


class MainnetExecutionEvidenceTests(unittest.TestCase):
    def test_complete_attested_evidence_is_mainnet_ready(self):
        result = assess(evidence())
        self.assertTrue(result.mainnet_execution_ready)
        self.assertFalse(result.localnet_paper_validated)
        self.assertTrue(result.fee_schedule_complete)
        self.assertEqual(result.reasons, ())
        self.assertEqual(result.buy_all_in_fees_lamports, 110_000)
        self.assertEqual(result.sell_all_in_fees_lamports, 110_000)

    def test_missing_trust_anchor_fails_closed(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(TRUSTED_SIMULATOR_PUBKEY_ENV, None)
            result = assess_mainnet_execution_evidence(
                evidence(), now=NOW, trusted_simulator_pubkey=None)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertEqual(
            result.reasons, ("stateful_simulator_trust_anchor_missing",))

    def test_env_trust_anchor_is_used_when_no_argument(self):
        with patch.dict(
                os.environ, {TRUSTED_SIMULATOR_PUBKEY_ENV: TRUSTED_SIMULATOR}):
            result = assess_mainnet_execution_evidence(
                evidence(), now=NOW, trusted_simulator_pubkey=None)
        self.assertTrue(result.mainnet_execution_ready)

    def test_untrusted_signer_fails_closed(self):
        payload = evidence()
        payload["stateful_simulator_attestation"]["signer_pubkey"] = OUTSIDER
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertIn(
            "stateful_simulator_attestation_signer_untrusted", result.reasons)

    def test_forged_signature_fails_closed(self):
        payload = attest(evidence(), signer_keypair=Keypair.from_seed(
            b"\x0d" * 32))
        # The attestation now claims the trusted signer but was signed
        # by another key: rebind the claimed signer to the anchor.
        payload["stateful_simulator_attestation"]["signer_pubkey"] = (
            TRUSTED_SIMULATOR)
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertIn(
            "stateful_simulator_attestation_signature_invalid", result.reasons)

    def test_stale_simulator_attestation_fails_closed(self):
        payload = evidence()
        attestation = payload["stateful_simulator_attestation"]
        attestation["observed_at"] = (
            NOW - timedelta(seconds=10)).isoformat()
        signed_payload = {
            key: value for key, value in attestation.items()
            if key != "signature_base58"}
        attestation["signature_base58"] = str(SIMULATOR_KEYPAIR.sign_message(
            json.dumps(signed_payload, sort_keys=True,
                       separators=(",", ":"), ensure_ascii=True,
                       allow_nan=False).encode("utf-8")))
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertIn("stateful_simulator_attestation_stale", result.reasons)

    def test_transaction_account_outside_snapshot_fails_closed(self):
        payload = {
            "cluster": "mainnet-beta",
            "genesis_hash": GENESIS,
            "providers": [
                {"provider_id": provider_id, "genesis_hash": GENESIS,
                 "transport": "https"}
                for provider_id in PROVIDERS
            ],
            "mint": MINT,
            "owner": OWNER,
            "buy": leg("buy"),
            "sell": leg("sell"),
        }
        tx_bytes = {
            "buy": buy_transaction_bytes(extra_account=OUTSIDER),
            "sell": sell_transaction_bytes(),
        }
        resolved = {"buy": {}, "sell": {TABLE_KEY: [POOL, MINT, TOKEN_PROGRAM]}}
        build_manifest(payload, tx_bytes, resolved)
        attest(payload)
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertIn(
            "buy_transaction_account_absent_from_source_snapshot",
            result.reasons)

    def test_declared_account_keys_mismatch_fails_closed(self):
        payload = evidence()
        keys = payload["manifest"]["legs"]["buy"]["transaction_account_keys"]
        keys[1], keys[2] = keys[2], keys[1]
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertIn("buy_transaction_account_keys_mismatch", result.reasons)

    def test_unresolved_lookup_table_fails_closed(self):
        payload = evidence()
        payload["manifest"]["legs"]["sell"]["resolved_lookup_tables"] = {}
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertIn(
            "sell_transaction_accounts_unverifiable", result.reasons)

    def test_source_attestation_tamper_fails_closed(self):
        payload = attest(
            evidence(), source_account_set_sha256="c" * 64)
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertIn(
            "stateful_source_attestation_account_set_mismatch", result.reasons)

    def test_localnet_evidence_never_becomes_mainnet_ready(self):
        payload = evidence()
        payload["cluster"] = "localnet"
        payload["genesis_hash"] = (
            "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG")
        result = assess(payload)
        self.assertFalse(result.mainnet_execution_ready)
        self.assertFalse(result.localnet_paper_validated)
        self.assertIn(
            "mainnet_cluster_identity_missing_or_mismatch", result.reasons)

    def test_localnet_verdict_never_elevates_to_mainnet(self):
        verdict = localnet_paper_evidence(validated=True)
        self.assertTrue(verdict.localnet_paper_validated)
        self.assertFalse(verdict.mainnet_execution_ready)

    def test_dry_shell_never_authorizes_even_with_valid_evidence(self):
        # Even with the trust anchor configured in the environment,
        # the dry shell pins "no anchor" and cannot report ready.
        with patch.dict(
                os.environ, {TRUSTED_SIMULATOR_PUBKEY_ENV: TRUSTED_SIMULATOR}):
            result = dry_stateful_evidence_assessment(evidence(), now=NOW)
        self.assertFalse(result["execution_ready"])
        self.assertFalse(result["validator_execution_ready"])
        self.assertFalse(result["mainnet_execution_ready"])
        self.assertIn(
            "stateful_simulator_trust_anchor_missing", result["reasons"])
        self.assertIn(
            "authenticated_stateful_producer_missing", result["reasons"])


if __name__ == "__main__":
    unittest.main()
