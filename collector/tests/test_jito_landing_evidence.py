import asyncio
import base64
import hashlib
import json

import pytest
from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import Message
from solders.pubkey import Pubkey
from solders.keypair import Keypair
from solders.signature import Signature
from solders.system_program import ID as SYSTEM_PROGRAM_ID
from solders.transaction import VersionedTransaction

from collector.jito_experiment_scheduler import (
    build_randomized_assignment_pair, match_opportunity_candidates,
    persist_randomized_opportunity_batch,
)
from collector.jito_landing_evidence import (
    JitoLandingEvidenceError, _bundle_signatures,
    build_calibration_arm_observation, build_calibration_pair_observation,
    build_persisted_calibration_pairs,
    persist_calibration_arm_observation,
    persist_preexecution_assignment_pair,
    validate_absent_bundle_status, validate_finalized_bundle_status,
)


def signed_tx():
    payer = Keypair()
    message = Message.new_with_blockhash(
        [Instruction(SYSTEM_PROGRAM_ID, b"", [AccountMeta(payer.pubkey(), True, True)])],
        payer.pubkey(), Hash.default(),
    )
    tx = VersionedTransaction(message, [payer])
    return base64.b64encode(bytes(tx)).decode(), str(tx.signatures[0])


def test_bundle_signatures_are_derived_from_signed_transactions():
    encoded, signature = signed_tx()
    assert _bundle_signatures([encoded]) == (signature,)


def test_unsigned_and_duplicate_bundle_signatures_fail_closed():
    encoded, _ = signed_tx()
    tx = VersionedTransaction.from_bytes(base64.b64decode(encoded))
    unsigned = VersionedTransaction.populate(tx.message, [Signature.default()])
    with pytest.raises(JitoLandingEvidenceError, match="unsigned"):
        _bundle_signatures([base64.b64encode(bytes(unsigned)).decode()])
    with pytest.raises(JitoLandingEvidenceError, match="duplicate_signature"):
        _bundle_signatures([encoded, encoded])


def test_bundle_status_requires_finalized_matching_signature_set_and_slot():
    encoded, signature = signed_tx()
    payload = {"jsonrpc": "2.0", "id": 1, "result": {"value": [{
        "bundle_id": "ab" * 32, "transactions": [signature], "slot": 123,
        "confirmation_status": "finalized", "err": None,
    }]}}
    result = validate_finalized_bundle_status(
        payload, bundle_id="ab" * 32, expected_signatures=[signature],
    )
    assert result["landed"] is True and result["landed_slot"] == 123
    payload["result"]["value"][0]["confirmation_status"] = "confirmed"
    with pytest.raises(JitoLandingEvidenceError, match="not_finalized"):
        validate_finalized_bundle_status(payload, bundle_id="ab" * 32, expected_signatures=[signature])


def test_missing_or_mismatched_bundle_status_is_not_a_non_landed_proof():
    with pytest.raises(JitoLandingEvidenceError, match="not_found_unknown"):
        validate_finalized_bundle_status({"result": {"value": [None]}},
                                          bundle_id="ab" * 32, expected_signatures=["sig"])
    payload = {"result": {"value": [{
        "bundle_id": "ab" * 32, "transactions": ["other"], "slot": 123,
        "confirmation_status": "finalized", "err": None,
    }]}}
    with pytest.raises(JitoLandingEvidenceError, match="signature_set_mismatch"):
        validate_finalized_bundle_status(payload, bundle_id="ab" * 32, expected_signatures=["sig"])


def make_assignment():
    assignment = {"schema_version": 1, "assignment_id": "00000000-0000-4000-8000-000000000001",
                  "matched_pair_id": "pair-1", "opportunity_id": "opp-1",
                  "mint": "So11111111111111111111111111111111111111112",
                  "market_context_sha256": "d" * 64, "arm": "treatment",
                  "route": "jito_bundle", "region": "eu", "urgency": "normal",
                  "regime": "volatile", "assignment_method": "randomized_pre_execution",
                  "randomization_algorithm": "python_secrets_randbelow_v1",
                  "randomization_draw": 0, "randomization_candidate_a_id": "opp-1",
                  "randomization_candidate_b_id": "opp-2",
                  "observed_at_ms": 1_800_000_000_000}
    assignment["assignment_sha256"] = hashlib.sha256(json.dumps(
        assignment, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    return assignment


def test_arm_observation_requires_assignment_dual_evidence_and_sealed_all_in_outcome():
    assignment = make_assignment()
    evidence = {"landed": True, "bundle_id": "ab" * 32,
                "confirmation_status": "finalized", "dual_rpc_reconciled": True,
                "all_attempt_cost_evidence_complete": True, "evidence_sha256": "a" * 64,
                "observed_jito_tip_lamports": 100_000, "landed_slot": 123, "reconciled_at_ms": 1_800_000_000_100,
                "attempts": [{"attempt_status": "confirmed_success", "dual_rpc_reconciled": True,
                              "attempt_cost_evidence_complete": True, "provider_count": 2,
                              "signature": "sig-1", "slot": 123}]}
    sealed = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-1",
              "manifest_digest": "b" * 64, "net_lamports": 900_000}
    row = build_calibration_arm_observation(assignment, landing_evidence=evidence, sealed_outcome=sealed)
    assert row["realized_net_pnl_lamports"] == 900_000
    assert row["pnl_basis"] == "all_in_sealed_net_lamports"
    assert row["tip_lamports"] == 100_000
    sealed["all_attempts_cost_complete"] = False
    with pytest.raises(JitoLandingEvidenceError, match="sealed_outcome_not_complete"):
        build_calibration_arm_observation(assignment, landing_evidence=evidence, sealed_outcome=sealed)


def test_bundle_ack_or_status_alone_cannot_build_a_calibration_observation():
    assignment = make_assignment()
    sealed = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-1",
              "manifest_digest": "b" * 64, "net_lamports": 1}
    with pytest.raises(JitoLandingEvidenceError, match="dual_rpc_proof_missing"):
        build_calibration_arm_observation(assignment, landing_evidence={"status": "submitted"},
                                          sealed_outcome=sealed)



def make_not_landed_evidence(bundle_id=None):
    proof = {"bundle_id": bundle_id, "jito_bundle_status_absent": bundle_id is not None,
             "signatures": ["1" * 64], "last_valid_block_heights": [100],
             "recent_blockhashes": ["11111111111111111111111111111111"], "finalized_block_height_a": 101,
             "finalized_block_height_b": 102, "provider_a": "rpc-a.example",
             "provider_b": "rpc-b.example",
             "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
             "commitment": "finalized", "search_transaction_history": True,
             "status_a": [None], "status_b": [None], "checked_at_ms": 1_800_000_000_000}
    digest = hashlib.sha256(json.dumps(
        proof, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    return {"landed": False, "status": "confirmed_not_landed", "bundle_id": bundle_id,
            "dual_rpc_reconciled": True, "not_landed_proof": proof,
            "not_landed_proof_sha256": digest}


def test_assignment_digest_and_trade_binding_are_mandatory():
    assignment = make_assignment()
    evidence = make_not_landed_evidence("ab" * 32)
    sealed = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-1",
              "manifest_digest": "b" * 64, "net_lamports": 100}
    assignment["assignment_sha256"] = "0" * 64
    with pytest.raises(JitoLandingEvidenceError, match="assignment_digest_mismatch"):
        build_calibration_arm_observation(assignment, landing_evidence=evidence, sealed_outcome=sealed)
    assignment = make_assignment()
    sealed["trade_id"] = ""
    with pytest.raises(JitoLandingEvidenceError, match="sealed_outcome_not_complete"):
        build_calibration_arm_observation(assignment, landing_evidence=evidence, sealed_outcome=sealed)


def test_control_arm_assignment_is_supported():
    assignment = make_assignment()
    assignment["arm"] = "control"
    assignment["opportunity_id"] = "opp-2"
    assignment["route"] = "direct_rpc"
    assignment.pop("assignment_sha256")
    assignment["assignment_sha256"] = hashlib.sha256(json.dumps(
        assignment, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    evidence = make_not_landed_evidence()
    sealed = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-1",
              "manifest_digest": "c" * 64, "net_lamports": -10}
    row = build_calibration_arm_observation(assignment, landing_evidence=evidence, sealed_outcome=sealed)
    assert row["arm"] == "control" and row["landed"] is False



def test_matched_pair_builder_accepts_distinct_routes_and_sealed_outcomes():
    treatment = make_assignment()
    control = make_assignment()
    control.update({"assignment_id": "00000000-0000-4000-8000-000000000002", "opportunity_id": "opp-2",
                    "arm": "control", "route": "direct_rpc",
                    "observed_at_ms": 1_800_000_000_050})
    control.pop("assignment_sha256")
    control["assignment_sha256"] = hashlib.sha256(json.dumps(
        control, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    evidence = make_not_landed_evidence("ab" * 32)
    control_evidence = make_not_landed_evidence()
    sealed_t = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-1",
                "manifest_digest": "b" * 64, "net_lamports": 100}
    sealed_c = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-2",
                "manifest_digest": "c" * 64, "net_lamports": 80}
    pair = build_calibration_pair_observation(
        treatment, evidence, sealed_t, control, control_evidence, sealed_c,
    )
    assert pair["pair_id"] == "pair-1"
    assert pair["treatment_opportunity_id"] == "opp-1"
    assert pair["control_opportunity_id"] == "opp-2"
    assert pair["treatment"]["route"] == "jito_bundle"
    assert pair["control"]["route"] == "direct_rpc"



def test_bundle_absence_requires_explicit_null_status():
    validate_absent_bundle_status({"result": {"value": [None]}}, bundle_id="ab" * 32)
    with pytest.raises(JitoLandingEvidenceError, match="status_not_absent_unknown"):
        validate_absent_bundle_status({"result": {"value": []}}, bundle_id="ab" * 32)
    with pytest.raises(JitoLandingEvidenceError, match="status_not_absent_unknown"):
        validate_absent_bundle_status({"result": {"value": [{"confirmation_status": "finalized"}]}},
                                      bundle_id="ab" * 32)



class _FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeAssignmentConnection:
    def __init__(self):
        self.rows = {}

    def transaction(self):
        return _FakeTransaction()

    async def execute(self, query, *args):
        if "INSERT INTO jito_landing_experiment_assignments" not in query:
            raise AssertionError("unexpected SQL")
        keys = ("assignment_id", "matched_pair_id", "opportunity_id", "mint",
                "market_context_sha256", "arm", "route", "region", "urgency",
                "regime", "assignment_method", "randomization_algorithm",
                "randomization_draw", "randomization_candidate_a_id",
                "randomization_candidate_b_id", "observed_at_ms", "assignment_sha256")
        values = (str(args[0]), *args[1:])
        self.rows.setdefault(str(args[0]), dict(zip(keys, values)))

    async def fetchrow(self, query, *args):
        if "FROM jito_landing_experiment_assignments" not in query:
            raise AssertionError("unexpected SQL")
        return self.rows.get(str(args[0]))


def test_randomized_matched_assignment_pair_is_persisted_idempotently():
    treatment = make_assignment()
    control = make_assignment()
    control.update({"assignment_id": "00000000-0000-4000-8000-000000000002",
                    "opportunity_id": "opp-2", "arm": "control", "route": "direct_rpc",
                    "observed_at_ms": 1_800_000_000_050})
    control.pop("assignment_sha256")
    control["assignment_sha256"] = hashlib.sha256(json.dumps(
        control, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    conn = _FakeAssignmentConnection()
    first = asyncio.run(persist_preexecution_assignment_pair(conn, treatment, control))
    second = asyncio.run(persist_preexecution_assignment_pair(conn, treatment, control))
    assert first["assignments_persisted"] is True
    assert second["treatment_assignment_id"] == treatment["assignment_id"]
    assert len(conn.rows) == 2


def test_finalized_failed_direct_transaction_counts_as_landed_with_cost_evidence():
    assignment = make_assignment()
    assignment["arm"] = "control"
    # Draw 0 maps candidate A to treatment, so the control arm is
    # candidate B; the original fixture kept candidate A's opportunity
    # id and could never pass the randomization mapping check.
    assignment["opportunity_id"] = "opp-2"
    assignment["route"] = "direct_rpc"
    assignment.pop("assignment_sha256")
    assignment["assignment_sha256"] = hashlib.sha256(json.dumps(
        assignment, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    evidence = {"landed": True, "confirmation_status": "finalized",
                "dual_rpc_reconciled": True, "all_attempt_cost_evidence_complete": True,
                "evidence_sha256": "e" * 64, "observed_jito_tip_lamports": 0,
                "landed_slot": 321, "reconciled_at_ms": 1_800_000_000_100,
                "attempts": [{"attempt_status": "confirmed_failure", "dual_rpc_reconciled": True,
                              "attempt_cost_evidence_complete": True, "provider_count": 2,
                              "signature": "1" * 64, "slot": 321}]}
    sealed = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-failed",
              "manifest_digest": "f" * 64, "net_lamports": -50_000}
    row = build_calibration_arm_observation(assignment, landing_evidence=evidence, sealed_outcome=sealed)
    assert row["landed"] is True
    assert row["realized_net_pnl_lamports"] == -50_000



def test_persisted_loader_only_emits_complete_two_arm_pairs():
    common = {"matched_pair_id": "pair-db-1", "region": "eu", "urgency": "normal",
              "regime": "volatile", "mint": "So11111111111111111111111111111111111111112",
              "market_context_sha256": "d" * 64, "observation_present": True,
              "landing_status": "finalized_landed", "landed": True,
              "pnl_basis": "all_in_sealed_net_lamports"}
    treatment = {**common, "opportunity_id": "opp-t", "arm": "treatment",
                 "route": "jito_bundle", "observed_at_ms": 1_800_000_000_000,
                 "observed_jito_tip_lamports": 100_000, "realized_net_pnl_lamports": 900_000}
    control = {**common, "opportunity_id": "opp-c", "arm": "control",
               "route": "direct_rpc", "observed_at_ms": 1_800_000_000_050,
               "observed_jito_tip_lamports": 0, "realized_net_pnl_lamports": 950_000}
    pairs, incomplete = build_persisted_calibration_pairs([treatment, control])
    assert incomplete == 0 and len(pairs) == 1
    assert pairs[0]["treatment"]["pnl_basis"] == "all_in_sealed_net_lamports"
    pairs, incomplete = build_persisted_calibration_pairs([treatment, {**control, "observation_present": False}])
    assert incomplete == 1 and pairs == []


def test_landing_outcome_rejects_integer_boolean_aliases():
    assignment = make_assignment()
    evidence = make_not_landed_evidence("ab" * 32)
    evidence["landed"] = 0
    sealed = {"sealed": True, "all_attempts_cost_complete": True, "trade_id": "trade-1",
              "manifest_digest": "b" * 64, "net_lamports": 1}
    with pytest.raises(JitoLandingEvidenceError, match="boolean_outcome_invalid"):
        build_calibration_arm_observation(assignment, landing_evidence=evidence, sealed_outcome=sealed)



def _scheduler_opportunity(opportunity_id, observed_at_ms):
    return {"opportunity_id": opportunity_id,
            "mint": "So11111111111111111111111111111111111111112",
            "market_context_sha256": "d" * 64, "region": "eu",
            "urgency": "normal", "regime": "volatile",
            "observed_at_ms": observed_at_ms}


@pytest.mark.parametrize("draw,expected_treatment", [(0, "opp-a"), (1, "opp-b")])
def test_scheduler_randomizes_treatment_assignment_and_seals_draw(monkeypatch, draw, expected_treatment):
    import collector.jito_experiment_scheduler as scheduler
    monkeypatch.setattr(scheduler.secrets, "randbelow", lambda upper: draw)
    treatment, control = build_randomized_assignment_pair(
        _scheduler_opportunity("opp-a", 1_800_000_000_000),
        _scheduler_opportunity("opp-b", 1_800_000_000_250),
    )
    assert treatment["opportunity_id"] == expected_treatment
    assert treatment["arm"] == "treatment" and treatment["route"] == "jito_bundle"
    assert control["arm"] == "control" and control["route"] == "direct_rpc"
    assert treatment["randomization_draw"] == control["randomization_draw"] == draw
    assert treatment["randomization_algorithm"] == "python_secrets_randbelow_v1"
    for assignment in (treatment, control):
        digest = assignment.pop("assignment_sha256")
        assert hashlib.sha256(json.dumps(
            assignment, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest() == digest


def test_scheduler_rejects_unmatched_or_stale_opportunity_pair(monkeypatch):
    import collector.jito_experiment_scheduler as scheduler
    monkeypatch.setattr(scheduler.secrets, "randbelow", lambda upper: 0)
    a = _scheduler_opportunity("opp-a", 1_800_000_000_000)
    b = _scheduler_opportunity("opp-b", 1_800_000_002_000)
    with pytest.raises(JitoLandingEvidenceError, match="pair_timestamp_invalid"):
        build_randomized_assignment_pair(a, b)
    b["observed_at_ms"] = a["observed_at_ms"] + 100
    b["market_context_sha256"] = "e" * 64
    with pytest.raises(JitoLandingEvidenceError, match="not_matched"):
        build_randomized_assignment_pair(a, b)


def test_scheduler_persists_assignments_without_dispatch(monkeypatch):
    import collector.jito_experiment_scheduler as scheduler
    monkeypatch.setattr(scheduler.secrets, "randbelow", lambda upper: 1)
    conn = _FakeAssignmentConnection()
    result = asyncio.run(scheduler.persist_randomized_opportunity_pair(
        conn,
        _scheduler_opportunity("opp-a", 1_800_000_000_000),
        _scheduler_opportunity("opp-b", 1_800_000_000_100),
    ))
    assert result["assignments_persisted"] is True
    assert result["dispatch_performed"] is False
    assert len(conn.rows) == 2



def test_candidate_matcher_pairs_once_and_excludes_stale_candidates():
    a = _scheduler_opportunity("opp-a", 1_800_000_000_000)
    b = _scheduler_opportunity("opp-b", 1_800_000_000_400)
    c = _scheduler_opportunity("opp-c", 1_800_000_000_700)
    d = _scheduler_opportunity("opp-d", 1_800_000_003_000)
    pairs, unmatched = match_opportunity_candidates([c, a, d, b])
    assert len(pairs) == 1
    assert {pairs[0][0]["opportunity_id"], pairs[0][1]["opportunity_id"]} == {"opp-a", "opp-b"}
    assert unmatched == 2


def test_candidate_matcher_rejects_duplicate_opportunity_identity():
    a = _scheduler_opportunity("opp-a", 1_800_000_000_000)
    with pytest.raises(JitoLandingEvidenceError, match="duplicate_opportunity"):
        match_opportunity_candidates([a, dict(a)])


def test_batch_scheduler_persists_matched_pairs_without_dispatch(monkeypatch):
    import collector.jito_experiment_scheduler as scheduler
    monkeypatch.setattr(scheduler.secrets, "randbelow", lambda upper: 0)
    conn = _FakeAssignmentConnection()
    a = _scheduler_opportunity("opp-a", 1_800_000_000_000)
    b = _scheduler_opportunity("opp-b", 1_800_000_000_100)
    c = _scheduler_opportunity("opp-c", 1_800_000_000_200)
    result = asyncio.run(persist_randomized_opportunity_batch(conn, [a, b, c]))
    assert result["matched_pairs_persisted"] == 1
    assert result["unmatched_candidates"] == 1
    assert result["dispatch_performed"] is False
    assert len(conn.rows) == 2



# --- Closeout persistence: BUY request-evidence binding (migration 167) ---

import uuid as _uuid
from datetime import datetime as _datetime, timezone as _timezone


class _FakeCloseoutConnection:
    """Canned assignment/pair/sealed rows for persist_calibration_arm_observation."""

    def __init__(self, buy_request_evidence):
        treatment = make_assignment()
        created = _datetime(2026, 1, 1, tzinfo=_timezone.utc)
        base = {
            "matched_pair_id": treatment["matched_pair_id"],
            "mint": treatment["mint"],
            "market_context_sha256": treatment["market_context_sha256"],
            "region": treatment["region"],
            "urgency": treatment["urgency"],
            "regime": treatment["regime"],
            "assignment_method": treatment["assignment_method"],
            "randomization_algorithm": treatment["randomization_algorithm"],
            "randomization_draw": treatment["randomization_draw"],
            "randomization_candidate_a_id": treatment["randomization_candidate_a_id"],
            "randomization_candidate_b_id": treatment["randomization_candidate_b_id"],
            "created_at": created,
        }
        self.assignment_row = {
            **base,
            "assignment_id": _uuid.UUID(treatment["assignment_id"]),
            "opportunity_id": treatment["opportunity_id"],
            "arm": "treatment",
            "route": treatment["route"],
            "observed_at_ms": treatment["observed_at_ms"],
            "assignment_sha256": treatment["assignment_sha256"],
        }
        control_row = {
            **base,
            "assignment_id": _uuid.UUID("00000000-0000-4000-8000-000000000002"),
            "opportunity_id": "opp-2",
            "arm": "control",
            "route": "direct_rpc",
            "observed_at_ms": treatment["observed_at_ms"] + 50,
            "assignment_sha256": "0" * 64,
        }
        treatment_row = {key: self.assignment_row[key] for key in (
            "assignment_id", "opportunity_id", "mint", "market_context_sha256",
            "arm", "route", "region", "urgency", "regime",
            "randomization_algorithm", "randomization_draw",
            "randomization_candidate_a_id", "randomization_candidate_b_id",
            "observed_at_ms", "created_at",
        )}
        self.pair_rows = [treatment_row, control_row]
        self.sealed_row = {
            "trade_id": "trade-1",
            "manifest_digest": "b" * 64,
            "net_lamports": 100,
            "attempt_count": 1,
            "manifest": {},
            "buy_request_evidence": buy_request_evidence,
            "first_execution_at": _datetime(2026, 1, 2, tzinfo=_timezone.utc),
        }
        self.inserted_args = None

    def transaction(self):
        return _FakeTransaction()

    async def fetchrow(self, query, *args):
        if "live_closed_trade_outcomes" in query:
            return self.sealed_row
        if "jito_landing_experiment_observations" in query:
            inserted = self.inserted_args
            assert inserted is not None
            return {
                "trade_id": inserted[1],
                "evidence_sha256": inserted[12],
                "manifest_digest": inserted[9],
                "realized_net_pnl_lamports": inserted[7],
            }
        if "jito_landing_experiment_assignments" in query:
            return self.assignment_row
        raise AssertionError("unexpected fetchrow SQL")

    async def fetch(self, query, *args):
        if "matched_pair_id" in query:
            return self.pair_rows
        raise AssertionError("unexpected fetch SQL")

    async def execute(self, query, *args):
        if "INSERT INTO jito_landing_experiment_observations" not in query:
            raise AssertionError("unexpected execute SQL")
        self.inserted_args = args


def _correct_binding():
    assignment = make_assignment()
    return {
        "jito_experiment_assignment_id": assignment["assignment_id"],
        "opportunity_id": assignment["opportunity_id"],
        "mint": assignment["mint"],
        "market_context_sha256": assignment["market_context_sha256"],
        "route": assignment["route"],
    }


def test_closeout_persists_when_buy_request_evidence_binds_assignment():
    conn = _FakeCloseoutConnection(_correct_binding())
    evidence = make_not_landed_evidence("ab" * 32)
    evidence["reconciled_at_ms"] = 1_800_000_000_100
    row = asyncio.run(persist_calibration_arm_observation(
        conn, make_assignment(), trade_id="trade-1", landing_evidence=evidence,
    ))
    assert row["landing_status"] == "confirmed_not_landed"
    assert conn.inserted_args is not None
    assert row["evidence_sha256"] == conn.inserted_args[12]


def test_closeout_rejects_buy_without_experiment_binding():
    conn = _FakeCloseoutConnection({})
    evidence = make_not_landed_evidence("ab" * 32)
    evidence["reconciled_at_ms"] = 1_800_000_000_100
    with pytest.raises(JitoLandingEvidenceError, match="execution_binding_mismatch"):
        asyncio.run(persist_calibration_arm_observation(
            conn, make_assignment(), trade_id="trade-1", landing_evidence=evidence,
        ))
    assert conn.inserted_args is None


def test_closeout_rejects_buy_bound_to_a_different_assignment():
    binding = _correct_binding()
    binding["jito_experiment_assignment_id"] = "00000000-0000-4000-8000-000000000099"
    conn = _FakeCloseoutConnection(binding)
    evidence = make_not_landed_evidence("ab" * 32)
    evidence["reconciled_at_ms"] = 1_800_000_000_100
    with pytest.raises(JitoLandingEvidenceError, match="execution_binding_mismatch"):
        asyncio.run(persist_calibration_arm_observation(
            conn, make_assignment(), trade_id="trade-1", landing_evidence=evidence,
        ))
    assert conn.inserted_args is None
