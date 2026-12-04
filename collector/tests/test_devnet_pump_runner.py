from __future__ import annotations

from uuid import uuid4

import pytest

from collector.devnet_pump_journal import validate_execution_request, validate_status_transition
from collector.devnet_pump_runner import execute_devnet_pump_swap


def _request():
    return {
        "execution_id": str(uuid4()),
        "idempotency_key": "devnet-pump-test-key-0001",
        "cluster": "devnet",
        "wallet": "11111111111111111111111111111111",
        "pool": "So11111111111111111111111111111111111111112",
        "input_mint": "So11111111111111111111111111111111111111112",
        "output_mint": "11111111111111111111111111111111",
        "input_amount_raw": "1000",
        "minimum_output_raw": "900",
        "request_evidence": {"venue": "pump", "leg": "buy"},
    }


def test_pump_devnet_journal_is_devnet_only_and_requires_exact_request_shape():
    request = _request()
    assert validate_execution_request(request) is request
    request["cluster"] = "mainnet-beta"
    with pytest.raises(ValueError, match="cluster_must_be_devnet"):
        validate_execution_request(request)


def test_pump_devnet_journal_rejects_secret_bearing_evidence():
    request = _request()
    request["request_evidence"] = {"private_key": "never-store"}
    with pytest.raises(ValueError, match="sensitive_request_evidence"):
        validate_execution_request(request)


def test_pump_devnet_journal_transition_graph_has_no_rebroadcast_path():
    validate_status_transition("simulated", "broadcast")
    validate_status_transition("broadcast", "unknown")
    with pytest.raises(ValueError, match="transition_not_allowed"):
        validate_status_transition("unknown", "broadcast")


@pytest.mark.asyncio
async def test_pump_runner_rejects_incomplete_plan_before_journal_or_signer():
    with pytest.raises(ValueError, match="unsigned_plan_incomplete"):
        await execute_devnet_pump_swap(
            None, request=_request(), unsigned_plan={},
            expected_account_id="test-account", rpc_a="https://a.example",
            rpc_b="https://b.example", confirm_devnet_execution=False,
        )


@pytest.mark.asyncio
async def test_pump_runner_rejects_quote_only_plan_before_journal_or_signer():
    plan = {
        "status": "unsigned_dual_rpc_simulated_plan",
        "cluster": "devnet",
        "signed": False,
        "simulated": True,
        "broadcast": False,
        "execution_ready": False,
        "paper_fill_created": False,
        "unsigned_transaction_base64": "AA==",
        "wallet": "11111111111111111111111111111111",
        "mint": "So11111111111111111111111111111111111111112",
        "quote_mint": "11111111111111111111111111111111",
        "curve_or_pool": "So11111111111111111111111111111111111111112",
        "venue": "pump",
        "leg": "buy",
        "amount_raw": "1000",
        "limit_amount_raw": "900",
        "input_mint": "11111111111111111111111111111111",
        "output_mint": "So11111111111111111111111111111111111111112",
        "input_amount_raw": "1000",
        "minimum_output_raw": "900",
    }
    plan["signed"] = True
    with pytest.raises(ValueError, match="plan_state_invalid"):
        await execute_devnet_pump_swap(
            None, request=_request(), unsigned_plan=plan,
            expected_account_id="test-account", rpc_a="https://a.example",
            rpc_b="https://b.example", confirm_devnet_execution=False,
        )
