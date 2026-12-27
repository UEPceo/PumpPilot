"""One-shot, loopback-only P0 Pump/PumpSwap round-trip acceptance runner.

The source RPC is used only to clone public program/pool accounts. The ephemeral
payer sends all setup and trade transactions only to the loopback test validator.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import signal
import tempfile
import time
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4
from urllib.parse import urlparse

import asyncpg
from solders.pubkey import Pubkey

from .local_pump_roundtrip import execute_local_pump_round_trip
from .local_validator_paper import LocalValidatorExecutionBackend
from .localnet_pump_fixture import _load_manifest, _rpc, launch_fixture
from .pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID, BUYBACK_FEE_RECIPIENT_WALLETS,
    PUMP_FEE_PROGRAM_ID, PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID,
    SYSTEM_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID, WSOL_MINT,
)
from .token2022_localnet_policy import evaluate_mint_localnet_policy


async def _require_recent_paper_entry(
    pool, account_id: UUID, mint: str, expected_decision_id: UUID | None = None,
) -> dict:
    """Require the exact newest, fresh PAPER entry decision before localnet trade."""
    async with pool.acquire() as conn:
        # Do not filter by action or age in SQL: a newer WATCH/Reject must revoke
        # any older entry decision for this account and mint.
        row = await conn.fetchrow(
            """SELECT d.decision_id,d.action,d.score,d.reasons,d.created_at,
                      (EXTRACT(EPOCH FROM (now()-d.created_at))*1000)::BIGINT AS age_ms,
                      a.paused,a.entries_frozen
               FROM paper_decisions d
               JOIN paper_accounts a ON a.account_id=d.account_id
               WHERE d.account_id=$1 AND d.mint=$2
               ORDER BY d.created_at DESC,d.decision_id DESC LIMIT 1""",
            account_id, mint,
        )
    if row is None or row["action"] not in {"EnterPaper", "EnterPaperResearch"}:
        raise RuntimeError("localnet_execution_requires_fresh_persisted_paper_entry_decision")
    if row["paused"] is not False or row["entries_frozen"] is not False:
        raise RuntimeError("localnet_execution_paper_account_paused_or_frozen")
    age_ms = row["age_ms"]
    if age_ms is None or int(age_ms) < 0 or int(age_ms) > 120_000:
        raise RuntimeError("localnet_execution_requires_fresh_persisted_paper_entry_decision")
    if expected_decision_id is not None and row["decision_id"] != expected_decision_id:
        raise RuntimeError("localnet_execution_paper_entry_decision_superseded")
    return dict(row)


async def _require_fresh_localnet_intent(
    pool, intent_id: UUID, account_id: UUID, mint: str,
    expected_venue: str, expected_route_address: str,
    expected_route_fingerprint: str,
) -> dict:
    """Revalidate immutable strategy evidence and a venue-typed localnet route."""
    if expected_venue not in {"pump", "pumpswap"}:
        raise RuntimeError("localnet_intent_venue_unsupported")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT i.*,o.action,o.observed_at_ms,o.evidence,
                      a.paused,a.entries_frozen,
                      (EXTRACT(EPOCH FROM (now()-i.created_at))*1000)::BIGINT AS age_ms
               FROM paper_localnet_candidate_intents i
               JOIN paper_strategy_observations o
                 ON o.account_id=i.account_id AND o.observation_id=i.observation_id
                AND o.mint=i.mint AND o.action=i.strategy_action
               JOIN paper_accounts a ON a.account_id=i.account_id
               WHERE i.intent_id=$1 AND i.account_id=$2 AND i.mint=$3""",
            intent_id, account_id, mint,
        )
        latest = await conn.fetchrow(
            """SELECT observation_id,action FROM paper_strategy_observations
               WHERE account_id=$1 AND mint=$2
               ORDER BY observed_at_ms DESC,created_at DESC,observation_id DESC LIMIT 1""",
            account_id, mint,
        )
    if row is None or row["status"] not in {"queued", "claimed"}:
        raise RuntimeError("localnet_intent_missing_or_not_executable")
    if row["paused"] is not False or row["entries_frozen"] is not False:
        raise RuntimeError("localnet_intent_account_paused_or_frozen")
    if latest is None or latest["observation_id"] != row["observation_id"] or latest["action"] not in {"EnterPaper", "EnterPaperResearch"}:
        raise RuntimeError("localnet_intent_strategy_observation_superseded")
    if row["action"] not in {"EnterPaper", "EnterPaperResearch"}:
        raise RuntimeError("localnet_intent_strategy_action_not_authorized")
    if row["age_ms"] is None or int(row["age_ms"]) < 0 or int(row["age_ms"]) > 120_000:
        raise RuntimeError("localnet_intent_stale_or_future")
    now_ms = int(time.time() * 1000)
    route_age = now_ms - int(row["route_observed_at_ms"])
    observation_age = now_ms - int(row["observed_at_ms"])
    if not 0 <= route_age <= 120_000 or not 0 <= observation_age <= 120_000:
        raise RuntimeError("localnet_intent_route_or_observation_stale")
    if row["route_venue"] != expected_venue:
        raise RuntimeError("localnet_intent_route_venue_mismatch")
    if expected_venue == "pumpswap":
        if row["pool_address"] != expected_route_address or row["bonding_curve_address"] is not None:
            raise RuntimeError("localnet_intent_route_identity_mismatch")
        route_address = row["pool_address"]
        route = None
    else:
        if row["pool_address"] is not None or row["bonding_curve_address"] != expected_route_address:
            raise RuntimeError("localnet_intent_route_identity_mismatch")
        try:
            expected_pda = str(Pubkey.find_program_address(
                [b"bonding-curve", bytes(Pubkey.from_string(mint))], PUMP_PROGRAM_ID,
            )[0])
        except Exception:
            raise RuntimeError("localnet_intent_pump_mint_invalid") from None
        if expected_pda != expected_route_address:
            raise RuntimeError("localnet_intent_bonding_curve_pda_mismatch")
        route_address = row["bonding_curve_address"]
        route = None
    computed_route_fingerprint = hashlib.sha256(
        f"{mint}|{expected_venue}|{route_address}|{row['route_slot']}|{row['route_observed_at_ms']}|{row['quote_input_raw']}|{row['buy_token_amount_raw']}|{row['minimum_buy_token_raw']}|{row['minimum_sell_quote_raw']}".encode()
    ).hexdigest()
    if (row["route_fingerprint_sha256"].strip() != expected_route_fingerprint
            or computed_route_fingerprint != expected_route_fingerprint):
        raise RuntimeError("localnet_intent_route_fingerprint_mismatch")
    envelope_text = row["strategy_input_envelope"]
    if hashlib.sha256(envelope_text.encode("utf-8")).hexdigest() != row["strategy_input_digest"].strip():
        raise RuntimeError("localnet_intent_strategy_input_digest_mismatch")
    envelope = json.loads(envelope_text)
    envelope_generated_at_ms = envelope.get("generated_at_ms")
    envelope_age_ms = now_ms - envelope_generated_at_ms if isinstance(envelope_generated_at_ms, int) else -1
    if (envelope.get("schema_version") != 1 or envelope.get("mint") != mint
            or isinstance(envelope_generated_at_ms, bool)
            or not isinstance(envelope_generated_at_ms, int)
            or not 0 <= envelope_age_ms <= 120_000
            or not isinstance(envelope.get("parts"), dict)
            or not isinstance(envelope.get("provenance"), list)):
        raise RuntimeError("localnet_intent_strategy_input_identity_mismatch")
    evidence = row["evidence"]
    if isinstance(evidence, str):
        evidence = json.loads(evidence)
    if not isinstance(evidence, dict):
        raise RuntimeError("localnet_intent_observation_evidence_missing")
    if expected_venue == "pumpswap":
        route = evidence.get("pumpfun_pumpswap_quote")
        quote = route.get("quote") if isinstance(route, dict) else None
        fee_provenance = route.get("fee_provenance") if isinstance(route, dict) else None
        if (not isinstance(route, dict) or route.get("source") != "pumpfun_pumpswap_dual_rpc"
                or route.get("pool_address") != route_address
                or int(route.get("slot") or 0) != int(row["route_slot"])
                or int(route.get("quote_input_raw") or 0) != int(row["quote_input_raw"])
                or int(route.get("observed_at_ms") or 0) != int(row["route_observed_at_ms"])
                or not isinstance(fee_provenance, dict)
                or fee_provenance.get("base_mint_owner") not in (
                    str(TOKEN_PROGRAM_ID), str(TOKEN_2022_PROGRAM_ID))
                or abs(int(fee_provenance.get("provider_a_slot") or 0) - int(row["route_slot"])) > 2
                or abs(int(fee_provenance.get("provider_b_slot") or 0) - int(row["route_slot"])) > 2
                or not isinstance(quote, dict)
                or quote.get("costs_complete") is not True
                or int(quote.get("quote_input_raw") or 0) != int(row["quote_input_raw"])
                or int(quote.get("buy_base_gross_raw") or 0) != int(row["buy_token_amount_raw"])
                or int(quote.get("base_received_raw") or 0) != int(row["minimum_buy_token_raw"])
                or int(quote.get("sell_quote_net_raw") or 0) != int(row["minimum_sell_quote_raw"])
                # Batch 51: transfer fees are no longer required to be
                # zero; the quote's own fee arithmetic must be internally
                # consistent (gross - buy fee = received, received -
                # sell fee = delivered to pool). A broken identity means
                # the evidence cannot be trusted for exact-quantity
                # execution, whatever the token program is.
                or int(quote.get("buy_base_gross_raw") or 0)
                    - int(quote.get("buy_transfer_fee_raw") or 0)
                    != int(quote.get("base_received_raw") or 0)
                or int(quote.get("base_received_raw") or 0)
                    - int(quote.get("sell_transfer_fee_raw") or 0)
                    != int(quote.get("base_delivered_to_pool_raw") or 0)):
            raise RuntimeError("localnet_intent_observation_route_mismatch")
    else:
        route = evidence.get("pumpfun_curve_quote")
        net_quote = route.get("net_quote") if isinstance(route, dict) else None
        chain_costs = net_quote.get("chain_costs") if isinstance(net_quote, dict) else None
        if (not isinstance(route, dict)
                or route.get("source") != "pumpfun_bonding_curve_onchain_rpc"
                or route.get("curve_address") != route_address
                or int(route.get("slot") or 0) != int(row["route_slot"])
                or int(route.get("observed_at_ms") or 0) != int(row["route_observed_at_ms"])
                or route.get("provider_quorum") is not True
                or route.get("fee_schedule_complete") is not True
                or not isinstance(net_quote, dict)
                or net_quote.get("venue") != "pump_bonding_curve"
                or int(net_quote.get("quote_input_lamports") or 0) != int(row["quote_input_raw"])
                or int(net_quote.get("tokens_received_raw") or 0) != int(row["minimum_buy_token_raw"])
                or int(net_quote.get("sell_quote_net_lamports") or 0) != int(row["minimum_sell_quote_raw"])
                or not isinstance(chain_costs, dict)
                or chain_costs.get("complete") is not False
                or net_quote.get("execution_ready") is not False):
            raise RuntimeError("localnet_intent_pump_curve_net_quote_mismatch")
        if int(route.get("quote_size_lamports") or 0) != int(row["quote_input_raw"]):
            raise RuntimeError("localnet_intent_pump_curve_quote_size_mismatch")
        if int(net_quote.get("buy_tokens_gross_raw") or 0) != int(row["buy_token_amount_raw"]):
            raise RuntimeError("localnet_intent_pump_curve_buy_amount_mismatch")
        if int(net_quote.get("tokens_delivered_to_curve_raw") or 0) <= 0:
            raise RuntimeError("localnet_intent_pump_curve_sell_amount_invalid")
    return dict(row)


async def _verify_ledger(pool, account_id: UUID, round_trip_id: str, mint: str,
                         expected_token_quantity: Decimal, timeout_seconds: int) -> dict:
    buy_key, sell_key = f"{round_trip_id}:buy", f"{round_trip_id}:sell"
    deadline = time.monotonic() + timeout_seconds
    last_state: dict = {}
    while time.monotonic() < deadline:
        async with pool.acquire() as conn:
            journal = await conn.fetch(
                """SELECT leg,status,signature,final_evidence
                   FROM paper_local_executions
                   WHERE request_evidence->>'paper_account_id'=$1::text
                     AND idempotency_key IN ($2,$3)
                   ORDER BY leg""",
                str(account_id), buy_key, sell_key,
            )
            orders = await conn.fetch(
                """SELECT idempotency_key,status
                   FROM paper_order_requests
                   WHERE account_id=$1 AND idempotency_key IN ($2,$3)
                   ORDER BY idempotency_key""",
                account_id, buy_key, sell_key,
            )
            fills = await conn.fetch(
                """SELECT f.side,f.token_quantity::text AS token_quantity,
                          f.fee_sol::text AS fee_sol,
                          f.realized_net_pnl_sol::text AS realized_net_pnl_sol
                   FROM paper_fills f
                   JOIN paper_order_requests r ON r.idempotency_key=f.idempotency_key
                   WHERE r.account_id=$1 AND f.position_id=$2
                   ORDER BY f.side""",
                account_id, round_trip_id,
            )
            outcome = await conn.fetchrow(
                """SELECT net_return_fraction::text AS net_return_fraction,closed_at
                   FROM paper_edge_outcomes WHERE account_id=$1 AND position_id=$2""",
                account_id, round_trip_id,
            )
            score = await conn.fetchrow(
                """SELECT profit_score,grade,net_pnl_sol::text AS net_pnl_sol
                   FROM paper_trade_scores WHERE account_id=$1 AND position_id=$2""",
                account_id, round_trip_id,
            )
            outcome_count = await conn.fetchval(
                "SELECT count(*) FROM paper_edge_outcomes WHERE account_id=$1 AND position_id=$2",
                account_id, round_trip_id,
            )
            score_count = await conn.fetchval(
                "SELECT count(*) FROM paper_trade_scores WHERE account_id=$1 AND position_id=$2",
                account_id, round_trip_id,
            )
            position = await conn.fetchrow(
                """SELECT status,remaining_token_quantity::text AS remaining_token_quantity,
                          realized_net_pnl_sol::text AS realized_net_pnl_sol
                   FROM paper_positions WHERE account_id=$1 AND position_id=$2""",
                account_id, round_trip_id,
            )
            decision = await conn.fetchrow(
                """SELECT action,score,reasons
                   FROM paper_decisions WHERE account_id=$1 AND mint=$2
                   ORDER BY created_at DESC LIMIT 1""",
                account_id, mint,
            )
        last_state = {
            "journal_rows": len(journal),
            "journal_statuses": [row["status"] for row in journal],
            "filled_order_requests": len([row for row in orders if row["status"] == "filled"]),
            "fills": [dict(row) for row in fills],
            "closed_outcomes": outcome_count,
            "trade_scores": score_count,
            "position": dict(position) if position else None,
            "latest_decision": dict(decision) if decision else None,
        }
        if (len(journal) == 2 and all(row["status"] == "reconciled" for row in journal)
                and len(orders) == 2 and all(row["status"] == "filled" for row in orders)
                and len(fills) == 2 and {row["side"] for row in fills} == {"buy", "sell"}
                and abs(Decimal(fills[0]["token_quantity"]) - expected_token_quantity) <= Decimal("1e-12")
                and abs(Decimal(fills[1]["token_quantity"]) - expected_token_quantity) <= Decimal("1e-12")
                and outcome is not None and score is not None
                and outcome_count == 1 and score_count == 1
                and position is not None and position["status"] == "closed"
                and Decimal(position["remaining_token_quantity"]) == 0
                and Decimal(position["realized_net_pnl_sol"]) == Decimal(score["net_pnl_sol"])):
            return {
                "status": "P0_LOCALNET_LEDGER_ACCEPTED",
                "account_id": str(account_id),
                "round_trip_id": round_trip_id,
                **last_state,
            }
        await asyncio.sleep(2)
    raise TimeoutError("p0_localnet_ledger_acceptance_timeout:" + json.dumps(last_state, default=str))


async def _verify_existing_ledger(pool, account_id: UUID, round_trip_id: str) -> dict:
    buy_key, sell_key = f"{round_trip_id}:buy", f"{round_trip_id}:sell"
    async with pool.acquire() as conn:
        journal = await conn.fetch(
            """SELECT leg,status,signature FROM paper_local_executions
               WHERE request_evidence->>'paper_account_id'=$1::text
                 AND idempotency_key IN ($2,$3) ORDER BY leg""",
            str(account_id), buy_key, sell_key,
        )
        orders = await conn.fetch(
            """SELECT idempotency_key,status FROM paper_order_requests
               WHERE account_id=$1 AND idempotency_key IN ($2,$3)""",
            account_id, buy_key, sell_key,
        )
        fills = await conn.fetch(
            """SELECT f.side,f.token_quantity::text AS token_quantity,
                      f.fee_sol::text AS fee_sol,
                      f.realized_net_pnl_sol::text AS realized_net_pnl_sol
               FROM paper_fills f
               JOIN paper_order_requests r ON r.idempotency_key=f.idempotency_key
               WHERE r.account_id=$1 AND f.position_id=$2 ORDER BY f.side""",
            account_id, round_trip_id,
        )
        outcome = await conn.fetchrow(
            """SELECT net_return_fraction::text AS net_return_fraction,closed_at
               FROM paper_edge_outcomes WHERE account_id=$1 AND position_id=$2""",
            account_id, round_trip_id,
        )
        score = await conn.fetchrow(
            """SELECT profit_score,grade,net_pnl_sol::text AS net_pnl_sol
               FROM paper_trade_scores WHERE account_id=$1 AND position_id=$2""",
            account_id, round_trip_id,
        )
        outcome_count = await conn.fetchval(
            "SELECT count(*) FROM paper_edge_outcomes WHERE account_id=$1 AND position_id=$2",
            account_id, round_trip_id,
        )
        score_count = await conn.fetchval(
            "SELECT count(*) FROM paper_trade_scores WHERE account_id=$1 AND position_id=$2",
            account_id, round_trip_id,
        )
        position = await conn.fetchrow(
            """SELECT status,remaining_token_quantity::text AS remaining_token_quantity,
                      realized_net_pnl_sol::text AS realized_net_pnl_sol
               FROM paper_positions WHERE account_id=$1 AND position_id=$2""",
            account_id, round_trip_id,
        )
    valid = (
        len(journal) == 2 and {row["leg"] for row in journal} == {"buy", "sell"}
        and all(row["status"] == "reconciled" and row["signature"] for row in journal)
        and len(orders) == 2 and all(row["status"] == "filled" for row in orders)
        and len(fills) == 2 and {row["side"] for row in fills} == {"buy", "sell"}
        and Decimal(fills[0]["token_quantity"]) == Decimal(fills[1]["token_quantity"])
        and outcome is not None and score is not None
        and outcome_count == 1 and score_count == 1
        and position is not None and position["status"] == "closed"
        and Decimal(position["remaining_token_quantity"]) == 0
        and Decimal(position["realized_net_pnl_sol"]) == Decimal(score["net_pnl_sol"])
    )
    if not valid:
        raise RuntimeError("p0_restart_recovery_not_verified:" + json.dumps({
            "journal": [dict(row) for row in journal],
            "orders": [dict(row) for row in orders],
            "fills": [dict(row) for row in fills],
            "outcome": dict(outcome) if outcome else None,
            "score": dict(score) if score else None,
            "position": dict(position) if position else None,
        }, default=str))
    return {
        "status": "P0_RESTART_RECOVERY_VERIFIED",
        "account_id": str(account_id),
        "round_trip_id": round_trip_id,
        "journal_rows": len(journal),
        "filled_order_requests": len(orders),
        "fills": [dict(row) for row in fills],
        "closed_outcomes": outcome_count,
        "trade_scores": score_count,
        "position": dict(position),
        "score": dict(score),
    }


async def _verify_buy_committed(pool, account_id: UUID, round_trip_id: str) -> dict:
    buy_key, sell_key = f"{round_trip_id}:buy", f"{round_trip_id}:sell"
    async with pool.acquire() as conn:
        journal = await conn.fetch(
            """SELECT leg,status,signature FROM paper_local_executions
               WHERE request_evidence->>'paper_account_id'=$1::text
                 AND idempotency_key IN ($2,$3) ORDER BY leg""",
            str(account_id), buy_key, sell_key,
        )
        orders = await conn.fetch(
            """SELECT idempotency_key,side,status FROM paper_order_requests
               WHERE account_id=$1 AND idempotency_key IN ($2,$3)""",
            account_id, buy_key, sell_key,
        )
        fills = await conn.fetch(
            """SELECT f.side,f.token_quantity::text AS token_quantity
               FROM paper_fills f
               JOIN paper_order_requests r ON r.idempotency_key=f.idempotency_key
               WHERE r.account_id=$1 AND f.position_id=$2""",
            account_id, round_trip_id,
        )
        position = await conn.fetchrow(
            """SELECT status,remaining_token_quantity::text AS remaining_token_quantity
               FROM paper_positions WHERE account_id=$1 AND position_id=$2""",
            account_id, round_trip_id,
        )
        outcome_count = await conn.fetchval(
            "SELECT count(*) FROM paper_edge_outcomes WHERE account_id=$1 AND position_id=$2",
            account_id, round_trip_id,
        )
        score_count = await conn.fetchval(
            "SELECT count(*) FROM paper_trade_scores WHERE account_id=$1 AND position_id=$2",
            account_id, round_trip_id,
        )
    valid = (
        len(journal) == 2 and {row["leg"] for row in journal} == {"buy", "sell"}
        and all(row["status"] == "reconciled" and row["signature"] for row in journal)
        and len(orders) == 1 and orders[0]["idempotency_key"] == buy_key
        and orders[0]["side"] == "buy" and orders[0]["status"] == "filled"
        and len(fills) == 1 and fills[0]["side"] == "buy"
        and position is not None and position["status"] == "open"
        and Decimal(position["remaining_token_quantity"]) == Decimal(fills[0]["token_quantity"])
        and outcome_count == 0 and score_count == 0
    )
    if not valid:
        raise RuntimeError("p0_buy_commit_failpoint_not_verified:" + json.dumps({
            "journal": [dict(row) for row in journal],
            "orders": [dict(row) for row in orders],
            "fills": [dict(row) for row in fills],
            "position": dict(position) if position else None,
            "closed_outcomes": outcome_count, "trade_scores": score_count,
        }, default=str))
    return {
        "status": "P0_BUY_COMMIT_ONLY_VERIFIED",
        "account_id": str(account_id), "round_trip_id": round_trip_id,
        "journal_rows": len(journal), "filled_order_requests": 1,
        "fills": [dict(row) for row in fills],
        "open_position": dict(position),
        "closed_outcomes": outcome_count, "trade_scores": score_count,
    }


async def _auto_pumpswap_manifest(
    pool, mint: str | None = None, expected_pool: str | None = None,
    expected_route_slot: int | None = None,
) -> tuple[Path, dict]:
    """Select a fresh SOL-quoted PumpSwap pool for the exact mint and verify owners."""
    source_rpc = os.environ.get("PUMP_LOCALNET_SOURCE_RPC", "").strip()
    if not source_rpc.startswith("https://"):
        raise RuntimeError("PUMP_LOCALNET_SOURCE_RPC_must_be_https_for_auto_manifest")
    async with pool.acquire() as conn:
        candidates = await conn.fetch(
            """SELECT token_mint,pair_address,quote_token_address,
                      liquidity_quote::text AS liquidity_quote,
                      liquidity_usd::text AS liquidity_usd,observed_at
               FROM collector_market_snapshots
               WHERE dex_id='pumpswap' AND target_is_base=TRUE
                 AND quote_token_address=$1
                 AND token_mint=base_token_address
                 AND observed_at >= now()-interval '120 seconds'
                 AND observed_at <= now()
                 AND liquidity_quote >= 0.05
                 AND liquidity_usd >= 50
                 AND ($2::text IS NULL OR token_mint=$2)
                 AND ($3::text IS NULL OR pair_address=$3)
               ORDER BY liquidity_usd DESC,observed_at DESC
               LIMIT 20""",
            str(WSOL_MINT), mint, expected_pool,
        )
    if not candidates:
        raise RuntimeError("no_fresh_sol_quoted_pumpswap_pool_in_neon_last_120s")

    for row in candidates:
        try:
            pool_info, mint_info, quote_info = await asyncio.gather(
                asyncio.to_thread(_rpc, source_rpc, "getAccountInfo", [
                    row["pair_address"], {"encoding": "base64", "commitment": "confirmed"},
                ]),
                asyncio.to_thread(_rpc, source_rpc, "getAccountInfo", [
                    row["token_mint"], {"encoding": "base64", "commitment": "confirmed"},
                ]),
                asyncio.to_thread(_rpc, source_rpc, "getAccountInfo", [
                    str(WSOL_MINT), {"encoding": "base64", "commitment": "confirmed"},
                ]),
            )
            pool_account = pool_info.get("value") if isinstance(pool_info, dict) else None
            mint_account = mint_info.get("value") if isinstance(mint_info, dict) else None
            quote_account = quote_info.get("value") if isinstance(quote_info, dict) else None
            source_context_slots = [
                info.get("context", {}).get("slot") if isinstance(info, dict) else None
                for info in (pool_info, mint_info, quote_info)
            ]
            if any(isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0
                   for slot in source_context_slots):
                continue
            if expected_route_slot is not None and any(
                slot < expected_route_slot for slot in source_context_slots
            ):
                continue
            if not pool_account or pool_account.get("owner") != str(PUMPSWAP_PROGRAM_ID):
                continue
            # Batch 51: Token-2022 base mints are admissible when their
            # exact source-RPC bytes pass the localnet extension policy;
            # anything else (unknown program, unparseable or unlisted
            # extensions) keeps the candidate skipped, fail-closed.
            mint_owner = mint_account.get("owner") if mint_account else None
            if mint_owner not in (str(TOKEN_PROGRAM_ID), str(TOKEN_2022_PROGRAM_ID)):
                continue
            mint_data = mint_account.get("data") if mint_account else None
            mint_encoded = mint_data[0] if isinstance(mint_data, list) and mint_data else ""
            try:
                mint_raw = __import__("base64").b64decode(mint_encoded, validate=True)
            except Exception:
                continue
            mint_policy = evaluate_mint_localnet_policy(mint_owner, mint_raw)
            if not mint_policy.supported:
                continue
            if not quote_account or quote_account.get("owner") != str(TOKEN_PROGRAM_ID):
                continue
            if not isinstance(pool_account.get("data"), list) or not pool_account["data"][0]:
                continue
            manifest = {
                "venue": "pumpswap",
                "buyback_fee_recipient_wallet": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
                "accounts": {
                    "pool": row["pair_address"],
                    "base_mint": row["token_mint"],
                    "quote_mint": str(WSOL_MINT),
                    "base_token_program": mint_owner,
                    "quote_token_program": str(TOKEN_PROGRAM_ID),
                },
            }
            with tempfile.NamedTemporaryFile(
                mode="w", suffix=".json", prefix="pumppilot-p0-", delete=False,
                encoding="utf-8",
            ) as handle:
                json.dump(manifest, handle, sort_keys=True)
                manifest_path = Path(handle.name)
            selected = {
                "pool": row["pair_address"], "mint": row["token_mint"],
                "liquidity_quote": row["liquidity_quote"],
                "liquidity_usd": row["liquidity_usd"],
                "snapshot_observed_at": row["observed_at"].isoformat(),
                "source_context_slot_min": min(source_context_slots),
                "source_context_slot_max": max(source_context_slots),
                "pool_owner_verified": True,
                "legacy_spl_token_verified": mint_owner == str(TOKEN_PROGRAM_ID),
                "base_token_program": mint_owner,
                "mint_localnet_policy": mint_policy.reason,
            }
            return manifest_path, selected
        except Exception:
            continue
    raise RuntimeError("no_fresh_pumpswap_pool_passed_onchain_owner_and_token_policy_checks")


async def _auto_pump_manifest(
    mint: str, expected_curve: str | None = None,
    expected_route_slot: int | None = None,
) -> tuple[Path, dict]:
    """Build a Pump manifest only after exact account-state quorum from RPC A/B."""
    provider_a = os.environ.get("SOLANA_PROVIDER_A_HTTP", "").strip()
    provider_b = os.environ.get("SOLANA_PROVIDER_B_HTTP", "").strip()
    source_rpc = os.environ.get("PUMP_LOCALNET_SOURCE_RPC", provider_a).strip()
    if not provider_a.startswith("https://") or not provider_b.startswith("https://"):
        raise RuntimeError("pump_curve_manifest_requires_two_https_rpc_providers")
    if urlparse(provider_a).hostname == urlparse(provider_b).hostname:
        raise RuntimeError("pump_curve_manifest_rpc_providers_not_independent")
    if source_rpc != provider_a:
        raise RuntimeError("pump_curve_manifest_clone_source_must_match_provider_a")
    bearer_a = os.environ.get("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip() or None
    bearer_b = os.environ.get("SOLANA_PROVIDER_B_BEARER_TOKEN", "").strip() or None
    try:
        mint_key = Pubkey.from_string(mint)
    except Exception:
        raise RuntimeError("pump_curve_manifest_mint_invalid") from None
    curve_key = Pubkey.find_program_address(
        [b"bonding-curve", bytes(mint_key)], PUMP_PROGRAM_ID,
    )[0]
    curve = str(curve_key)
    if expected_curve is not None and curve != expected_curve:
        raise RuntimeError("pump_curve_manifest_expected_curve_mismatch")
    global_key = Pubkey.find_program_address([b"global"], PUMP_PROGRAM_ID)[0]
    fee_config_key = Pubkey.find_program_address(
        [b"fee_config", bytes(PUMP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID,
    )[0]
    event_key = Pubkey.find_program_address([b"__event_authority"], PUMP_PROGRAM_ID)[0]
    # Batch 54: the curve's base vault ATA is derived with the mint's own
    # token program. Modern Pump launches are Token-2022 mints, whose
    # vault lives at the Token-2022 derivation; the classic derivation is
    # a different address. Both candidates are fetched in the same dual
    # batch and only the one matching the quorum-verified mint owner is
    # itself verified; the other is ignored entirely.
    curve_base_ata_classic = Pubkey.find_program_address(
        [bytes(curve_key), bytes(TOKEN_PROGRAM_ID), bytes(mint_key)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]
    curve_base_ata_token2022 = Pubkey.find_program_address(
        [bytes(curve_key), bytes(TOKEN_2022_PROGRAM_ID), bytes(mint_key)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]
    curve_quote_ata = Pubkey.find_program_address(
        [bytes(curve_key), bytes(TOKEN_PROGRAM_ID), bytes(WSOL_MINT)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]
    addresses = (
        mint, curve, str(WSOL_MINT), str(global_key), str(fee_config_key),
        str(event_key), str(curve_base_ata_classic), str(curve_base_ata_token2022),
        str(curve_quote_ata),
    )
    # Fixed accounts verified for every mint; the base vault ATA (index
    # 6 or 7) is verified separately once the mint's program is known,
    # and the curve quote ATA (index 8) is verified separately because
    # it legitimately does not exist before graduation.
    fixed_indices = (0, 1, 2, 3, 4, 5)

    # Batch 56: one bounded slot-alignment round, mirroring the
    # batch-48 pin in pump_fee_evidence.fetch_dual_rpc_account_batch.
    # The nine per-account reads per provider are granted seconds
    # apart by the free-tier queues, so a first pass can fail only on
    # slot geometry (per-account gap, global skew, route freshness)
    # or on bytes that differ at differing slots: timing, not
    # disagreement. The final round re-reads BOTH providers with
    # every read pinned at minContextSlot=max(slots observed), and
    # the identical bars judge it (byte identity, per-account gap
    # <= 2, global skew <= 2, route freshness). Bytes that differ at
    # the SAME slot, owner mismatches and missing accounts are never
    # retried into agreement.
    class _SlotSkew(Exception):
        """First-pass failure class the pinned re-read may resolve."""

        def __init__(self, reason: str):
            super().__init__(reason)
            self.reason = reason

    class _PinnedContextBehind(Exception):
        """One provider cannot yet serve the pinned slot."""

    async def fetch_provider(url: str, bearer: str | None,
                             min_context_slot: int | None = None):
        config = {"encoding": "base64", "commitment": "confirmed"}
        if min_context_slot is not None:
            config["minContextSlot"] = min_context_slot
        try:
            return await asyncio.gather(*(
                asyncio.to_thread(
                    _rpc, url, "getAccountInfo", [address, config], bearer,
                )
                for address in addresses
            ))
        except RuntimeError as error:
            if min_context_slot is not None and str(error).startswith(
                    "fixture_rpc_getAccountInfo_failed"):
                # An RPC error payload on a pinned read is the
                # canonical context-behind answer (-32016: minimum
                # context slot has not been reached).
                raise _PinnedContextBehind() from None
            raise

    async def fetch_all(min_context_slot: int | None = None):
        try:
            return await asyncio.gather(
                fetch_provider(provider_a, bearer_a, min_context_slot),
                fetch_provider(provider_b, bearer_b, min_context_slot),
            )
        except _PinnedContextBehind:
            raise
        except Exception:
            raise RuntimeError(
                "pump_curve_manifest_dual_rpc_verification_failed") from None

    def _verify_and_build(provider_a_results, provider_b_results, *,
                          alignment_rounds: int, pinned_slot: int | None):
        expected_owners = {
            1: str(PUMP_PROGRAM_ID), 2: str(TOKEN_PROGRAM_ID),
            3: str(PUMP_PROGRAM_ID), 4: str(PUMP_FEE_PROGRAM_ID),
            8: str(TOKEN_PROGRAM_ID),
        }
        slots: list[int] = []
        account_values: dict[int, dict] = {}
        mint_owner: str | None = None
        mint_raw = b""

        def verify_account(index: int, owner: str | None) -> dict:
            """Exact dual-provider owner/data quorum for one fetched account.

            ``owner=None`` is the mint: both providers must agree on an owner
            in {classic SPL, Token-2022}; the extension policy is applied to
            the agreed bytes by the caller.
            """
            address = addresses[index]
            result_a, result_b = provider_a_results[index], provider_b_results[index]
            slot_a = result_a.get("context", {}).get("slot") if isinstance(result_a, dict) else None
            slot_b = result_b.get("context", {}).get("slot") if isinstance(result_b, dict) else None
            if any(isinstance(v, bool) or not isinstance(v, int) or v <= 0 for v in (slot_a, slot_b)):
                raise RuntimeError("pump_curve_manifest_dual_rpc_context_missing")
            if abs(slot_a - slot_b) > 2:
                raise _SlotSkew("pump_curve_manifest_dual_rpc_slot_disagreement")
            value_a = result_a.get("value") if isinstance(result_a, dict) else None
            value_b = result_b.get("value") if isinstance(result_b, dict) else None
            if not isinstance(value_a, dict) or not isinstance(value_b, dict):
                raise RuntimeError(f"pump_curve_manifest_account_missing:{address}")
            if owner is None and address == str(event_key):
                # The event-authority PDA is never initialized as a data
                # account: on mainnet it is System-Program owned with empty
                # data (measured 2026-12-27 on both providers). Accept that
                # exact state, or a Pump-owned account, but only under full
                # dual-provider agreement checked below.
                if value_a.get("owner") != value_b.get("owner") or value_a.get("owner") not in (
                    str(SYSTEM_PROGRAM_ID), str(PUMP_PROGRAM_ID),
                ):
                    raise RuntimeError("pump_curve_manifest_event_authority_owner_mismatch")
            elif owner is None:
                if value_a.get("owner") != value_b.get("owner") or value_a.get("owner") not in (
                    str(TOKEN_PROGRAM_ID), str(TOKEN_2022_PROGRAM_ID),
                ):
                    raise RuntimeError("pump_curve_manifest_mint_token_program_unsupported")
            elif value_a.get("owner") != owner or value_b.get("owner") != owner:
                if address == curve:
                    raise RuntimeError("pump_curve_manifest_bonding_curve_owner_mismatch")
                if address == str(WSOL_MINT):
                    raise RuntimeError("pump_curve_manifest_wsol_owner_mismatch")
                if address == str(global_key):
                    raise RuntimeError("pump_curve_manifest_global_owner_mismatch")
                if address == str(fee_config_key):
                    raise RuntimeError("pump_curve_manifest_fee_config_owner_mismatch")
                if address == str(event_key):
                    raise RuntimeError("pump_curve_manifest_event_authority_owner_mismatch")
                raise RuntimeError(f"pump_curve_manifest_vault_owner_mismatch:{address}")
            if value_a.get("data") != value_b.get("data"):
                if slot_a != slot_b:
                    raise _SlotSkew(
                        f"pump_curve_manifest_account_quorum_mismatch:{address}")
                raise RuntimeError(f"pump_curve_manifest_account_quorum_mismatch:{address}")
            data = value_a.get("data")
            encoded = data[0] if isinstance(data, list) and data else ""
            try:
                raw = __import__("base64").b64decode(encoded, validate=True)
            except Exception:
                raise RuntimeError(f"pump_curve_manifest_account_data_invalid:{address}") from None
            if address != str(event_key) and not raw:
                raise RuntimeError(f"pump_curve_manifest_account_data_empty:{address}")
            if (address == str(event_key)
                    and value_a.get("owner") == str(SYSTEM_PROGRAM_ID) and raw):
                raise RuntimeError("pump_curve_manifest_event_authority_data_unexpected")
            slots.extend((slot_a, slot_b))
            account_values[index] = value_a
            return value_a

        for index in fixed_indices:
            if index == 0:
                mint_value = verify_account(0, None)
                mint_owner = mint_value.get("owner")
                mint_data = mint_value.get("data")
                mint_encoded = mint_data[0] if isinstance(mint_data, list) and mint_data else ""
                mint_raw = __import__("base64").b64decode(mint_encoded, validate=True)
            else:
                # Index 5 (event authority) passes owner=None: its real
                # mainnet state is handled inside verify_account.
                verify_account(index, expected_owners.get(index))

        # The curve's WSOL quote ATA is created only at graduation; for a
        # live bonding curve both providers must agree that it does not
        # exist (the fixture loader likewise never clones it), or, when it
        # does exist, it must pass the same owner/data quorum as any other
        # verified account. Disagreement about its existence fails closed.
        quote_ata_a = provider_a_results[8].get("value") if isinstance(provider_a_results[8], dict) else None
        quote_ata_b = provider_b_results[8].get("value") if isinstance(provider_b_results[8], dict) else None
        if quote_ata_a is None and quote_ata_b is None:
            quote_ata_present = False
        elif isinstance(quote_ata_a, dict) and isinstance(quote_ata_b, dict):
            verify_account(8, expected_owners[8])
            quote_ata_present = True
        else:
            quote_slot_a = provider_a_results[8].get("context", {}).get("slot") \
                if isinstance(provider_a_results[8], dict) else None
            quote_slot_b = provider_b_results[8].get("context", {}).get("slot") \
                if isinstance(provider_b_results[8], dict) else None
            if (isinstance(quote_slot_a, int) and not isinstance(quote_slot_a, bool)
                    and isinstance(quote_slot_b, int)
                    and not isinstance(quote_slot_b, bool)
                    and quote_slot_a != quote_slot_b):
                raise _SlotSkew(
                    f"pump_curve_manifest_account_quorum_mismatch:{addresses[8]}")
            raise RuntimeError(
                f"pump_curve_manifest_account_quorum_mismatch:{addresses[8]}")

        # Batch 54: Token-2022 curve mints are admissible when their exact
        # quorum-agreed bytes pass the same localnet extension policy as
        # PumpSwap (batch 51); anything else fails closed with the policy's
        # named reason. Classic SPL mints keep the pre-batch behaviour.
        mint_policy = evaluate_mint_localnet_policy(mint_owner, mint_raw)
        if not mint_policy.supported:
            raise RuntimeError(
                f"pump_curve_manifest_mint_policy_unsupported:{mint_policy.reason}")
        # A charging transfer fee is admissible on the curve route since
        # the batch-54 synthetic lab validated it end to end against the
        # real token program (fabricated 1% fee mint + curve on the local
        # validator): the backend measures the withheld fee on both legs
        # and reconciles it exactly against this schedule, failing closed
        # on any mismatch. Before that validation existed, this manifest
        # rejected charging mints with
        # pump_curve_manifest_token2022_transfer_fee_unvalidated.
        base_ata_index = 6 if mint_owner == str(TOKEN_PROGRAM_ID) else 7
        verify_account(base_ata_index, mint_owner)
        if max(slots) - min(slots) > 2:
            raise _SlotSkew("pump_curve_manifest_dual_rpc_global_slot_skew")
        if expected_route_slot is not None and min(slots) < expected_route_slot:
            raise _SlotSkew("pump_curve_manifest_source_older_than_route")

        curve_data = account_values[1].get("data")
        encoded_curve = curve_data[0] if isinstance(curve_data, list) and curve_data else ""
        try:
            raw_curve = __import__("base64").b64decode(encoded_curve, validate=True)
        except Exception:
            raise RuntimeError("pump_curve_manifest_bonding_curve_data_invalid") from None
        if len(raw_curve) < 206 or raw_curve[:8] != bytes.fromhex("17b7f83760d8ac60"):
            raise RuntimeError("pump_curve_manifest_bonding_curve_layout_unrecognized")
        if raw_curve[48] != 0:
            raise RuntimeError("pump_curve_manifest_curve_already_graduated")

        manifest = {
            "venue": "pump",
            "buyback_fee_recipient_wallet": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
            "accounts": {
                "base_mint": mint,
                "quote_mint": str(WSOL_MINT),
                "base_token_program": mint_owner,
                "quote_token_program": str(TOKEN_PROGRAM_ID),
            },
        }
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", prefix="pumppilot-pump-curve-", delete=False,
            encoding="utf-8",
        ) as handle:
            json.dump(manifest, handle, sort_keys=True)
            manifest_path = Path(handle.name)
        return manifest_path, {
            "curve": curve, "mint": mint, "curve_owner_verified": True,
            "legacy_spl_token_verified": mint_owner == str(TOKEN_PROGRAM_ID),
            "base_token_program": mint_owner,
            "mint_localnet_policy": mint_policy.reason,
            "curve_layout_verified": True,
            "global_pda_verified": True, "fee_config_pda_verified": True,
            "event_authority_verified": True, "curve_vault_atas_verified": True,
            "curve_quote_ata_present": quote_ata_present,
            "dual_rpc_account_state_agreement": True,
            "provider_a_slot_min": min(provider_a_results[i].get("context", {}).get("slot") for i in range(len(addresses))),
            "provider_b_slot_min": min(provider_b_results[i].get("context", {}).get("slot") for i in range(len(addresses))),
            "source_context_slot_min": min(slots), "source_context_slot_max": max(slots),
            "quote_mint": str(WSOL_MINT),
            "dual_rpc_alignment_rounds": alignment_rounds,
            "dual_rpc_pinned_slot": pinned_slot,
        }

    provider_a_results, provider_b_results = await fetch_all()
    try:
        return _verify_and_build(
            provider_a_results, provider_b_results,
            alignment_rounds=1, pinned_slot=None)
    except _SlotSkew as skew:
        observed_slots = [
            result.get("context", {}).get("slot")
            for results in (provider_a_results, provider_b_results)
            for result in results
            if isinstance(result, dict)
            and isinstance(result.get("context", {}).get("slot"), int)
            and not isinstance(result.get("context", {}).get("slot"), bool)
        ]
        if not observed_slots:
            raise RuntimeError(skew.reason) from None
        pin_slot = max(observed_slots)
        try:
            pinned_a_results, pinned_b_results = await fetch_all(pin_slot)
        except _PinnedContextBehind:
            raise RuntimeError(
                "pump_curve_manifest_dual_rpc_slot_disagreement") from None
        for results in (pinned_a_results, pinned_b_results):
            for result in results:
                slot = (result.get("context", {}).get("slot")
                        if isinstance(result, dict) else None)
                if isinstance(slot, bool) or not isinstance(slot, int) \
                        or slot < pin_slot:
                    # A provider answering behind the pin did not
                    # serve the pinned context: the canonical slot
                    # gap, not a new failure class.
                    raise RuntimeError(
                        "pump_curve_manifest_dual_rpc_slot_disagreement")
        try:
            return _verify_and_build(
                pinned_a_results, pinned_b_results,
                alignment_rounds=2, pinned_slot=pin_slot)
        except _SlotSkew as final_skew:
            raise RuntimeError(final_skew.reason) from None


async def _run(args) -> dict:
    database_url = os.environ.get("DATABASE_URL", "")
    account_value = args.paper_account_id or os.environ.get("PAPER_ACCOUNT_ID", "")
    if not database_url:
        raise RuntimeError("DATABASE_URL_required")
    try:
        account_id = UUID(account_value)
    except (ValueError, TypeError):
        raise RuntimeError("PAPER_ACCOUNT_ID_must_be_an_existing_UUID") from None

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=4)
    manifest_path: Path | None = None
    temporary_manifest = False
    try:
        async with pool.acquire() as conn:
            exists = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM paper_accounts WHERE account_id=$1)",
                account_id,
            )
        if not exists:
            raise RuntimeError("PAPER_ACCOUNT_ID_not_found_in_PAPER_database")
        if args.verify_buy_committed:
            if not args.round_trip_id:
                raise RuntimeError("--round-trip-id_required_with_--verify-buy-committed")
            return await _verify_buy_committed(pool, account_id, args.round_trip_id)
        if args.verify_only or args.wait_verify_only:
            if not args.round_trip_id:
                raise RuntimeError("--round-trip-id_required_with_ledger-verification")
            if args.verify_only:
                return await _verify_existing_ledger(pool, account_id, args.round_trip_id)
            deadline = time.monotonic() + args.verification_timeout
            last_error = "ledger_not_closed_yet"
            while time.monotonic() < deadline:
                try:
                    return await _verify_existing_ledger(pool, account_id, args.round_trip_id)
                except RuntimeError as error:
                    last_error = str(error)
                    await asyncio.sleep(2)
            raise TimeoutError("p0_restart_ledger_verification_timeout:" + last_error)
        intent = None
        intent_id = None
        if args.intent_id:
            try:
                intent_id = UUID(args.intent_id)
            except (ValueError, TypeError):
                raise RuntimeError("--intent-id_must_be_a_UUID") from None
            if args.decision_id or args.manifest or not args.auto_manifest:
                raise RuntimeError("intent_execution_requires_auto_manifest_and_no_decision_id_or_manual_manifest")
            expected_route_address = args.expected_pool if args.venue == "pumpswap" else args.expected_curve
            if not args.mint or not expected_route_address or not args.route_fingerprint:
                raise RuntimeError("intent_execution_requires_mint_typed_route_address_and_fingerprint")
            intent = await _require_fresh_localnet_intent(
                pool, intent_id, account_id, args.mint, args.venue,
                expected_route_address, args.route_fingerprint,
            )
            if args.venue == "pump":
                manifest_path, selected_route = await _auto_pump_manifest(
                    args.mint, expected_curve=intent["bonding_curve_address"],
                    expected_route_slot=int(intent["route_slot"]),
                )
                selected_address = selected_route["bonding_curve"]
            else:
                manifest_path, selected_route = await _auto_pumpswap_manifest(
                    pool, args.mint, expected_pool=intent["pool_address"],
                    expected_route_slot=int(intent["route_slot"]),
                )
                selected_address = selected_route["pool"]
            temporary_manifest = True
            if selected_address != expected_route_address:
                raise RuntimeError("localnet_manifest_route_does_not_match_intent")
            print(json.dumps({
                "event": "p0_localnet_intent_validated",
                "intent_id": str(intent_id), "venue": args.venue,
                "route_address": selected_address,
                "route_fingerprint_sha256": intent["route_fingerprint_sha256"].strip(),
            }, sort_keys=True))
        elif args.manifest:
            if args.mint:
                raise RuntimeError("--mint_is_supported_only_with_--auto-manifest")
            manifest_path = Path(args.manifest)
        elif args.auto_manifest:
            if args.mint is None:
                raise RuntimeError("--mint_required_with_--auto-manifest_for_decision-bound_execution")
            if args.venue == "pump":
                manifest_path, selected_pool = await _auto_pump_manifest(args.mint)
            else:
                manifest_path, selected_pool = await _auto_pumpswap_manifest(pool, args.mint)
            temporary_manifest = True
            print(json.dumps({"event": "p0_auto_manifest_selected", **selected_pool}, sort_keys=True))
        else:
            raise RuntimeError("--manifest_or_--auto-manifest_required_for_localnet_execution")

        venue, accounts, _clone_accounts = _load_manifest(manifest_path)
        mint = accounts["base_mint"]
        if args.check_only:
            return {
                "status": "P0_LOCALNET_MANIFEST_READY",
                "venue": venue, "mint": mint,
                "pool": accounts.get("pool"),
                "bonding_curve": accounts.get("bonding_curve"),
                "route_address": accounts.get("pool") or accounts.get("bonding_curve"),
                "manifest_source": "manual" if args.manifest else "fresh_onchain_owner_and_route_identity_check",
                "token_program": accounts["base_token_program"],
            }
        # A localnet intent is independent of paper_decisions/fills. Manual
        # fixture runs retain the legacy explicit PAPER-decision requirement.
        if intent is not None:
            intent = await _require_fresh_localnet_intent(
                pool, intent_id, account_id, mint, args.venue,
                args.expected_pool if args.venue == "pumpswap" else args.expected_curve,
                args.route_fingerprint,
            )
        else:
            expected_decision_id = None
            if args.decision_id:
                try:
                    expected_decision_id = UUID(args.decision_id)
                except ValueError:
                    raise RuntimeError("--decision-id_must_be_a_UUID") from None
            entry_decision = await _require_recent_paper_entry(
                pool, account_id, mint, expected_decision_id,
            )
            print(json.dumps({
                "event": "p0_recent_paper_entry_authorized",
                "mint": mint,
                "action": entry_decision["action"],
                "score": entry_decision["score"],
                "created_at": entry_decision["created_at"].isoformat(),
            }, sort_keys=True, default=str))

        round_trip_id = args.round_trip_id or f"p0-localnet-{uuid4().hex}"
        if not 16 <= len(round_trip_id) <= 90:
            raise ValueError("round_trip_id_length_invalid")

        if args.ticks_per_slot is not None and not 1 <= args.ticks_per_slot <= 64:
            raise ValueError("ticks_per_slot_out_of_range")
        validator = launch_fixture(
            manifest_path, Path(args.ledger), rpc_port=args.rpc_port,
            fresh=args.fresh, startup_timeout=args.startup_timeout,
            ticks_per_slot=args.ticks_per_slot,
        )
        try:
            # Validator startup can take time. Revalidate the exact decision
            # after startup so a superseding WATCH/Reject or expired gate blocks BUY.
            if intent is not None:
                intent = await _require_fresh_localnet_intent(
                    pool, intent_id, account_id, mint, args.venue,
                    args.expected_pool if args.venue == "pumpswap" else args.expected_curve,
                    args.route_fingerprint,
                )
            else:
                await _require_recent_paper_entry(pool, account_id, mint, expected_decision_id)
            backend = LocalValidatorExecutionBackend(
                f"http://127.0.0.1:{args.rpc_port}", journal_pool=pool,
            )
            execution = await execute_local_pump_round_trip(
                backend, venue=venue, accounts=accounts, mint=mint,
                token_program=accounts["base_token_program"],
                quote_budget_lamports=int(intent["quote_input_raw"]) if intent is not None else args.quote_budget_lamports,
                buy_token_amount_raw=int(intent["buy_token_amount_raw"]) if intent is not None else args.buy_token_amount_raw,
                minimum_buy_token_raw=int(intent["minimum_buy_token_raw"]) if intent is not None else args.minimum_buy_token_raw,
                minimum_sell_quote_raw=int(intent["minimum_sell_quote_raw"]) if intent is not None else args.minimum_sell_quote_raw,
                round_trip_id=round_trip_id,
                strategy_input_envelope=intent["strategy_input_envelope"] if intent is not None else None,
                paper_account_id=str(account_id),
            )
            if execution["sell"].get("input_amount_raw") != execution["buy"].get("output_amount_raw"):
                raise RuntimeError("localnet_sell_input_does_not_equal_exact_buy_output")
            if args.execute_only:
                return {
                    "status": "P0_LOCALNET_BUY_SELL_JOURNALED",
                    "intent_id": args.intent_id,
                    "pool_address": args.expected_pool if venue == "pumpswap" else None,
                    "bonding_curve_address": args.expected_curve if venue == "pump" else None,
                    "route_fingerprint_sha256": args.route_fingerprint,
                    "account_id": str(account_id), "round_trip_id": round_trip_id,
                    "venue": venue, "mint": mint, "journal_status": "both_finalized_and_reconciled",
                    "buy_signature": execution["buy"].get("transaction_signature"),
                    "sell_signature": execution["sell"].get("transaction_signature"),
                    "buy_input_raw": execution["buy"].get("input_amount_raw"),
                    "buy_output_raw": execution["buy"].get("output_amount_raw"),
                    "sell_input_raw": execution["sell"].get("input_amount_raw"),
                    "sell_output_raw": execution["sell"].get("output_amount_raw"),
                    "stateful_execution": execution.get("stateful_execution"),
                    "stateful_execution_mode": execution.get("stateful_execution_mode"),
                    "stateful_cluster": execution.get("stateful_cluster"),
                    "stateful_session_id": execution.get("stateful_session_id"),
                    "stateful_context_sha256": execution.get("stateful_context_sha256"),
                    "stateful_trace_sha256": execution.get("stateful_trace_sha256"),
                    "state_transition_count": execution.get("state_transition_count"),
                    "state_continuity_verified": execution.get("state_continuity_verified"),
                    "cluster": "localnet", "broadcast_target": "127.0.0.1",
                }
            expected_token_quantity = (
                Decimal(execution["buy"]["output_amount_raw"])
                / (Decimal(10) ** int(execution["buy"]["token_decimals"]))
            )
            accepted = await _verify_ledger(
                pool, account_id, round_trip_id, mint, expected_token_quantity,
                args.verification_timeout,
            )
            return {
                **accepted,
                "venue": venue,
                "mint": mint,
                "buy_signature": execution["buy"].get("signature"),
                "sell_signature": execution["sell"].get("signature"),
                "buy_input_raw": execution["buy"].get("input_amount_raw"),
                "buy_output_raw": execution["buy"].get("output_amount_raw"),
                "sell_input_raw": execution["sell"].get("input_amount_raw"),
                "sell_output_raw": execution["sell"].get("output_amount_raw"),
                "stateful_execution": execution.get("stateful_execution"),
                "stateful_execution_mode": execution.get("stateful_execution_mode"),
                "stateful_cluster": execution.get("stateful_cluster"),
                "stateful_session_id": execution.get("stateful_session_id"),
                "stateful_context_sha256": execution.get("stateful_context_sha256"),
                "stateful_trace_sha256": execution.get("stateful_trace_sha256"),
                "state_transition_count": execution.get("state_transition_count"),
                "state_continuity_verified": execution.get("state_continuity_verified"),
                "cluster": "localnet",
                "broadcast_target": "127.0.0.1",
                **({
                    "intent_id": str(intent_id),
                    "venue": intent["route_venue"],
                    "pool_address": intent["pool_address"],
                    "bonding_curve_address": intent["bonding_curve_address"],
                    "route_fingerprint_sha256": intent["route_fingerprint_sha256"].strip(),
                } if intent is not None else {}),
            }
        finally:
            validator.terminate()
            try:
                validator.wait(timeout=20)
            except Exception:
                validator.kill()
                validator.wait(timeout=5)
    finally:
        if temporary_manifest and manifest_path is not None:
            manifest_path.unlink(missing_ok=True)
        await pool.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one isolated Pump/PumpSwap localnet P0 round trip.")
    parser.add_argument("--manifest", default=None, help="Pinned static pool/curve manifest JSON")
    parser.add_argument("--auto-manifest", action="store_true",
                        help="Build an on-chain-verified Pump or PumpSwap SOL manifest for the exact mint")
    parser.add_argument("--venue", choices=("pump", "pumpswap"), default="pumpswap",
                        help="Venue for standalone --auto-manifest runs; intent queue currently remains PumpSwap-only")
    parser.add_argument("--mint", default=None,
                        help="Exact token mint required with --auto-manifest; no liquidity-based substitution")
    parser.add_argument("--decision-id", default=None,
                        help="Require this exact persisted PAPER decision to remain the newest entry decision")
    parser.add_argument("--intent-id", default=None,
                        help="Execute only this fresh, claimed localnet candidate intent")
    parser.add_argument("--expected-pool", default=None,
                        help="Require the exact PumpSwap pool bound by the localnet intent")
    parser.add_argument("--expected-curve", default=None,
                        help="Require the exact Pump bonding-curve PDA bound by the localnet intent")
    parser.add_argument("--route-fingerprint", default=None,
                        help="Require the exact route fingerprint bound by the localnet intent")
    parser.add_argument("--check-only", action="store_true",
                        help="Validate the selected manifest and exit without launching a validator")
    parser.add_argument("--ledger", default="/data/localnet", help="Local validator ledger directory")
    parser.add_argument("--rpc-port", type=int, default=8899)
    parser.add_argument("--fresh", action="store_true", help="Delete and recreate the local ledger")
    parser.add_argument("--paper-account-id", default=None)
    parser.add_argument("--round-trip-id", default=None)
    parser.add_argument("--verify-only", action="store_true", help="Verify existing Neon evidence immediately")
    parser.add_argument("--wait-verify-only", action="store_true",
                        help="Wait for the daemon to finish the recovered SELL and score it")
    parser.add_argument("--verify-buy-committed", action="store_true",
                        help="Verify the injected post-BUY/pre-SELL failure state")
    parser.add_argument("--execute-only", action="store_true",
                        help="Execute and journal both localnet legs without waiting for PAPER import")
    parser.add_argument("--quote-budget-lamports", type=int, default=10_000_000)
    parser.add_argument("--buy-token-amount-raw", type=int, default=1_000_000)
    parser.add_argument("--minimum-buy-token-raw", type=int, default=1)
    parser.add_argument("--minimum-sell-quote-raw", type=int, default=1)
    parser.add_argument("--startup-timeout", type=int, default=90)
    parser.add_argument("--ticks-per-slot", type=int, default=None,
                        help="Fork-clock override forwarded to launch_fixture (1..64); "
                             "the production localnet worker passes 4 so finalized "
                             "evidence can seal inside the 3 s window")
    parser.add_argument("--verification-timeout", type=int, default=180)
    args = parser.parse_args()
    result = asyncio.run(_run(args))
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
