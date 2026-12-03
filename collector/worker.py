"""Persistent, paper-only Solana observation worker.

Requires two independent RPC providers and a pre-applied PostgreSQL migration.
Raw logs are durably inserted before getTransaction or instruction decoding.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urlparse

import aiohttp
import asyncpg
import websockets

from .decoder import DECODER_VERSION, decode_transaction, load_registry
from .balance_deltas import extract_event_balance_deltas
from .onchain_flows import classify_capital_flow_event
from .onchain_transfers import decode_direct_transfers
from .strategy_quality import monitor_loop
from .candidate_discovery import discovery_loop
from .market_observer import run_with_pool as market_observer_loop
from .pumpfun_readonly import pumpfun_readonly_loop
from .pumpfun_curve_quotes import PUMP_PROGRAM_ID, start_quote_task
from .mint_authorities import observe_mint_with_quorum
from .holder_samples import observe_holder_sample_with_quorum
from .jupiter_route_quotes import start_quote_task as start_jupiter_quote_task

LOG = logging.getLogger("pumppilot.collector")
COMMITMENT = os.getenv("COLLECTOR_COMMITMENT", "confirmed")
MAX_HTTP_CONCURRENCY = int(os.getenv("COLLECTOR_MAX_HTTP_CONCURRENCY", "8"))
MAX_PENDING_DECODE = int(os.getenv("COLLECTOR_MAX_PENDING_DECODE", "1000"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("COLLECTOR_HTTP_TIMEOUT_SECONDS", "8"))
COLLECTOR_RUN_SECONDS = int(os.getenv("COLLECTOR_RUN_SECONDS", "0"))
SHUTDOWN_GRACE_SECONDS = float(os.getenv("COLLECTOR_SHUTDOWN_GRACE_SECONDS", "10"))
RISK_OBSERVATION_INTERVAL_SECONDS = max(60, int(os.getenv("RISK_OBSERVATION_INTERVAL_SECONDS", "120")))
RISK_OBSERVATION_BATCH_SIZE = max(1, min(10, int(os.getenv("RISK_OBSERVATION_BATCH_SIZE", "2"))))
RECONNECT_MAX_SECONDS = 30


@dataclass(frozen=True)
class Provider:
    provider_id: str
    ws_url: str
    http_url: str
    bearer_token: str = ""

    @property
    def label(self) -> str:
        return urlparse(self.ws_url).hostname or "configured-provider"


def is_slot_regression(previous_slot: int, current_slot: int) -> bool:
    return previous_slot > 0 and current_slot < previous_slot


def load_providers() -> list[Provider]:
    providers = []
    for suffix in ("A", "B"):
        ws_url = os.getenv(f"SOLANA_PROVIDER_{suffix}_WS", "").strip()
        http_url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        if not ws_url and not http_url:
            continue
        if not ws_url.startswith("wss://") or not http_url.startswith("https://"):
            raise RuntimeError(f"Provider {suffix} must use WSS and HTTPS endpoints")
        provider_id = os.getenv(f"SOLANA_PROVIDER_{suffix}_ID", f"solana-{suffix.lower()}").strip()
        if not provider_id:
            raise RuntimeError(f"Provider {suffix} ID is empty")
        bearer_token = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip()
        providers.append(Provider(provider_id, ws_url, http_url, bearer_token))
    if len(providers) != 2:
        raise RuntimeError("Exactly two independently configured Solana providers are required")
    ws_hosts = {urlparse(p.ws_url).hostname for p in providers}
    http_hosts = {urlparse(p.http_url).hostname for p in providers}
    if len(ws_hosts) != 2 or len(http_hosts) != 2:
        raise RuntimeError("Provider A and B must use different WSS and HTTPS hostnames")
    if providers[0].provider_id == providers[1].provider_id:
        raise RuntimeError("Provider IDs must be unique")
    return providers


async def register_provider(pool: asyncpg.Pool, provider: Provider) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_feeds(provider_id, endpoint_label, enabled)
               VALUES($1,$2,TRUE)
               ON CONFLICT(provider_id) DO UPDATE SET
                 endpoint_label=EXCLUDED.endpoint_label, enabled=TRUE, updated_at=now()""",
            provider.provider_id, provider.label,
        )
        await conn.execute(
            """INSERT INTO collector_provider_checkpoints(provider_id)
               VALUES($1) ON CONFLICT(provider_id) DO NOTHING""",
            provider.provider_id,
        )


async def mark_provider_connected(pool: asyncpg.Pool, provider_id: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE collector_feeds SET connected=TRUE,
               last_error=CASE WHEN integrity_blocked THEN last_error ELSE NULL END,
               updated_at=now() WHERE provider_id=$1""",
            provider_id,
        )


async def mark_provider_disconnected(pool: asyncpg.Pool, provider_id: str, error_type: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE collector_feeds SET connected=FALSE,
               last_error=CASE WHEN integrity_blocked THEN last_error ELSE $2 END,
               updated_at=now() WHERE provider_id=$1""",
            provider_id, error_type,
        )


async def update_heartbeat(pool: asyncpg.Pool, provider_id: str, slot: int) -> None:
    async with pool.acquire() as conn:
        async with conn.transaction():
            checkpoint = await conn.fetchrow(
                """SELECT latest_seen_slot FROM collector_provider_checkpoints
                   WHERE provider_id=$1 FOR UPDATE""",
                provider_id,
            )
            previous_slot = int(checkpoint["latest_seen_slot"]) if checkpoint else 0
            regression = is_slot_regression(previous_slot, slot)
            if regression:
                unresolved = await conn.fetchval(
                    """SELECT EXISTS(SELECT 1 FROM collector_integrity_alerts
                       WHERE provider_id=$1 AND alert_type='provider_slot_regression'
                         AND resolved_at IS NULL)""",
                    provider_id,
                )
                if not unresolved:
                    await conn.execute(
                        """INSERT INTO collector_integrity_alerts
                           (provider_id,alert_type,observed_slot,expected_min_slot)
                           VALUES($1,'provider_slot_regression',$2,$3)""",
                        provider_id, slot, previous_slot,
                    )
            await conn.execute(
                """UPDATE collector_feeds SET last_heartbeat_at=now(),
                   last_slot=GREATEST(COALESCE(last_slot,0),$2),
                   connected=TRUE,
                   integrity_blocked=integrity_blocked OR $3,
                   last_error=CASE
                     WHEN integrity_blocked OR $3 THEN 'provider_integrity_blocked'
                     ELSE NULL END,
                   updated_at=now() WHERE provider_id=$1""",
                provider_id, slot, regression,
            )
            await conn.execute(
                """UPDATE collector_provider_checkpoints SET
                   latest_seen_slot=GREATEST(latest_seen_slot,$2),
                   last_observed_slot=$2,
                   last_notification_at=now(), updated_at=now()
                   WHERE provider_id=$1""",
                provider_id, slot,
            )


async def store_raw_notification(
    pool: asyncpg.Pool, provider_id: str, signature: str, slot: int,
    program_id: str, payload: dict,
) -> int | None:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """INSERT INTO collector_raw_notifications
               (provider_id,signature,slot,program_id,raw_payload,last_decode_attempt_at)
               VALUES($1,$2,$3,$4,$5::jsonb,now())
               ON CONFLICT(provider_id,signature,program_id) DO NOTHING
               RETURNING id""",
            provider_id, signature, slot, program_id, json.dumps(payload),
        )
        return int(row["id"]) if row else None


async def fetch_transaction(session: aiohttp.ClientSession, provider: Provider, signature: str):
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getTransaction",
        "params": [signature, {
            "encoding": "json", "commitment": COMMITMENT,
            "maxSupportedTransactionVersion": 1,
        }],
    }
    last_reason = "unknown"
    for attempt in range(4):
        retry_delay = min(0.75 * (2 ** attempt), 6.0)
        try:
            headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
            async with session.post(provider.http_url, json=request, headers=headers) as response:
                if response.status == 429 or response.status >= 500:
                    last_reason = f"http_{response.status}"
                    retry_after = response.headers.get("Retry-After")
                    if retry_after:
                        try:
                            retry_delay = min(max(float(retry_after), 0.25), 60.0)
                        except ValueError:
                            pass
                    if attempt < 3:
                        LOG.info("getTransaction transient provider=%s status=%s retry_in=%.2fs attempt=%s",
                                 provider.provider_id, response.status, retry_delay, attempt + 1)
                        await asyncio.sleep(retry_delay)
                        continue
                    break
                response.raise_for_status()
                body = await response.json(content_type=None)
                if body.get("error"):
                    error = body["error"]
                    code = error.get("code") if isinstance(error, dict) else "unknown"
                    message = error.get("message", "rpc_error") if isinstance(error, dict) else "rpc_error"
                    last_reason = f"rpc_{code}_{str(message)[:100]}"
                    if attempt < 3 and code in (-32005, -32004, -32002):
                        await asyncio.sleep(retry_delay)
                        continue
                    break
                result = body.get("result")
                if result is None:
                    last_reason = "result_null_or_not_indexed"
                return result
        except aiohttp.ClientResponseError as exc:
            last_reason = f"http_{exc.status}"
            if attempt == 3:
                break
            LOG.info("getTransaction HTTP error provider=%s status=%s retry_in=%.2fs attempt=%s",
                     provider.provider_id, exc.status, retry_delay, attempt + 1)
            await asyncio.sleep(retry_delay)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_reason = type(exc).__name__
            if attempt == 3:
                break
            LOG.info("getTransaction transient provider=%s reason=%s retry_in=%.2fs attempt=%s",
                     provider.provider_id, last_reason, retry_delay, attempt + 1)
            await asyncio.sleep(retry_delay)
        except Exception as exc:
            last_reason = type(exc).__name__
            break
    LOG.warning("getTransaction unavailable provider=%s signature=%s reason=%s",
                provider.provider_id, signature[:10], last_reason)
    return None


def transaction_observed_at(transaction: dict) -> datetime | None:
    result = transaction.get("result") or transaction
    block_time = result.get("blockTime")
    if isinstance(block_time, (int, float)) and block_time > 0:
        return datetime.fromtimestamp(block_time, tz=timezone.utc)
    return None


async def persist_decoded_event(
    pool: asyncpg.Pool, provider_id: str, signature: str, slot: int,
    observed_at: datetime | None, received_at: datetime, event: dict,
    transaction: dict, same_actor_token_swap_count: int = 1,
) -> bool:
    balance_delta = extract_event_balance_deltas(transaction, event)
    actor = event["actor_wallet"]
    mint = event["mint"]
    relation = event["relation"]
    event_index = event["event_index"]
    evidence_time = observed_at or received_at
    note = "IDL instruction; blockTime unavailable, receive time used" if observed_at is None else "IDL instruction decoded from confirmed transaction"
    confidence = 1.0  # Direct on-chain instruction evidence, not beneficial-ownership confidence.

    async with pool.acquire() as conn:
        async with conn.transaction():
            # Sequence IDs are allocated before commit in PostgreSQL. Serialize the
            # small decoded-event write transaction so a later committed ID can
            # never advance the API cursor past an earlier uncommitted event.
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984206)
            decoded = await conn.fetchrow(
                """INSERT INTO collector_decoded_events
                   (signature,slot,event_index,program_id,instruction_name,relation,
                    actor_wallet,mint,provider_id,observed_at,received_at,decoder_version,account_map)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb)
                   ON CONFLICT(signature,event_index,program_id) DO NOTHING
                   RETURNING id""",
                signature, slot, event_index, event["program_id"], event["instruction_name"],
                relation, actor, mint, provider_id, observed_at, received_at,
                event["decoder_version"], json.dumps(event["account_map"]),
            )
            # Preserve each provider's independent view even when the canonical
            # decoded event already exists from the other feed.
            await conn.execute(
                """INSERT INTO collector_decoded_event_sources
                   (signature,slot,event_index,program_id,provider_id,instruction_name,
                    relation,actor_wallet,mint,decoder_version,observed_at,received_at,account_map)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb)
                   ON CONFLICT(provider_id,signature,event_index,program_id) DO NOTHING""",
                signature, slot, event_index, event["program_id"], provider_id,
                event["instruction_name"], relation, actor, mint,
                event["decoder_version"], observed_at, received_at,
                json.dumps(event["account_map"]),
            )
            if not decoded:
                return False

            for entity_id, kind in ((actor, "wallet"), (mint, "token")):
                await conn.execute(
                    """INSERT INTO wallet_graph_nodes
                       (entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
                       VALUES($1,$2,$1,$3,$3,'solana-idl')
                       ON CONFLICT(entity_id) DO UPDATE SET
                         last_seen_at=GREATEST(wallet_graph_nodes.last_seen_at,EXCLUDED.last_seen_at),
                         updated_at=now()""",
                    entity_id, kind, evidence_time,
                )
            edge = await conn.fetchrow(
                """INSERT INTO wallet_graph_edges
                   (from_entity_id,to_entity_id,relation,first_seen_at,last_seen_at,event_count,confidence)
                   VALUES($1,$2,$3,$4,$4,0,$5)
                   ON CONFLICT(from_entity_id,to_entity_id,relation) DO UPDATE SET
                     last_seen_at=GREATEST(wallet_graph_edges.last_seen_at,EXCLUDED.last_seen_at),
                     confidence=GREATEST(wallet_graph_edges.confidence,EXCLUDED.confidence)
                   RETURNING id""",
                actor, mint, relation, evidence_time, confidence,
            )
            evidence = await conn.fetchrow(
                """INSERT INTO wallet_graph_evidence
                   (edge_id,provider_id,signature,slot,event_index,observed_at,confidence,note)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8)
                   ON CONFLICT(signature,event_index) DO NOTHING
                   RETURNING id""",
                edge["id"], provider_id, signature, slot, event_index,
                evidence_time, confidence, note,
            )
            if evidence:
                await conn.execute(
                    """UPDATE wallet_graph_edges SET event_count=event_count+1,
                       last_seen_at=GREATEST(last_seen_at,$2) WHERE id=$1""",
                    edge["id"], evidence_time,
                )
            if balance_delta is not None:
                await conn.execute(
                    """INSERT INTO collector_event_balance_deltas
                       (signature,slot,event_index,program_id,provider_id,actor_wallet,mint,relation,
                        token_delta_raw,token_decimals,quote_mint,quote_delta_raw,quote_decimals,
                        quote_delta_attribution,wallet_lamport_delta_raw,transaction_fee_lamports,
                        actor_paid_fee_lamports,fee_payer_wallet,direction_consistent,
                        quote_direction_consistent,balance_status,details,observed_at,received_at)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,
                              $18,$19,$20,$21,$22::jsonb,$23,$24)
                       ON CONFLICT(signature,event_index,program_id) DO NOTHING""",
                    signature, slot, event_index, event["program_id"], provider_id,
                    actor, mint, relation, balance_delta["token_delta_raw"],
                    balance_delta["token_decimals"], balance_delta["quote_mint"],
                    balance_delta["quote_delta_raw"], balance_delta["quote_decimals"],
                    balance_delta["quote_delta_attribution"],
                    balance_delta["wallet_lamport_delta_raw"],
                    balance_delta["transaction_fee_lamports"],
                    balance_delta["actor_paid_fee_lamports"], balance_delta["fee_payer_wallet"],
                    balance_delta["direction_consistent"], balance_delta["quote_direction_consistent"],
                    balance_delta["balance_status"], json.dumps(balance_delta["details"]),
                    observed_at, received_at,
                )

            if relation in {"bought", "sold"}:
                flow = classify_capital_flow_event(
                    relation, balance_delta, same_actor_token_swap_count,
                )
                await conn.execute(
                    """INSERT INTO collector_capital_flow_events
                       (signature,slot,event_index,program_id,provider_id,actor_wallet,
                        token_mint,quote_mint,direction,quote_amount_raw,quote_decimals,
                        attribution_status,source_attribution,observed_at,decoder_version,details)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb)
                       ON CONFLICT(signature,event_index,program_id) DO NOTHING""",
                    signature, slot, event_index, event["program_id"], provider_id,
                    actor, mint, flow["quote_mint"], flow["direction"],
                    flow["quote_amount_raw"], flow["quote_decimals"],
                    flow["attribution_status"], flow["source_attribution"],
                    evidence_time, event["decoder_version"], json.dumps(flow["details"]),
                )
            return True


async def persist_transfer_observations(
    pool: asyncpg.Pool, provider_id: str, signature: str, slot: int,
    observed_at: datetime | None, received_at: datetime, transaction: dict,
) -> int:
    """Persist provider observations; materialize source links only on exact 2-provider agreement."""
    transfers = decode_direct_transfers(transaction)
    evidence_time = observed_at or received_at
    persisted = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for transfer in transfers:
                await conn.execute(
                    """INSERT INTO collector_transfer_observations
                       (signature,event_index,program_id,provider_id,slot,source_wallet,
                        destination_wallet,asset_mint,amount_raw,decimals,transfer_kind,observed_at)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::numeric,$10,$11,$12)
                       ON CONFLICT(signature,event_index,program_id,provider_id) DO NOTHING""",
                    signature, transfer["event_index"], transfer["program_id"], provider_id,
                    slot, transfer["source_wallet"], transfer["destination_wallet"],
                    transfer["asset_mint"], transfer["amount_raw"], transfer["decimals"],
                    transfer["transfer_kind"], evidence_time,
                )
                agreement = await conn.fetchval(
                    """SELECT COUNT(DISTINCT provider_id)
                       FROM collector_transfer_observations
                       WHERE signature=$1 AND event_index=$2 AND program_id=$3
                         AND source_wallet=$4 AND destination_wallet=$5 AND asset_mint=$6
                         AND amount_raw=$7::numeric AND decimals=$8 AND transfer_kind=$9""",
                    signature, transfer["event_index"], transfer["program_id"],
                    transfer["source_wallet"], transfer["destination_wallet"],
                    transfer["asset_mint"], transfer["amount_raw"], transfer["decimals"],
                    transfer["transfer_kind"],
                )
                if int(agreement or 0) < 2:
                    continue
                await conn.execute(
                    """INSERT INTO collector_wallet_funding_links
                       (source_wallet,destination_wallet,signature,event_index,program_id,slot,
                        asset_mint,amount_raw,decimals,transfer_kind,observed_at,provider_id,
                        evidence_status,provider_agreement_count)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8::numeric,$9,$10,$11,$12,'direct_transfer',2)
                       ON CONFLICT(signature,event_index,program_id,source_wallet,destination_wallet,asset_mint,transfer_kind)
                       DO UPDATE SET provider_agreement_count=2,
                         observed_at=GREATEST(collector_wallet_funding_links.observed_at,EXCLUDED.observed_at)""",
                    transfer["source_wallet"], transfer["destination_wallet"], signature,
                    transfer["event_index"], transfer["program_id"], slot, transfer["asset_mint"],
                    transfer["amount_raw"], transfer["decimals"], transfer["transfer_kind"],
                    evidence_time, provider_id,
                )
                persisted += 1
    return persisted


async def decode_and_persist(
    pool: asyncpg.Pool, session: aiohttp.ClientSession, provider: Provider,
    raw_id: int, signature: str, slot: int, received_at: datetime,
    registry: dict,
) -> None:
    transaction = await fetch_transaction(session, provider, signature)
    if transaction is not None:
        # Keep the complete fetched transaction before any decoder touches it.
        async with pool.acquire() as conn:
            await conn.execute(
                """UPDATE collector_raw_notifications SET
                   raw_transaction=$2::jsonb, transaction_fetched_at=now()
                   WHERE id=$1""",
                raw_id, json.dumps(transaction),
            )
    if transaction is None:
        status = "transaction_unavailable"
        events = []
        observed_at = None
    elif (transaction.get("meta") or {}).get("err") is not None:
        status = "failed_transaction"
        events = []
        observed_at = transaction_observed_at(transaction)
    else:
        observed_at = transaction_observed_at(transaction)
        try:
            await persist_transfer_observations(
                pool, provider.provider_id, signature, slot, observed_at, received_at, transaction,
            )
            events = decode_transaction(transaction, registry)
            status = "decoded" if events else "no_matching_instruction"
            swap_counts = {}
            for decoded_event in events:
                if decoded_event["relation"] in {"bought", "sold"}:
                    key = (decoded_event["actor_wallet"], decoded_event["mint"])
                    swap_counts[key] = swap_counts.get(key, 0) + 1
            for event in events:
                await persist_decoded_event(
                    pool, provider.provider_id, signature, slot,
                    observed_at, received_at, event, transaction,
                    swap_counts.get((event["actor_wallet"], event["mint"]), 1),
                )
                if event.get("relation") == "created":
                    try:
                        authority_evidence = await observe_mint_with_quorum(
                            pool, session, load_providers(), event["mint"],
                        )
                        LOG.info(
                            "mint authority observation mint=%s status=%s providers=%s",
                            event["mint"][:10], authority_evidence.get("status"),
                            authority_evidence.get("provider_count", 0),
                        )
                        if authority_evidence.get("status") == "available":
                            holder_evidence = await observe_holder_sample_with_quorum(
                                pool, session, load_providers(), event["mint"],
                                authority_evidence["owner_program"],
                                authority_evidence["supply_raw"],
                            )
                            LOG.info(
                                "holder sample mint=%s status=%s providers=%s",
                                event["mint"][:10], holder_evidence.get("status"),
                                holder_evidence.get("provider_count", 0),
                            )
                    except Exception as authority_error:
                        LOG.warning(
                            "mint authority observation incomplete mint=%s error_type=%s",
                            event["mint"][:10], type(authority_error).__name__,
                        )
        except (KeyError, TypeError, ValueError, IndexError) as exc:
            LOG.exception("decode error provider=%s signature=%s", provider.provider_id, signature[:10])
            status = "decode_error"
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE collector_raw_notifications SET decode_status=$2,
               decoder_version=$3, decode_attempts=decode_attempts+1,
               retry_exhausted=(decode_attempts+1 >= 20),
               last_decode_attempt_at=now() WHERE id=$1""",
            raw_id, status, DECODER_VERSION,
        )



async def reprocess_pending(
    pool: asyncpg.Pool, providers: dict[str, Provider],
    session: aiohttp.ClientSession, registry: dict,
    semaphore: asyncio.Semaphore,
) -> None:
    """Retry raw-first notifications when the provider indexes a tx after its log."""
    while True:
        claimed = []
        async with pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """SELECT id,provider_id,signature,slot,received_at
                       FROM collector_raw_notifications
                       WHERE decode_status IN ('pending','transaction_unavailable')
                         AND retry_exhausted=FALSE AND decode_attempts < 20
                         AND (last_decode_attempt_at IS NULL
                              OR last_decode_attempt_at < now() - interval '30 seconds')
                       ORDER BY received_at
                       LIMIT 10 FOR UPDATE SKIP LOCKED"""
                )
                for row in rows:
                    await conn.execute(
                        "UPDATE collector_raw_notifications SET last_decode_attempt_at=now() WHERE id=$1",
                        row["id"],
                    )
                    claimed.append(dict(row))
        for row in claimed:
            provider = providers.get(row["provider_id"])
            if provider is None:
                continue
            async with semaphore:
                await decode_and_persist(
                    pool, session, provider, int(row["id"]), row["signature"],
                    int(row["slot"]), row["received_at"], registry,
                )
        await asyncio.sleep(10)


async def consume_provider(
    pool: asyncpg.Pool, provider: Provider, registry: dict,
    http_session: aiohttp.ClientSession, decode_queue: asyncio.Queue,
) -> None:
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    delay = 1
    while True:
        try:
            async with websockets.connect(
                provider.ws_url, open_timeout=10, close_timeout=5,
                ping_interval=20, ping_timeout=20, max_size=2**20, max_queue=2048,
                additional_headers=({"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None),
            ) as websocket:
                LOG.info("connected provider=%s host=%s", provider.provider_id, provider.label)
                await mark_provider_connected(pool, provider.provider_id)
                request_to_program = {}
                for request_id, program_id in enumerate(program_ids, start=1):
                    request_to_program[request_id] = program_id
                    await websocket.send(json.dumps({
                        "jsonrpc": "2.0", "id": request_id, "method": "logsSubscribe",
                        "params": [{"mentions": [program_id]}, {"commitment": COMMITMENT}],
                    }))
                slot_request_id = len(program_ids) + 1
                request_to_program[slot_request_id] = None
                await websocket.send(json.dumps({
                    "jsonrpc": "2.0", "id": slot_request_id, "method": "slotSubscribe", "params": [],
                }))
                pending = set(request_to_program)
                subscription_to_program = {}
                while pending:
                    message = json.loads(await asyncio.wait_for(websocket.recv(), timeout=15))
                    if "id" in message and message["id"] in pending:
                        request_id = message["id"]
                        if "error" in message:
                            raise RuntimeError("logsSubscribe rejected by provider")
                        subscription_to_program[int(message["result"])] = request_to_program[request_id]
                        pending.remove(request_id)
                delay = 1
                async for raw_message in websocket:
                    message = json.loads(raw_message)
                    method = message.get("method")
                    params = message.get("params") or {}
                    subscription_id = params.get("subscription")
                    program_id = subscription_to_program.get(subscription_id)
                    result = params.get("result") or {}
                    if method == "slotNotification":
                        slot = result.get("slot")
                        if isinstance(slot, int):
                            await update_heartbeat(pool, provider.provider_id, slot)
                        continue
                    if method != "logsNotification" or not program_id:
                        continue
                    context = result.get("context") or {}
                    value = result.get("value") or {}
                    signature = value.get("signature")
                    slot = context.get("slot")
                    if not isinstance(signature, str) or not isinstance(slot, int):
                        continue
                    received_at = datetime.now(timezone.utc)
                    # Do not use delayed log slots as provider heartbeats: a valid older
                    # transaction can arrive after a newer slotNotification.
                    raw_id = await store_raw_notification(
                        pool, provider.provider_id, signature, slot,
                        program_id, message,
                    )
                    if raw_id is None:
                        continue
                    # Persist raw first, then apply bounded queue backpressure.
                    await decode_queue.put((provider, raw_id, signature, slot, received_at))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("provider disconnected id=%s host=%s error_type=%s retry_in=%ss",
                        provider.provider_id, provider.label, type(exc).__name__, delay)
            await mark_provider_disconnected(pool, provider.provider_id, type(exc).__name__)
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX_SECONDS)



async def decode_worker(
    pool: asyncpg.Pool, session: aiohttp.ClientSession,
    queue: asyncio.Queue, semaphore: asyncio.Semaphore, registry: dict,
) -> None:
    while True:
        provider, raw_id, signature, slot, received_at = await queue.get()
        try:
            async with semaphore:
                await decode_and_persist(
                    pool, session, provider, raw_id, signature,
                    slot, received_at, registry,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("decode worker failure signature=%s", signature[:10])
        finally:
            queue.task_done()


async def risk_observation_loop(pool: asyncpg.Pool) -> None:
    """Backfill dual-provider mint and holder evidence for recently traded Pump mints."""
    timeout = aiohttp.ClientTimeout(total=max(8.0, HTTP_TIMEOUT_SECONDS))
    connector = aiohttp.TCPConnector(limit=2, ttl_dns_cache=300)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        while True:
            try:
                providers = load_providers()
                async with pool.acquire() as conn:
                    rows = await conn.fetch(
                        """WITH recent_mints AS (
                             SELECT mint,max(received_at) AS last_seen
                             FROM collector_decoded_events
                             WHERE program_id=$1 AND mint IS NOT NULL
                               AND relation IN ('created','bought','sold')
                               AND received_at >= now()-interval '24 hours'
                             GROUP BY mint
                           ),
                           authority AS (
                             SELECT mint,count(DISTINCT provider_id) AS provider_count,
                                    count(DISTINCT (owner_program,mint_authority,freeze_authority,
                                                    supply_raw,decimals,initialized)) AS variants,
                                    max(slot)-min(slot) AS slot_spread,
                                    (array_agg(owner_program ORDER BY observed_at DESC))[1] AS owner_program,
                                    (array_agg(supply_raw::text ORDER BY observed_at DESC))[1] AS supply_raw
                             FROM collector_mint_authority_observations
                             WHERE observed_at >= now()-interval '6 hours'
                             GROUP BY mint
                           ),
                           holders AS (
                             SELECT mint,count(DISTINCT provider_id) AS provider_count
                             FROM collector_holder_sample_observations
                             WHERE observed_at >= now()-interval '6 hours'
                             GROUP BY mint
                           )
                           SELECT r.mint,COALESCE(a.provider_count,0) AS authority_provider_count,
                                  COALESCE(a.variants,0) AS authority_variants,
                                  COALESCE(a.slot_spread,999999) AS authority_slot_spread,
                                  a.owner_program,a.supply_raw,
                                  COALESCE(h.provider_count,0) AS holder_provider_count
                           FROM recent_mints r
                           LEFT JOIN authority a ON a.mint=r.mint
                           LEFT JOIN holders h ON h.mint=r.mint
                           WHERE COALESCE(a.provider_count,0)<2
                              OR (a.provider_count>=2 AND a.variants=1
                                  AND a.slot_spread<=32 AND COALESCE(h.provider_count,0)<2)
                           ORDER BY r.last_seen DESC LIMIT $2""",
                        PUMP_PROGRAM_ID, RISK_OBSERVATION_BATCH_SIZE,
                    )
                for row in rows:
                    owner_program = row["owner_program"]
                    supply_raw = row["supply_raw"]
                    if int(row["authority_provider_count"]) < 2:
                        authority = await observe_mint_with_quorum(
                            pool, session, providers, row["mint"],
                        )
                        LOG.info(
                            "risk mint=%s authority_status=%s providers=%s",
                            row["mint"][:10], authority.get("status"),
                            authority.get("provider_count", 0),
                        )
                        if authority.get("status") != "available":
                            continue
                        owner_program = authority["owner_program"]
                        supply_raw = authority["supply_raw"]
                    elif int(row["authority_variants"]) != 1 or int(row["authority_slot_spread"]) > 32:
                        continue
                    if int(row["holder_provider_count"]) < 2 and owner_program and supply_raw:
                        holder = await observe_holder_sample_with_quorum(
                            pool, session, providers, row["mint"], owner_program, supply_raw,
                        )
                        LOG.info(
                            "risk mint=%s holder_status=%s providers=%s",
                            row["mint"][:10], holder.get("status"),
                            holder.get("provider_count", 0),
                        )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("risk_observation_cycle_failed error_type=%s", type(exc).__name__)
            await asyncio.sleep(RISK_OBSERVATION_INTERVAL_SECONDS)


async def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    providers = load_providers()
    registry = load_registry()
    if MAX_HTTP_CONCURRENCY < 1 or MAX_PENDING_DECODE < 1:
        raise RuntimeError("collector concurrency and queue limits must be positive")
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=10)
    for provider in providers:
        await register_provider(pool, provider)
    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT_SECONDS)
    connector = aiohttp.TCPConnector(limit=MAX_HTTP_CONCURRENCY, ttl_dns_cache=300)
    semaphore = asyncio.Semaphore(MAX_HTTP_CONCURRENCY)
    decode_queue = asyncio.Queue(maxsize=MAX_PENDING_DECODE)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        provider_map = {p.provider_id: p for p in providers}
        tasks = [asyncio.create_task(consume_provider(pool, p, registry, session, decode_queue))
                 for p in providers]
        tasks.extend(
            asyncio.create_task(decode_worker(pool, session, decode_queue, semaphore, registry))
            for _ in range(MAX_HTTP_CONCURRENCY)
        )
        tasks.append(asyncio.create_task(
            reprocess_pending(pool, provider_map, session, registry, semaphore)
        ))
        tasks.append(asyncio.create_task(monitor_loop(pool)))
        tasks.append(asyncio.create_task(discovery_loop(pool)))
        tasks.append(asyncio.create_task(risk_observation_loop(pool)))
        tasks.append(asyncio.create_task(market_observer_loop(pool)))
        tasks.append(asyncio.create_task(pumpfun_readonly_loop(pool)))
        tasks.append(await start_quote_task(pool))
        tasks.append(await start_jupiter_quote_task(pool))
        try:
            if COLLECTOR_RUN_SECONDS > 0:
                LOG.info("bounded observation started duration_seconds=%s", COLLECTOR_RUN_SECONDS)
                done, pending = await asyncio.wait(
                    tasks, timeout=COLLECTOR_RUN_SECONDS,
                    return_when=asyncio.FIRST_EXCEPTION,
                )
                for task in done:
                    error = task.exception()
                    if error is not None:
                        raise error
                if pending:
                    LOG.info("observation window elapsed; beginning graceful shutdown pending_tasks=%s",
                             len(pending))
                else:
                    raise RuntimeError("collector background task exited before observation window")
            else:
                await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            done, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_GRACE_SECONDS)
            if pending:
                LOG.error("collector shutdown grace expired pending_tasks=%s; cancelling again",
                          len(pending))
                for task in pending:
                    task.cancel()
            try:
                await asyncio.wait_for(pool.close(), timeout=5)
            except asyncio.TimeoutError:
                LOG.error("database pool did not close within 5 seconds")
                await pool.terminate()


if __name__ == "__main__":
    asyncio.run(main())
