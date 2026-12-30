import asyncio
import json
import os
import time
import unittest
import uuid
from datetime import datetime, timedelta, timezone

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.api import create_app
from collector.auth import hash_secret, issue_access_token, internal_request_signature
from collector.device_events import persist_monitor_event
from collector.test_database_guard import integration_database_url


DATABASE_URL = integration_database_url()
JWT_SECRET = "device-events-integration-secret-" + ("x" * 40)
MONITOR_SECRET = "monitor-event-integration-secret-" + ("x" * 40)


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class DeviceEventApiIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=4)
        self.session_id = uuid.uuid4()
        self.device_id = "glasses-test-" + uuid.uuid4().hex[:12]
        self.refresh = "refresh-" + uuid.uuid4().hex
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_device_sessions
                   (session_id,device_id,refresh_token_hash,scopes,expires_at)
                   VALUES($1,$2,$3,$4,$5)""",
                self.session_id, self.device_id, hash_secret(self.refresh),
                ["events:read"], datetime.now(timezone.utc) + timedelta(days=1),
            )
        self.token = issue_access_token(
            JWT_SECRET, self.device_id, str(self.session_id), ["events:read"],
        )
        self.client = TestClient(TestServer(create_app(self.pool, JWT_SECRET, monitor_event_secret=MONITOR_SECRET)))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_device_sessions WHERE session_id=$1", self.session_id,
            )
        await self.pool.close()

    async def test_event_persists_replays_and_acknowledgement_is_session_scoped(self):
        event = {
            "schema_version": 1,
            "event_type": "monitor.alert.opened",
            "severity": "critical",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "source": "monitor",
            "title": "Collector feed stale",
            "summary": "Provider heartbeat exceeded the configured freshness limit.",
            "entity": {"kind": "provider", "id": "integration-provider"},
            "dedupe_key": "integration:" + uuid.uuid4().hex,
            "requires_ack": True,
            "alert_id": "alert-" + uuid.uuid4().hex,
        }
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                stored = await persist_monitor_event(conn, event)
            async with conn.transaction():
                duplicate = await persist_monitor_event(conn, event)
        self.assertFalse(stored["duplicate"])
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(stored["event_id"], duplicate["event_id"])

        headers = {"Authorization": "Bearer " + self.token}
        response = await self.client.get("/v1/device/events?after_id=0", headers=headers)
        self.assertEqual(response.status, 200)
        payload = await response.json()
        match = next(item for item in payload["events"] if item["event_id"] == stored["event_id"])
        self.assertFalse(match["acknowledged"])

        response = await self.client.post(
            "/v1/device/events/" + stored["event_id"] + "/ack", headers=headers,
        )
        self.assertEqual(response.status, 200)
        ack = await response.json()
        self.assertTrue(ack["acknowledged"])
        self.assertFalse(ack["alert_resolved"])

        response = await self.client.get("/v1/device/events?after_id=0", headers=headers)
        payload = await response.json()
        match = next(item for item in payload["events"] if item["event_id"] == stored["event_id"])
        self.assertTrue(match["acknowledged"])

    async def test_concurrent_duplicate_publish_is_idempotent(self):
        event = {
            "schema_version": 1,
            "event_type": "monitor.alert.escalated",
            "severity": "critical",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "source": "monitor",
            "title": "Collector container dead",
            "summary": "The collector container is not running.",
            "dedupe_key": "concurrent:" + uuid.uuid4().hex,
            "requires_ack": True,
            "alert_id": "alert-" + uuid.uuid4().hex,
        }

        async def publish():
            async with self.pool.acquire() as conn:
                async with conn.transaction():
                    return await persist_monitor_event(conn, event)

        first, second = await asyncio.gather(publish(), publish())
        self.assertEqual(first["event_id"], second["event_id"])
        self.assertEqual(sorted([first["duplicate"], second["duplicate"]]), [False, True])
        self.assertEqual(first["cursor"], second["cursor"])

    async def test_websocket_replays_durable_event(self):
        event = {
            "schema_version": 1,
            "event_type": "monitor.alert.opened",
            "severity": "warning",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "source": "monitor",
            "title": "Feed stale",
            "summary": "A provider heartbeat is stale.",
            "dedupe_key": "ws:" + uuid.uuid4().hex,
            "requires_ack": True,
            "alert_id": "alert-" + uuid.uuid4().hex,
        }
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                stored = await persist_monitor_event(conn, event)
        ws = await self.client.ws_connect(
            "/v1/device/events/ws?after_id=" + str(stored["cursor"] - 1),
            headers={"Authorization": "Bearer " + self.token},
        )
        message = await ws.receive_json(timeout=3)
        self.assertEqual(message["type"], "monitor.event")
        self.assertEqual(message["event"]["event_id"], stored["event_id"])
        await ws.close()

    async def test_signed_monitor_ingest_and_nonce_replay_protection(self):
        event = {
            "schema_version": 1,
            "event_type": "monitor.alert.opened",
            "severity": "warning",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "source": "monitor",
            "title": "Monitor test",
            "summary": "Signed monitor event accepted.",
            "dedupe_key": "signed:" + uuid.uuid4().hex,
            "requires_ack": True,
            "alert_id": "alert-" + uuid.uuid4().hex,
        }
        body = json.dumps(event, separators=(",", ":")).encode("utf-8")
        timestamp = str(int(time.time()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            MONITOR_SECRET, timestamp, nonce, "POST", "/internal/v1/monitor/events", body,
        )
        headers = {
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }
        response = await self.client.post("/internal/v1/monitor/events", data=body, headers=headers)
        self.assertEqual(response.status, 200)
        payload = await response.json()
        self.assertEqual(payload["status"], "persisted")
        self.assertFalse(payload["duplicate"])

        replay = await self.client.post("/internal/v1/monitor/events", data=body, headers=headers)
        self.assertEqual(replay.status, 409)

    async def test_expired_http_cursor_returns_minimum_cursor_for_resync(self):
        stored = []
        for label in ("old", "new"):
            event = {
                "schema_version": 1,
                "event_type": "monitor.alert.opened",
                "severity": "warning",
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "source": "monitor",
                "title": "Cursor " + label,
                "summary": "Cursor resynchronization test.",
                "dedupe_key": "resync:" + label + ":" + uuid.uuid4().hex,
                "requires_ack": True,
                "alert_id": "alert-" + label + "-" + uuid.uuid4().hex,
            }
            async with self.pool.acquire() as conn:
                async with conn.transaction():
                    stored.append(await persist_monitor_event(conn, event))
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_device_events WHERE cursor < $1",
                stored[1]["cursor"],
            )
        response = await self.client.get(
            "/v1/device/events?after_id=0",
            headers={"Authorization": "Bearer " + self.token},
        )
        self.assertEqual(response.status, 410)
        payload = await response.json()
        self.assertEqual(payload["status"], "resync_required")
        self.assertEqual(payload["min_cursor"], stored[1]["cursor"])

    async def test_event_endpoints_require_dedicated_scope(self):
        token = issue_access_token(JWT_SECRET, self.device_id, str(self.session_id), ["strategy:read"])
        response = await self.client.get(
            "/v1/device/events?after_id=0",
            headers={"Authorization": "Bearer " + token},
        )
        self.assertEqual(response.status, 403)

    async def test_confirmed_muse_repair_request_is_durable_and_idempotent(self):
        headers = {"Authorization": "Bearer " + self.token}
        request_id = str(uuid.uuid4())
        report = {
            "schema_version": 1,
            "event_id": "critical-" + uuid.uuid4().hex,
            "event_type": "monitor.alert.opened",
            "severity": "critical",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "title": "Collector container dead",
            "summary": "The collector container is not running.",
            "source": "pumppilot-android",
            "requested_action": "diagnose_and_repair",
        }
        payload = {"request_id": request_id, "report": report}
        response = await self.client.post(
            "/v1/device/muse/repair-requests", json=payload, headers=headers,
        )
        self.assertEqual(response.status, 202)
        accepted = await response.json()
        self.assertEqual(accepted["status"], "queued")
        self.assertEqual(accepted["dispatch_status"], "awaiting_muse_dispatch")

        duplicate = await self.client.post(
            "/v1/device/muse/repair-requests", json=payload, headers=headers,
        )
        self.assertEqual(duplicate.status, 200)
        duplicate_payload = await duplicate.json()
        self.assertEqual(duplicate_payload["status"], "duplicate")

        # A client retry after a timeout may create a fresh UUID. The same
        # monitor event must still map to the existing active repair request.
        second_id = str(uuid.uuid4())
        repeated = await self.client.post(
            "/v1/device/muse/repair-requests",
            json={"request_id": second_id, "report": report}, headers=headers,
        )
        self.assertEqual(repeated.status, 200)
        self.assertEqual((await repeated.json())["status"], "duplicate")

        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT session_id,event_id,severity,status,report
                   FROM collector_muse_repair_requests WHERE request_id=$1""",
                uuid.UUID(request_id),
            )
        self.assertEqual(row["session_id"], self.session_id)
        self.assertEqual(row["severity"], "critical")
        self.assertEqual(row["status"], "queued")
        stored_report = json.loads(row["report"]) if isinstance(row["report"], str) else row["report"]
        self.assertEqual(stored_report, report)

    async def test_user_shared_muse_reply_is_scoped_and_replayed_to_originating_device(self):
        headers = {"Authorization": "Bearer " + self.token}
        request_id = str(uuid.uuid4())
        response = await self.client.post(
            "/v1/device/muse/replies",
            json={"request_id": request_id, "message": "Muse confirma que el collector ya está recuperado."},
            headers=headers,
        )
        self.assertEqual(response.status, 202)
        accepted = await response.json()
        self.assertEqual(accepted["status"], "accepted")
        self.assertEqual(accepted["delivery"], "queued_for_glasses")

        duplicate = await self.client.post(
            "/v1/device/muse/replies",
            json={"request_id": request_id, "message": "Muse confirma que el collector ya está recuperado."},
            headers=headers,
        )
        self.assertEqual(duplicate.status, 200)
        self.assertEqual((await duplicate.json())["status"], "duplicate")
        changed_retry = await self.client.post(
            "/v1/device/muse/replies",
            json={"request_id": request_id, "message": "changed reply content"},
            headers=headers,
        )
        self.assertEqual(changed_retry.status, 409)

        response = await self.client.get("/v1/device/events?after_id=0", headers=headers)
        payload = await response.json()
        matches = [event for event in payload["events"] if event["event_type"] == "muse.reply.received"]
        self.assertEqual(len(matches), 1)
        self.assertEqual(matches[0]["summary"], "Muse confirma que el collector ya está recuperado.")
        self.assertEqual(matches[0]["source"], "muse")

        other_session = uuid.uuid4()
        other_device = "glasses-other-" + uuid.uuid4().hex[:12]
        other_refresh = "refresh-" + uuid.uuid4().hex
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_device_sessions
                   (session_id,device_id,refresh_token_hash,scopes,expires_at)
                   VALUES($1,$2,$3,$4,$5)""",
                other_session, other_device, hash_secret(other_refresh),
                ["events:read"], datetime.now(timezone.utc) + timedelta(days=1),
            )
        other_token = issue_access_token(JWT_SECRET, other_device, str(other_session), ["events:read"])
        cross_session_retry = await self.client.post(
            "/v1/device/muse/replies",
            json={"request_id": request_id, "message": "different session"},
            headers={"Authorization": "Bearer " + other_token},
        )
        self.assertEqual(cross_session_retry.status, 409)
        other_response = await self.client.get(
            "/v1/device/events?after_id=0",
            headers={"Authorization": "Bearer " + other_token},
        )
        other_payload = await other_response.json()
        self.assertFalse(any(event["event_type"] == "muse.reply.received" for event in other_payload["events"]))
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_device_sessions WHERE session_id=$1", other_session,
            )

    async def test_muse_repair_request_rejects_sensitive_report_fields(self):
        headers = {"Authorization": "Bearer " + self.token}
        payload = {
            "request_id": str(uuid.uuid4()),
            "report": {
                "event_id": "event-secret",
                "event_type": "status.diagnostic",
                "severity": "critical",
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "title": "Diagnostic",
                "summary": "Failure report.",
                "authorization": "Bearer must-not-be-here",
            },
        }
        response = await self.client.post(
            "/v1/device/muse/repair-requests", json=payload, headers=headers,
        )
        self.assertEqual(response.status, 400)

    async def test_revoked_session_cannot_replay_events(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE collector_device_sessions SET revoked_at=now() WHERE session_id=$1",
                self.session_id,
            )
        response = await self.client.get(
            "/v1/device/events?after_id=0",
            headers={"Authorization": "Bearer " + self.token},
        )
        self.assertEqual(response.status, 401)
