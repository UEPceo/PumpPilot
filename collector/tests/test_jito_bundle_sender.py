import asyncio
import base64
import json
import os
import unittest
from unittest.mock import patch
from datetime import datetime, timezone
from decimal import Decimal

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.keypair import Keypair
from solders.message import Message
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.jito_bundle_sender import (
    JITO_TIP_ACCOUNTS,
    JitoBundle,
    JitoBundleError,
    JitoBundleSendError,
    JitoBundleSenderConfig,
    build_bundle,
    build_tip_instruction,
    bundle_payload,
    dry_run_bundle,
    load_jito_bundle_sender_config,
    order_regions,
    parse_bundle_endpoints,
    send_bundle,
    validate_bundle,
)
from collector.jito_tip_policy import JitoTipFloorSnapshot, plan_jito_tip
from collector.live_gates import LiveGateState
from collector.live_rpc import _JITO_TIP_ACCOUNTS

NOW = datetime(2026, 12, 15, 21, 0, tzinfo=timezone.utc)
BLOCKHASH = str(Hash.default())
TIP_ACCOUNT = sorted(JITO_TIP_ACCOUNTS)[0]
ENDPOINTS = (
    "https://ny.mainnet.block-engine.jito.wtf/api/v1/bundles",
    "https://frankfurt.mainnet.block-engine.jito.wtf/api/v1/bundles",
    "https://tokyo.mainnet.block-engine.jito.wtf/api/v1/bundles",
)


def authorized_plan(**overrides):
    snapshot = JitoTipFloorSnapshot(
        NOW,
        {"p25": 10_000, "p50": 20_000, "p75": 50_000, "p95": 100_000, "p99": 200_000},
        18_000,
    )
    kwargs = dict(
        now=NOW, route_mode="send_bundle", requested_percentile="p50",
        net_edge_lamports=10_000_000, p_landed_without_tip=Decimal("0.5"),
        p_landed_with_tip=Decimal("0.9"), max_tip_lamports=1_000_000,
    )
    kwargs.update(overrides)
    return plan_jito_tip(snapshot, **kwargs)


def unsigned_tx(payer: Pubkey, lamports: int = 1) -> str:
    ix = Instruction(
        Pubkey.default(), (2).to_bytes(4, "little") + lamports.to_bytes(8, "little"),
        [AccountMeta(payer, True, True), AccountMeta(Pubkey.new_unique(), False, True)],
    )
    message = Message.new_with_blockhash([ix], payer, Hash.default())
    tx = VersionedTransaction.populate(message, [Signature.default()])
    return base64.b64encode(bytes(tx)).decode("ascii")


def signed_bundle(keypair: Keypair, plan) -> JitoBundle:
    """Test-only signing with a throwaway keypair; production never signs here."""
    payer = str(keypair.pubkey())
    bundle = build_bundle(
        swap_transactions_b64=[unsigned_tx(keypair.pubkey())],
        tip_plan=plan, tip_account=TIP_ACCOUNT, payer=payer,
        recent_blockhash=BLOCKHASH,
    )
    signed = []
    for raw_b64 in bundle.transactions_b64:
        tx = VersionedTransaction.from_bytes(base64.b64decode(raw_b64))
        signed.append(base64.b64encode(
            bytes(VersionedTransaction(tx.message, [keypair]))
        ).decode("ascii"))
    return JitoBundle(tuple(signed), bundle.tip_lamports, bundle.tip_account, payer)


def armed_gate_state(**overrides):
    values = dict(
        account_id="acct", mode="armed", cluster="mainnet-beta",
        armed_by_user=True, armed_at="2026-12-15T00:00:00Z",
        max_trade_sol=Decimal("1"), max_daily_loss_sol=Decimal("1"),
        max_open_positions=1, kill_switch_engaged=False,
        kill_switch_reason=None,
    )
    values.update(overrides)
    return LiveGateState(**values)


class FakeTransport:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = []

    async def __call__(self, endpoint, payload, timeout):
        self.calls.append((endpoint, payload, timeout))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def ok_response(bundle_id="ab" * 32):
    return 200, json.dumps({"jsonrpc": "2.0", "id": 1, "result": bundle_id}).encode()


class ConfigTests(unittest.TestCase):
    def test_disabled_by_default_and_urls_not_parsed(self):
        config = load_jito_bundle_sender_config({})
        self.assertFalse(config.enabled)
        self.assertEqual(config.endpoints, ())
        config = load_jito_bundle_sender_config(
            {"JITO_BUNDLE_SENDER_ENABLED": "false",
             "JITO_BUNDLE_SENDER_URLS": "not a url"})
        self.assertFalse(config.enabled)

    def test_enabled_requires_valid_bundle_endpoints(self):
        with self.assertRaises(RuntimeError):
            load_jito_bundle_sender_config({"JITO_BUNDLE_SENDER_ENABLED": "yes"})
        with self.assertRaises(RuntimeError):
            load_jito_bundle_sender_config({"JITO_BUNDLE_SENDER_ENABLED": "true"})
        with self.assertRaises(RuntimeError):
            load_jito_bundle_sender_config({
                "JITO_BUNDLE_SENDER_ENABLED": "true",
                "JITO_BUNDLE_SENDER_URLS":
                    "https://ny.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
            })
        with self.assertRaises(RuntimeError):
            load_jito_bundle_sender_config({
                "JITO_BUNDLE_SENDER_ENABLED": "true",
                "JITO_BUNDLE_SENDER_URLS": ENDPOINTS[0],
                "JITO_BUNDLE_SENDER_TIMEOUT_SECONDS": "60",
            })
        config = load_jito_bundle_sender_config({
            "JITO_BUNDLE_SENDER_ENABLED": "true",
            "JITO_BUNDLE_SENDER_URLS": ",".join(ENDPOINTS),
        })
        self.assertTrue(config.enabled)
        self.assertEqual(config.endpoints, ENDPOINTS)

    def test_endpoint_validation_rejects_foreign_hosts_and_credentials(self):
        for raw in (
            "https://evil.example.com/api/v1/bundles",
            "http://ny.mainnet.block-engine.jito.wtf/api/v1/bundles",
            "https://user:pass@ny.mainnet.block-engine.jito.wtf/api/v1/bundles",
            ENDPOINTS[0] + "," + ENDPOINTS[0],
        ):
            with self.assertRaises(ValueError, msg=raw):
                parse_bundle_endpoints(raw)


class RegionOrderTests(unittest.TestCase):
    def test_configured_order_without_probes(self):
        self.assertEqual(order_regions(ENDPOINTS), ENDPOINTS)

    def test_probe_results_order_fastest_healthy_first(self):
        probes = [
            {"endpoint": "https://ny.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
             "ok": True, "latency_ms": 80.0},
            {"endpoint": "https://frankfurt.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
             "ok": True, "latency_ms": 20.0},
            {"endpoint": "https://tokyo.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
             "ok": False, "latency_ms": None},
        ]
        self.assertEqual(
            order_regions(ENDPOINTS, probes),
            (ENDPOINTS[1], ENDPOINTS[0], ENDPOINTS[2]),
        )

    def test_unknown_regions_keep_configured_order_as_fallback(self):
        probes = [{"endpoint": "https://tokyo.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
                   "ok": True, "latency_ms": 5.0}]
        self.assertEqual(
            order_regions(ENDPOINTS, probes),
            (ENDPOINTS[2], ENDPOINTS[0], ENDPOINTS[1]),
        )


class BuildBundleTests(unittest.TestCase):
    def setUp(self):
        self.keypair = Keypair()
        self.payer = str(self.keypair.pubkey())
        self.plan = authorized_plan()
        self.assertEqual(self.plan.status, "quote_only")

    def build(self, **overrides):
        kwargs = dict(
            swap_transactions_b64=[unsigned_tx(self.keypair.pubkey())],
            tip_plan=self.plan, tip_account=TIP_ACCOUNT, payer=self.payer,
            recent_blockhash=BLOCKHASH,
        )
        kwargs.update(overrides)
        return build_bundle(**kwargs)

    def test_builds_swap_plus_unsigned_tip_from_plan(self):
        bundle = self.build()
        self.assertEqual(len(bundle.transactions_b64), 2)
        self.assertEqual(bundle.tip_lamports, self.plan.tip_lamports)
        report = validate_bundle(bundle, tip_plan=self.plan)
        self.assertTrue(report["valid"])
        self.assertEqual(report["signed"], [False, False])
        with self.assertRaises(JitoBundleError):
            validate_bundle(bundle, require_signed=True)

    def test_tip_accounts_match_reconciliation_set(self):
        self.assertEqual(JITO_TIP_ACCOUNTS, _JITO_TIP_ACCOUNTS)

    def test_disabled_plan_is_rejected_never_fallback_tip(self):
        disabled = authorized_plan(p_landed_with_tip=Decimal("0.5"))
        self.assertEqual(disabled.status, "disabled")
        with self.assertRaises(JitoBundleError):
            self.build(tip_plan=disabled)

    def test_wrong_route_plan_rejected(self):
        plan = authorized_plan(route_mode="send_transaction")
        with self.assertRaises(JitoBundleError):
            self.build(tip_plan=plan)

    def test_unrecognized_tip_account_rejected(self):
        with self.assertRaises(JitoBundleError):
            self.build(tip_account=str(Pubkey.new_unique()))
        with self.assertRaises(JitoBundleError):
            build_tip_instruction(payer=self.payer, tip_account=self.payer, tip_lamports=1)

    def test_swap_payer_mismatch_and_bad_inputs_rejected(self):
        other = Keypair()
        with self.assertRaises(JitoBundleError):
            self.build(swap_transactions_b64=[unsigned_tx(other.pubkey())])
        with self.assertRaises(JitoBundleError):
            self.build(swap_transactions_b64=[])
        with self.assertRaises(JitoBundleError):
            self.build(swap_transactions_b64=["!!!not-base64!!!"])
        with self.assertRaises(JitoBundleError):
            self.build(recent_blockhash="not-a-hash")

    def test_validate_rejects_tampered_tip_amount(self):
        bundle = self.build()
        tampered = JitoBundle(
            bundle.transactions_b64, bundle.tip_lamports + 1,
            bundle.tip_account, bundle.payer,
        )
        with self.assertRaises(JitoBundleError):
            validate_bundle(tampered)

    def test_dry_run_reports_regions_and_payload_without_network(self):
        bundle = self.build()
        report = dry_run_bundle(bundle, endpoints=ENDPOINTS, tip_plan=self.plan)
        self.assertTrue(report["dry_run"])
        self.assertEqual(report["regions"], list(ENDPOINTS))
        payload = report["payload"]
        self.assertEqual(payload["method"], "sendBundle")
        self.assertEqual(payload["params"][0], list(bundle.transactions_b64))
        self.assertEqual(payload["params"][1], {"encoding": "base64"})
        self.assertEqual(bundle_payload(bundle), payload)


class SendBundleTests(unittest.TestCase):
    def setUp(self):
        self.keypair = Keypair()
        self.plan = authorized_plan()
        self.bundle = signed_bundle(self.keypair, self.plan)
        self.config = JitoBundleSenderConfig(True, ENDPOINTS, 1.5)

    def send(self, transport, **overrides):
        kwargs = dict(
            config=self.config, transport=transport, tip_plan=self.plan,
            gate_state=armed_gate_state(), amount_lamports=100_000_000,
            confirm=True,
        )
        kwargs.update(overrides)
        return asyncio.run(send_bundle(self.bundle, **kwargs))

    def test_flag_off_never_touches_transport(self):
        transport = FakeTransport([ok_response()])
        with self.assertRaises(JitoBundleError) as ctx:
            self.send(transport,
                      config=JitoBundleSenderConfig(False, ENDPOINTS, 1.5))
        self.assertEqual(str(ctx.exception), "jito_bundle_sender_disabled")
        self.assertEqual(transport.calls, [])

    def test_confirmation_and_live_gate_required(self):
        for overrides in (
            {"confirm": False},
            {"gate_state": None},
            {"gate_state": armed_gate_state(mode="disabled")},
            {"gate_state": armed_gate_state(kill_switch_engaged=True)},
            {"amount_lamports": 2_000_000_000},
        ):
            transport = FakeTransport([ok_response()])
            with self.assertRaises(JitoBundleError, msg=str(overrides)):
                self.send(transport, **overrides)
            self.assertEqual(transport.calls, [])

    def test_unsigned_bundle_never_sent(self):
        payer = str(self.keypair.pubkey())
        unsigned = build_bundle(
            swap_transactions_b64=[unsigned_tx(self.keypair.pubkey())],
            tip_plan=self.plan, tip_account=TIP_ACCOUNT, payer=payer,
            recent_blockhash=BLOCKHASH,
        )
        transport = FakeTransport([ok_response()])
        with self.assertRaises(JitoBundleError):
            asyncio.run(send_bundle(
                unsigned, config=self.config, transport=transport,
                tip_plan=self.plan, gate_state=armed_gate_state(),
                amount_lamports=100_000_000, confirm=True,
            ))
        self.assertEqual(transport.calls, [])

    def test_submits_to_fastest_region_and_stops(self):
        transport = FakeTransport([ok_response()])
        probes = [{"endpoint": "https://tokyo.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
                   "ok": True, "latency_ms": 5.0}]
        with patch.dict(os.environ, {
            "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
            "PUMPPILOT_LIVE_BROADCAST_APPROVED": "true",
        }):
            result = self.send(transport, probe_results=probes)
        self.assertEqual(result["status"], "submitted")
        self.assertEqual(result["endpoint"], ENDPOINTS[2])
        self.assertEqual(result["bundle_id"], "ab" * 32)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(transport.calls[0][1]["method"], "sendBundle")

    def test_falls_back_across_regions_on_failure(self):
        transport = FakeTransport([
            ConnectionError("down"),
            (503, b"busy"),
            ok_response("cd" * 32),
        ])
        with patch.dict(os.environ, {
            "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
            "PUMPPILOT_LIVE_BROADCAST_APPROVED": "true",
        }):
            result = self.send(transport)
        self.assertEqual(result["endpoint"], ENDPOINTS[2])
        self.assertEqual([a["ok"] for a in result["attempts"]], [False, False, True])

    def test_all_regions_failing_raises_with_attempts(self):
        transport = FakeTransport([(500, b"err")] * 3)
        with patch.dict(os.environ, {
            "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
            "PUMPPILOT_LIVE_BROADCAST_APPROVED": "true",
        }):
            with self.assertRaises(JitoBundleSendError) as ctx:
                self.send(transport)
        self.assertEqual(len(ctx.exception.attempts), 3)


if __name__ == "__main__":
    unittest.main()
