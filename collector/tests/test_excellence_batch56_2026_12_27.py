"""Batch 56: fast fork clock on the production localnet worker path
and the minContextSlot pin in the Pump curve auto-manifest.

(a) At the Agave default of 64 ticks/slot a localnet transaction
needs ~13-28 s of wall time to finalize on the production host,
beyond the backend's 5 s confirmation budget and the sealed 3 s
simulation-to-finalized evidence window, so no production-path
round trip could ever seal (measured pre-batch: airdrop finalization
28.5 s, buy leg local_validator_confirmation_timeout). The worker
now passes --ticks-per-slot 4 (the batch-54 lab-validated value) to
the runner, which forwards it to launch_fixture. The live-validator
E2E through this exact chain, with exact fee reconciliation, is
recorded in the batch-56 lab record; these tests pin the argument
plumbing and the resolver.

(b) The curve manifest's nine per-account reads per provider are
granted seconds apart by the free-tier queues, so a first pass can
fail only on slot geometry. Mirroring the batch-48 pin in
pump_fee_evidence, the manifest now re-reads BOTH providers once
with every read pinned at minContextSlot=max(slots observed) and
judges the pinned round with the identical bars. Same-slot byte
conflicts, owner mismatches and missing accounts are never retried.
"""
from __future__ import annotations

import asyncio
import base64
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from solders.pubkey import Pubkey

from collector import localnet_paper_worker as worker
from collector.local_p0_roundtrip import _auto_pump_manifest
from collector.local_p0_roundtrip import main as roundtrip_main
from collector.localnet_pump_fixture import launch_fixture
from collector.pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID,
    BUYBACK_FEE_RECIPIENT_WALLETS,
    PUMP_FEE_PROGRAM_ID,
    PUMP_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    WSOL_MINT,
)
from collector.tests.test_localnet_paper_worker import _Connection, _Pool, _Process
from collector.tests.test_token2022_localnet_policy import classic_mint

ENV = {
    "SOLANA_PROVIDER_A_HTTP": "https://rpc-a.example",
    "SOLANA_PROVIDER_B_HTTP": "https://rpc-b.example",
    "PUMP_LOCALNET_SOURCE_RPC": "https://rpc-a.example",
}
GENERIC = base64.b64encode(b"AQID").decode("ascii")


def _ata(owner: Pubkey, mint: Pubkey, program: Pubkey) -> str:
    return str(Pubkey.find_program_address(
        [bytes(owner), bytes(program), bytes(mint)],
        ASSOCIATED_TOKEN_PROGRAM_ID)[0])


class Batch56WorkerTicksTests(unittest.IsolatedAsyncioTestCase):
    def test_ticks_resolver_defaults_to_lab_validated_four(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("PAPER_LOCALNET_TICKS_PER_SLOT", None)
            self.assertEqual(worker._localnet_ticks_per_slot(), 4)
            self.assertEqual(worker.LOCALNET_TICKS_PER_SLOT_DEFAULT, 4)

    def test_ticks_resolver_accepts_env_override_in_range(self):
        for raw, expected in (("1", 1), ("8", 8), ("64", 64)):
            with patch.dict(os.environ, {"PAPER_LOCALNET_TICKS_PER_SLOT": raw}):
                self.assertEqual(worker._localnet_ticks_per_slot(), expected)

    def test_ticks_resolver_rejects_invalid_env(self):
        for raw in ("0", "65", "-1", "abc", "4.5"):
            with patch.dict(os.environ, {"PAPER_LOCALNET_TICKS_PER_SLOT": raw}):
                with self.assertRaises(RuntimeError):
                    worker._localnet_ticks_per_slot()

    def _intent(self):
        return {
            "intent_id": uuid4(),
            "account_id": uuid4(),
            "observation_id": "obs-" + "a" * 32,
            "mint": "M" * 32,
            "strategy_input_digest": "a" * 64,
            "strategy_input_envelope": "{}",
            "route_venue": "pumpswap",
            "pool_address": "P" * 32,
            "bonding_curve_address": None,
            "route_slot": 123,
            "route_observed_at_ms": 1_800_000_000_000,
            "quote_input_raw": 100_000_000,
            "route_fingerprint_sha256": "b" * 64,
        }

    async def _run_and_capture_command(self, env: dict):
        intent = self._intent()
        result = {
            "status": "P0_LOCALNET_BUY_SELL_JOURNALED",
            "intent_id": str(intent["intent_id"]),
            "account_id": str(intent["account_id"]),
            "mint": intent["mint"],
            "venue": intent["route_venue"],
            "pool_address": intent["pool_address"],
            "bonding_curve_address": None,
            "route_fingerprint_sha256": intent["route_fingerprint_sha256"],
            "cluster": "localnet",
            "broadcast_target": "127.0.0.1",
        }
        process = _Process(0, json.dumps(result).encode(), b"")
        with patch.dict(os.environ, env, clear=False):
            if "PAPER_LOCALNET_TICKS_PER_SLOT" not in env:
                os.environ.pop("PAPER_LOCALNET_TICKS_PER_SLOT", None)
            with patch(
                "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
                new=AsyncMock(return_value=process),
            ) as spawn:
                await worker._run_intent(_Pool(_Connection()), intent)
        return spawn.await_args.args

    async def test_run_intent_passes_default_fast_ticks_to_runner(self):
        command = await self._run_and_capture_command({})
        self.assertIn("--ticks-per-slot", command)
        self.assertEqual(command[command.index("--ticks-per-slot") + 1], "4")

    async def test_run_intent_passes_env_ticks_to_runner(self):
        command = await self._run_and_capture_command(
            {"PAPER_LOCALNET_TICKS_PER_SLOT": "7"})
        self.assertEqual(command[command.index("--ticks-per-slot") + 1], "7")


class Batch56RunnerCliTicksTests(unittest.TestCase):
    def test_cli_ticks_argument_defaults_none_and_parses(self):
        captured = {}

        async def fake_run(args):
            captured.update(vars(args))
            return {"status": "ok"}

        base = ["local_p0_roundtrip", "--auto-manifest", "--venue", "pump",
                "--mint", "M" * 32]
        with patch.object(sys, "argv", base), patch(
                "collector.local_p0_roundtrip._run", new=fake_run):
            with redirect_stdout(io.StringIO()):
                roundtrip_main()
        self.assertIsNone(captured["ticks_per_slot"])
        with patch.object(sys, "argv", base + ["--ticks-per-slot", "4"]), patch(
                "collector.local_p0_roundtrip._run", new=fake_run):
            with redirect_stdout(io.StringIO()):
                roundtrip_main()
        self.assertEqual(captured["ticks_per_slot"], 4)


class Batch56LaunchFixtureTicksTests(unittest.TestCase):
    def _manifest_path(self, directory: Path) -> Path:
        manifest = {
            "venue": "pump",
            "buyback_fee_recipient_wallet": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
            "accounts": {
                "base_mint": str(Pubkey.new_unique()),
                "quote_mint": str(WSOL_MINT),
                "base_token_program": str(TOKEN_PROGRAM_ID),
                "quote_token_program": str(TOKEN_PROGRAM_ID),
            },
        }
        path = directory / "manifest.json"
        path.write_text(json.dumps(manifest), encoding="utf-8")
        return path

    def _launch(self, ticks):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        commands = []

        class _FakeProcess:
            pid = 4242

            def poll(self):
                return None

            def terminate(self):
                return None

            def wait(self, timeout=None):
                return 0

        def fake_popen(command, **_kwargs):
            commands.append(command)
            return _FakeProcess()

        def fake_rpc(_url, method, _params=None, _bearer=None):
            if method == "getHealth":
                return {}
            return {"value": {"owner": "x", "data": ["AA==", "base64"]}}

        with patch.dict(os.environ, {
                "PUMP_LOCALNET_SOURCE_RPC": "https://rpc-a.example"}), patch(
                "collector.localnet_pump_fixture.shutil.which",
                return_value="/usr/bin/solana-test-validator"), patch(
                "collector.localnet_pump_fixture.subprocess.Popen",
                side_effect=fake_popen), patch(
                "collector.localnet_pump_fixture._rpc", side_effect=fake_rpc):
            with redirect_stdout(io.StringIO()):
                launch_fixture(self._manifest_path(root), root / "ledger",
                               rpc_port=8899, ticks_per_slot=ticks)
        return commands[0]

    def test_launch_fixture_forwards_ticks_to_validator_command(self):
        command = self._launch(4)
        self.assertEqual(command[command.index("--ticks-per-slot") + 1], "4")

    def test_launch_fixture_without_ticks_keeps_validator_default(self):
        command = self._launch(None)
        self.assertNotIn("--ticks-per-slot", command)

    def test_launch_fixture_rejects_out_of_range_ticks(self):
        with self.assertRaisesRegex(ValueError, "ticks_per_slot_out_of_range"):
            self._launch(0)
        with self.assertRaisesRegex(ValueError, "ticks_per_slot_out_of_range"):
            self._launch(65)


class _ManifestFake:
    """Programmable dual-provider getAccountInfo fake.

    attempt1/pinned overrides receive (provider, address, base) and
    return a replacement (slot, owner, data) tuple, the string
    "raise_fixture" to raise the fixture RPC error, or None to keep
    the base answer. Base answers carry identical bytes on both
    providers; slots are 500 (A) / 501 (B) unpinned and exactly the
    requested minContextSlot when pinned.
    """

    def __init__(self, mint: str, *, quote_ata: str = "present",
                 attempt1=None, pinned=None):
        mint_key = Pubkey.from_string(mint)
        self.curve = str(Pubkey.find_program_address(
            [b"bonding-curve", bytes(mint_key)], PUMP_PROGRAM_ID)[0])
        curve_key = Pubkey.from_string(self.curve)
        global_pda = str(Pubkey.find_program_address([b"global"], PUMP_PROGRAM_ID)[0])
        fee_config = str(Pubkey.find_program_address(
            [b"fee_config", bytes(PUMP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID)[0])
        event = str(Pubkey.find_program_address(
            [b"__event_authority"], PUMP_PROGRAM_ID)[0])
        self.ata_classic = _ata(curve_key, mint_key, TOKEN_PROGRAM_ID)
        self.ata_2022 = _ata(curve_key, mint_key, TOKEN_2022_PROGRAM_ID)
        self.ata_quote = _ata(curve_key, WSOL_MINT, TOKEN_PROGRAM_ID)
        curve_bytes = bytearray(206)
        curve_bytes[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_bytes[48] = 0
        self.owners = {
            mint: str(TOKEN_PROGRAM_ID), self.curve: str(PUMP_PROGRAM_ID),
            str(WSOL_MINT): str(TOKEN_PROGRAM_ID), global_pda: str(PUMP_PROGRAM_ID),
            fee_config: str(PUMP_FEE_PROGRAM_ID), event: str(PUMP_PROGRAM_ID),
            self.ata_classic: str(TOKEN_PROGRAM_ID),
            self.ata_2022: str(TOKEN_2022_PROGRAM_ID),
            self.ata_quote: str(TOKEN_PROGRAM_ID),
        }
        self.data = {
            mint: base64.b64encode(classic_mint()).decode("ascii"),
            self.curve: base64.b64encode(bytes(curve_bytes)).decode("ascii"),
            fee_config: GENERIC,
        }
        self.addresses = [
            mint, self.curve, str(WSOL_MINT), global_pda, fee_config, event,
            self.ata_classic, self.ata_2022, self.ata_quote,
        ]
        self.quote_ata = quote_ata
        self.attempt1 = attempt1
        self.pinned = pinned
        self.calls: list[tuple[str, str, int | None]] = []

    def _base(self, provider: str, address: str, pinned: int | None):
        slot = pinned if pinned is not None else (500 if provider == "a" else 501)
        if address == self.ata_2022:
            return slot, None, None
        if address == self.ata_quote and self.quote_ata == "absent":
            return slot, None, None
        return slot, self.owners[address], self.data.get(address, GENERIC)

    def __call__(self, url, _method, params, _bearer=None):
        provider = "a" if "rpc-a" in url else "b"
        address = params[0]
        config = params[1] if len(params) > 1 and isinstance(params[1], dict) else {}
        pinned = config.get("minContextSlot")
        self.calls.append((provider, address, pinned))
        base = self._base(provider, address, pinned)
        override = (self.pinned if pinned is not None else self.attempt1)
        if override is not None:
            replaced = override(provider, address, base)
            if replaced == "raise_fixture":
                raise RuntimeError("fixture_rpc_getAccountInfo_failed")
            if replaced is not None:
                base = replaced
        slot, owner, data = base
        if owner is None:
            return {"context": {"slot": slot}, "value": None}
        return {"context": {"slot": slot},
                "value": {"owner": owner, "data": [data, "base64"]}}


class Batch56CurveManifestPinTests(unittest.TestCase):
    def _run(self, fake: _ManifestFake, mint: str, **kwargs):
        with patch.dict(os.environ, ENV), patch(
                "collector.local_p0_roundtrip._rpc", side_effect=fake):
            return asyncio.run(_auto_pump_manifest(mint, **kwargs))

    def test_clean_first_pass_uses_one_round(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)
        manifest_path, selected = self._run(fake, mint)
        try:
            self.assertEqual(selected["dual_rpc_alignment_rounds"], 1)
            self.assertIsNone(selected["dual_rpc_pinned_slot"])
            self.assertEqual(len(fake.calls), 18)
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_pin_rescues_per_account_slot_disagreement(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)

        def attempt1(provider, address, base):
            if provider == "b" and address == fake.curve:
                return 510, base[1], base[2]
            return None

        fake.attempt1 = attempt1
        manifest_path, selected = self._run(fake, mint)
        try:
            self.assertEqual(selected["dual_rpc_alignment_rounds"], 2)
            self.assertEqual(selected["dual_rpc_pinned_slot"], 510)
            self.assertEqual(len(fake.calls), 36)
            pinned_calls = [c for c in fake.calls if c[2] is not None]
            self.assertEqual(len(pinned_calls), 18)
            self.assertTrue(all(c[2] == 510 for c in pinned_calls))
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_pin_rescues_global_skew(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)
        index = {address: i for i, address in enumerate(fake.addresses)}

        def attempt1(provider, address, base):
            return 500 + index[address], base[1], base[2]

        fake.attempt1 = attempt1
        manifest_path, selected = self._run(fake, mint)
        try:
            self.assertEqual(selected["dual_rpc_alignment_rounds"], 2)
            self.assertEqual(selected["dual_rpc_pinned_slot"], 508)
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_pin_rescues_route_freshness(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)
        manifest_path, selected = self._run(
            fake, mint, expected_curve=fake.curve, expected_route_slot=501)
        try:
            # First pass minimum slot is 500 < route slot 501; the
            # pinned round at 501 satisfies the unchanged bar.
            self.assertEqual(selected["dual_rpc_alignment_rounds"], 2)
            self.assertEqual(selected["dual_rpc_pinned_slot"], 501)
            self.assertEqual(selected["source_context_slot_min"], 501)
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_pin_rescues_quote_ata_existence_disagreement(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint, quote_ata="present")

        def attempt1(provider, address, base):
            if provider == "b" and address == fake.ata_quote:
                return 505, None, None
            return None

        def pinned(_provider, _address, base):
            if _address == fake.ata_quote:
                return base[0], None, None
            return None

        fake.attempt1 = attempt1
        fake.pinned = pinned
        manifest_path, selected = self._run(fake, mint)
        try:
            self.assertEqual(selected["dual_rpc_alignment_rounds"], 2)
            self.assertFalse(selected["curve_quote_ata_present"])
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_same_slot_data_conflict_never_retried(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)
        different = base64.b64encode(b"DIFFERENT").decode("ascii")

        def attempt1(provider, address, base):
            if provider == "b" and address == fake.addresses[4]:
                return 500, base[1], different
            if provider == "b":
                return 500, base[1], base[2]
            return None

        fake.attempt1 = attempt1
        with self.assertRaisesRegex(RuntimeError, "account_quorum_mismatch"):
            self._run(fake, mint)
        self.assertEqual(len(fake.calls), 18)

    def test_differing_slot_conflict_still_conflicts_after_pin(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)
        different = base64.b64encode(b"DIFFERENT").decode("ascii")

        def both_rounds(provider, address, base):
            if provider == "b" and address == fake.addresses[4]:
                return base[0], base[1], different
            return None

        fake.attempt1 = both_rounds
        fake.pinned = both_rounds
        with self.assertRaisesRegex(RuntimeError, "account_quorum_mismatch"):
            self._run(fake, mint)
        self.assertEqual(len(fake.calls), 36)

    def test_pinned_round_still_skewed_raises_slot_disagreement(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)

        def attempt1(provider, address, base):
            if provider == "b" and address == fake.curve:
                return 510, base[1], base[2]
            return None

        def pinned(provider, address, base):
            if provider == "b" and address == fake.curve:
                return 520, base[1], base[2]
            return None

        fake.attempt1 = attempt1
        fake.pinned = pinned
        with self.assertRaisesRegex(
                RuntimeError, "dual_rpc_slot_disagreement"):
            self._run(fake, mint)
        self.assertEqual(len(fake.calls), 36)

    def test_pinned_context_behind_is_slot_disagreement(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)

        def attempt1(provider, address, base):
            if provider == "b" and address == fake.curve:
                return 510, base[1], base[2]
            return None

        def pinned(provider, _address, _base):
            if provider == "b":
                return "raise_fixture"
            return None

        fake.attempt1 = attempt1
        fake.pinned = pinned
        with self.assertRaisesRegex(
                RuntimeError, "dual_rpc_slot_disagreement"):
            self._run(fake, mint)

    def test_behind_pin_response_is_slot_disagreement(self):
        mint = str(Pubkey.new_unique())
        fake = _ManifestFake(mint)

        def attempt1(provider, address, base):
            if provider == "b" and address == fake.curve:
                return 510, base[1], base[2]
            return None

        def pinned(provider, _address, base):
            if provider == "a":
                return 505, base[1], base[2]
            return None

        fake.attempt1 = attempt1
        fake.pinned = pinned
        with self.assertRaisesRegex(
                RuntimeError, "dual_rpc_slot_disagreement"):
            self._run(fake, mint)


if __name__ == "__main__":
    unittest.main()
