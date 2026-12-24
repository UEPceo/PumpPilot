import base64
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector.holder_samples import (
    HolderSampleError, _HOLDER_PROVIDER_FORBIDDEN_FAILURES,
    _HOLDER_PROVIDER_FORBIDDEN_UNTIL, _b58decode, _b58encode, _rpc,
    _safe_failure_reason as holder_failure_reason,
    census_agreement, observe_holder_sample_with_quorum, parse_token_account,
)
from collector.mint_authorities import TOKEN_PROGRAM, TOKEN_2022_PROGRAM, _safe_failure_reason as mint_failure_reason


# The production Alchemy gate floors pacing at 5 s; tests patch the
# constant (never env, which cannot lower it) to stay fast.
_ALCHEMY_PACING_PATCH = None


def setUpModule():
    global _ALCHEMY_PACING_PATCH
    _ALCHEMY_PACING_PATCH = patch(
        "collector.rpc_rate_limit.ALCHEMY_MIN_INTERVAL_SECONDS", 0.05)
    _ALCHEMY_PACING_PATCH.start()


def tearDownModule():
    _ALCHEMY_PACING_PATCH.stop()

class HolderSampleParserTests(unittest.TestCase):
    def setUp(self):
        self.mint_raw = bytes([7]) + bytes(31)
        self.owner_raw = bytes([9]) + bytes(31)
        self.mint = _b58encode(self.mint_raw)
        self.owner = _b58encode(self.owner_raw)

    def account_value(self, owner_program=TOKEN_PROGRAM, mint_raw=None, amount=1234, state=1):
        raw = bytearray(165)
        raw[0:32] = mint_raw if mint_raw is not None else self.mint_raw
        raw[32:64] = self.owner_raw
        raw[64:72] = amount.to_bytes(8, "little")
        raw[108] = state
        return {"owner": owner_program, "data": [base64.b64encode(raw).decode(), "base64"]}

    def test_base58_round_trip_preserves_leading_zero_bytes(self):
        raw = bytes(4) + bytes([17]) + bytes(27)
        self.assertEqual(_b58decode(_b58encode(raw)), raw)

    def test_parses_token_account_and_maps_owner(self):
        result = parse_token_account(self.mint, TOKEN_PROGRAM, "token-account", self.account_value())
        self.assertEqual(result["owner"], self.owner)
        self.assertEqual(result["amount_raw"], "1234")

    def test_supports_token_2022_account_base_layout(self):
        result = parse_token_account(
            self.mint, TOKEN_2022_PROGRAM, "token-account",
            self.account_value(owner_program=TOKEN_2022_PROGRAM),
        )
        self.assertEqual(result["amount_raw"], "1234")

    def test_rejects_program_mint_and_uninitialized_mismatch(self):
        with self.assertRaisesRegex(HolderSampleError, "token_account_owner_program_mismatch"):
            parse_token_account(self.mint, TOKEN_PROGRAM, "token-account",
                                self.account_value(owner_program=TOKEN_2022_PROGRAM))
        with self.assertRaisesRegex(HolderSampleError, "token_account_mint_mismatch"):
            parse_token_account(self.mint, TOKEN_PROGRAM, "token-account",
                                self.account_value(mint_raw=bytes(32)))
        with self.assertRaisesRegex(HolderSampleError, "token_account_not_initialized"):
            parse_token_account(self.mint, TOKEN_PROGRAM, "token-account",
                                self.account_value(state=0))


class HolderSampleQuorumDiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        _HOLDER_PROVIDER_FORBIDDEN_UNTIL.clear()
        _HOLDER_PROVIDER_FORBIDDEN_FAILURES.clear()

    def test_http_status_is_reported_without_endpoint_or_credentials(self):
        class HttpFailure(Exception):
            status = 429
        self.assertEqual(holder_failure_reason(HttpFailure("sensitive response text")), "http_429")
        self.assertEqual(mint_failure_reason(HttpFailure("sensitive response text")), "http_429")
        HttpFailure.status = 403
        self.assertEqual(holder_failure_reason(HttpFailure("sensitive response text")), "http_403")
        self.assertEqual(holder_failure_reason(TimeoutError()), "TimeoutError")

    async def test_http_403_enters_provider_cooldown_without_repeating_request(self):
        class Response:
            status = 403
            headers = {}
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
        class Session:
            def __init__(self): self.calls = 0
            def post(self, *args, **kwargs):
                self.calls += 1
                return Response()
        provider = SimpleNamespace(
            provider_id="chainstack", http_url="https://rpc.example", bearer_token="",
        )
        session = Session()
        _HOLDER_PROVIDER_FORBIDDEN_UNTIL.clear()
        _HOLDER_PROVIDER_FORBIDDEN_FAILURES.clear()
        with patch("collector.holder_samples.time.monotonic", return_value=1000), patch(
            "collector.holder_samples.wait_for_provider_slot", new=AsyncMock()
        ):
            with self.assertRaisesRegex(HolderSampleError, "holder_provider_http_403"):
                await _rpc(session, provider, "getTokenLargestAccounts", ["mint", {"commitment": "confirmed"}])
            with self.assertRaisesRegex(HolderSampleError, "holder_provider_method_cooldown"):
                await _rpc(session, provider, "getTokenLargestAccounts", ["mint", {"commitment": "confirmed"}])
        self.assertEqual(session.calls, 1)
        self.assertEqual(_HOLDER_PROVIDER_FORBIDDEN_FAILURES["chainstack"], 1)
        # 403 = method not offered to these credentials: probe rarely.
        self.assertEqual(_HOLDER_PROVIDER_FORBIDDEN_UNTIL["chainstack"], 1900)

    async def test_largest_accounts_429_cools_down_without_a_second_request(self):
        class Response:
            status = 429
            headers = {"Retry-After": "1"}
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
            def raise_for_status(self):
                raise RuntimeError("http_429")
        class Session:
            def __init__(self): self.calls = 0
            def post(self, *args, **kwargs):
                self.calls += 1
                return Response()
        provider = SimpleNamespace(
            provider_id="solana-public", http_url="https://api.mainnet-beta.solana.com", bearer_token="",
        )
        session = Session()
        _HOLDER_PROVIDER_FORBIDDEN_UNTIL.clear()
        _HOLDER_PROVIDER_FORBIDDEN_FAILURES.clear()
        with patch("collector.holder_samples.time.monotonic", return_value=1000), patch(
            "collector.holder_samples.wait_for_provider_slot", new=AsyncMock()
        ), patch("collector.holder_samples.record_provider_rate_limit") as global_limit:
            with self.assertRaisesRegex(HolderSampleError, "holder_provider_http_429"):
                await _rpc(session, provider, "getTokenLargestAccounts", ["mint", {"commitment": "confirmed"}])
            with self.assertRaisesRegex(HolderSampleError, "holder_provider_method_cooldown"):
                await _rpc(session, provider, "getTokenLargestAccounts", ["mint", {"commitment": "confirmed"}])
        self.assertEqual(session.calls, 1)
        # A method-specific 429 must not freeze decode/authority on the
        # same provider; only this method backs off (120 s).
        global_limit.assert_not_called()
        self.assertEqual(_HOLDER_PROVIDER_FORBIDDEN_UNTIL["solana-public"], 1120)

    async def test_multiple_accounts_429_still_records_shared_provider_cooldown(self):
        class Response:
            status = 429
            headers = {"Retry-After": "7"}
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
        class Session:
            def post(self, *args, **kwargs): return Response()
        provider = SimpleNamespace(
            provider_id="solana-public", http_url="https://api.mainnet-beta.solana.com", bearer_token="",
        )
        with patch("collector.holder_samples.wait_for_provider_slot", new=AsyncMock()), patch(
            "collector.holder_samples.record_provider_rate_limit"
        ) as global_limit:
            with self.assertRaisesRegex(HolderSampleError, "holder_provider_http_429"):
                await _rpc(session=Session(), provider=provider, method="getMultipleAccounts",
                           params=[["acct"], {"encoding": "base64"}])
        global_limit.assert_called_once_with("solana-public", "7", method="getMultipleAccounts")
        self.assertNotIn("solana-public", _HOLDER_PROVIDER_FORBIDDEN_UNTIL)

    async def test_holder_provider_cooldown_expires_and_success_resets_failure_count(self):
        class Response:
            status = 200
            headers = {}
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
            def raise_for_status(self): return None
            async def json(self, content_type=None):
                return {"result": {"context": {"slot": 100}, "value": []}}
        class Session:
            def post(self, *args, **kwargs): return Response()
        provider = SimpleNamespace(
            provider_id="publicnode", http_url="https://rpc.example", bearer_token="",
        )
        _HOLDER_PROVIDER_FORBIDDEN_UNTIL["publicnode"] = 1500
        _HOLDER_PROVIDER_FORBIDDEN_FAILURES["publicnode"] = 2
        with patch("collector.holder_samples.time.monotonic", return_value=1600), patch(
            "collector.holder_samples.wait_for_provider_slot", new=AsyncMock()
        ):
            result = await _rpc(Session(), provider, "getTokenLargestAccounts", ["mint", {"commitment": "confirmed"}])
        self.assertEqual(result["context"]["slot"], 100)
        self.assertNotIn("publicnode", _HOLDER_PROVIDER_FORBIDDEN_UNTIL)
        self.assertNotIn("publicnode", _HOLDER_PROVIDER_FORBIDDEN_FAILURES)

    async def test_partial_quorum_reports_safe_provider_failure_reasons(self):
        providers = [SimpleNamespace(provider_id="chainstack"), SimpleNamespace(provider_id="publicnode")]
        failures = [HolderSampleError("holder_mapping_slot_mismatch"), TimeoutError()]
        with patch("collector.holder_samples.fetch_holder_sample", new=AsyncMock(side_effect=failures)), \
             patch("collector.holder_samples.persist_holder_sample_pair", new=AsyncMock()) as persist:
            result = await observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", TOKEN_PROGRAM, "1000"
            )
        persist.assert_not_awaited()
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["provider_count"], 0)
        self.assertEqual(result["failure_reasons"], [
            {"provider_id": "chainstack", "reason": "holder_mapping_slot_mismatch"},
            {"provider_id": "publicnode", "reason": "TimeoutError"},
        ])

    async def test_slot_spread_only_retries_older_provider_once_charged(self):
        from datetime import datetime, timezone
        def sample(provider_id, slot):
            return {
                "provider_id": provider_id, "slot": slot,
                "observed_at": datetime.now(timezone.utc),
                "owner_program": TOKEN_PROGRAM, "supply_raw": "1000000",
                "account_count": 20, "mapped_owner_count": 20,
                "mapped_account_count": 20,
                "owner_mapping_coverage_pct": "100.0000",
                "top10_account_balance_pct": "79.0000",
                "accounts": [
                    {"token_account": f"acct-{i}", "owner": "o",
                     "amount_raw": "1000"} for i in range(20)],
            }
        providers = [SimpleNamespace(provider_id="alchemy"),
                     SimpleNamespace(provider_id="orbitflare")]
        # Batch 20: a condemned retry (predicted wait >10 s) is
        # skipped; clear any interval stamp an earlier test left
        # so this test exercises the viable-retry path.
        from collector.holder_samples import _HOLDER_LARGEST_LAST_AT
        _HOLDER_LARGEST_LAST_AT.pop("alchemy", None)
        _HOLDER_LARGEST_LAST_AT.pop("orbitflare", None)
        fetch = AsyncMock(side_effect=[
            sample("alchemy", 100), sample("orbitflare", 140),
            sample("alchemy", 138),
        ])
        charge = AsyncMock(return_value=True)
        with patch("collector.holder_samples.fetch_holder_sample", new=fetch), \
             patch("collector.holder_samples.persist_holder_sample_pair",
                   new=AsyncMock()) as persist_pair:
            result = await observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", TOKEN_PROGRAM,
                "1000000", charge_retry=charge)
        self.assertEqual(result["status"], "available")
        self.assertEqual(result["slot_spread"], 2)
        persist_pair.assert_awaited_once()
        charge.assert_awaited_once_with(providers[0])
        self.assertEqual(fetch.await_count, 3)


if __name__ == "__main__":
    unittest.main()


class HolderDualAgreementTests(unittest.TestCase):
    def sample(self, slot=100, top10="79.0000", accounts=20, supply="1000000"):
        return {
            "slot": slot, "top10_account_balance_pct": top10,
            "owner_program": TOKEN_PROGRAM, "supply_raw": supply,
            "accounts": [
                {"token_account": f"acct-{index}", "owner": "owner",
                 "amount_raw": "1000"}
                for index in range(accounts)
            ],
        }

    def test_agreement_within_tolerance_reports_conservative_top10(self):
        from collector.holder_samples import holder_agreement
        verdict = holder_agreement(self.sample(), self.sample(slot=120, top10="79.4000"))
        self.assertTrue(verdict["agreement"])
        self.assertEqual(verdict["top10_account_balance_pct"], "79.4000")
        self.assertEqual(verdict["slot_spread"], 20)

    def test_disagreement_names_reason(self):
        from collector.holder_samples import holder_agreement
        verdict = holder_agreement(self.sample(), self.sample(top10="80.0000"))
        self.assertFalse(verdict["agreement"])
        self.assertIn("top10_tolerance", verdict["reason"])
        verdict = holder_agreement(self.sample(), self.sample(slot=200))
        self.assertIn("slot_spread", verdict["reason"])
        verdict = holder_agreement(self.sample(), self.sample(supply="999"))
        self.assertIn("supply", verdict["reason"])


class HolderExternalConfigTests(unittest.IsolatedAsyncioTestCase):
    async def test_missing_helius_key_is_named_gap_never_single_provider(self):
        import os
        from unittest.mock import patch as mock_patch
        from collector.holder_samples import observe_holder_sample_external
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_C_ID": "alchemy",
            "SOLANA_PROVIDER_C_HTTP": "https://example.invalid/v2/key",
            "SOLANA_PROVIDER_D_ID": "helius",
            "SOLANA_PROVIDER_D_HTTP": "",
        }
        with mock_patch.dict(os.environ, env, clear=False):
            result = await observe_holder_sample_external(
                object(), object(), "mint", TOKEN_PROGRAM, "1000",
            )
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["provider_count"], 0)
        self.assertEqual(
            result["failure_reasons"],
            [{"provider_id": "helius",
              "reason": "holder_provider_not_configured:helius"}],
        )

    def test_orbitflare_kind_configures_provider_d(self):
        from collector.provider_pair import configured_holder_providers
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_C_ID": "alchemy",
            "SOLANA_PROVIDER_C_HTTP": "https://example.invalid/v2/key",
            "SOLANA_PROVIDER_D_ID": "orbitflare",
            "SOLANA_PROVIDER_D_KIND": "orbitflare",
            "SOLANA_PROVIDER_D_HTTP": "https://example.invalid/rpc",
        }
        providers = configured_holder_providers(env)
        self.assertEqual([kind for _pid, _url, kind in providers],
                         ["alchemy", "orbitflare"])

    def test_sample_costs_and_caps(self):
        from collector.holder_samples import holder_monthly_cap, holder_sample_cost
        self.assertEqual(holder_sample_cost("alchemy"), 40)
        self.assertEqual(holder_sample_cost("helius"), 2)
        self.assertEqual(holder_sample_cost("solanatracker"), 2)
        self.assertEqual(holder_sample_cost("orbitflare"), 2)
        self.assertEqual(holder_monthly_cap("alchemy"), 3_000_000)
        self.assertEqual(holder_monthly_cap("helius"), 200_000)
        self.assertEqual(holder_monthly_cap("solanatracker"), 400_000)
        self.assertEqual(holder_monthly_cap("orbitflare"), 400_000)


class HolderDriftAndBackoffTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        from collector import holder_samples as hs
        hs._HOLDER_PROVIDER_FORBIDDEN_UNTIL.clear()
        hs._HOLDER_PROVIDER_FORBIDDEN_FAILURES.clear()
        hs._HOLDER_PROVIDER_COOLDOWN_REASON.clear()
        hs._HOLDER_MINT_BACKOFF_UNTIL.clear()
        hs._HOLDER_MINT_BACKOFF_FAILURES.clear()
        hs._HOLDER_MINT_BACKOFF_REASON.clear()

    async def test_balance_drift_uses_largest_snapshot_amounts(self):
        from collector.holder_samples import fetch_holder_sample, _b58encode
        mint_raw = bytes([7]) + bytes(31)
        mint = _b58encode(mint_raw)
        raw = bytearray(165)
        raw[0:32] = mint_raw
        raw[32:64] = bytes([9]) + bytes(31)
        raw[64:72] = (900).to_bytes(8, "little")  # vault traded since largest snapshot
        raw[108] = 1
        account = {"owner": TOKEN_PROGRAM,
                   "data": [base64.b64encode(raw).decode(), "base64"]}
        responses = [
            {"context": {"slot": 100},
             "value": [{"address": "acct", "amount": "1000"}]},
            {"context": {"slot": 104}, "value": [account]},
        ]
        provider = SimpleNamespace(provider_id="alchemy", http_url="https://x", bearer_token="")
        with patch("collector.holder_samples._rpc", new=AsyncMock(side_effect=responses)):
            sample = await fetch_holder_sample(object(), provider, mint, TOKEN_PROGRAM, "10000")
        self.assertEqual(sample["accounts"][0]["amount_raw"], "1000")
        self.assertEqual(sample["accounts"][0]["mapped_amount_raw"], "900")
        self.assertEqual(sample["balance_drift_accounts"], 1)
        self.assertEqual(sample["top10_account_balance_pct"], "10.0000")

    async def test_cooldown_reason_is_concrete_and_precharge(self):
        import os, time
        from collector import holder_samples as hs
        hs._HOLDER_PROVIDER_FORBIDDEN_UNTIL["helius"] = time.monotonic() + 120
        hs._HOLDER_PROVIDER_COOLDOWN_REASON["helius"] = "http_429"
        env = {
            "SOLANA_PROVIDER_C_ID": "alchemy",
            "SOLANA_PROVIDER_C_HTTP": "https://example.invalid/v2/key",
            "SOLANA_PROVIDER_D_ID": "helius",
            "SOLANA_PROVIDER_D_HTTP": "https://example.invalid/?api-key=key",
        }
        with patch.dict(os.environ, env, clear=False), patch(
            "collector.holder_samples._charge_holder_budget_pair", new=AsyncMock()
        ) as charge:
            result = await hs.observe_holder_sample_external(
                object(), object(), "mint", TOKEN_PROGRAM, "1000")
        charge.assert_not_awaited()
        self.assertEqual(result["failure_reasons"], [
            {"provider_id": "helius",
             "reason": "holder_provider_method_cooldown:http_429"}])


class CensusAgreementTests(unittest.TestCase):
    def census(self, accounted, slot=100, supply="1000000"):
        return {"accounted_raw": str(accounted), "slot": slot,
                "supply_raw": supply, "account_count": 500,
                "related_raw": "0", "related_digest": "d" * 64}

    def test_agreement_reports_smaller_accounted(self):
        verdict = census_agreement(self.census(900000), self.census(902000, slot=120))
        self.assertTrue(verdict["agreement"])
        self.assertEqual(verdict["accounted_raw"], "900000")
        self.assertEqual(verdict["accounted_pct"], "90.0000")

    def test_disagreement_names_reason(self):
        verdict = census_agreement(self.census(900000), self.census(800000))
        self.assertFalse(verdict["agreement"])
        self.assertIn("accounted_tolerance", verdict["reason"])
        verdict = census_agreement(self.census(900000), self.census(900000, slot=200))
        self.assertIn("slot_spread", verdict["reason"])


class CensusSubstitutionPersistTests(unittest.IsolatedAsyncioTestCase):
    async def test_substituted_census_persists_onto_sample_row(self):
        # Regression 2026-12-18: Alchemy census substituted by
        # solana-public persisted WHERE provider_id='solana-public',
        # a row that does not exist; census lost, bound arithmetic.
        from datetime import datetime, timezone
        import collector.holder_samples as hs

        persisted = []

        async def fake_persist(pool, censuses, status, reason):
            for census in censuses:
                persisted.append((census.get("row_provider_id"),
                                  census["provider_id"], status))

        async def fake_fetch(session, provider, mint, program, supply):
            return {"mint": mint, "provider_id": provider.provider_id,
                    "accounted_raw": "990000", "account_count": 500,
                    "slot": 100, "supply_raw": supply,
                    "observed_at": datetime.now(timezone.utc)}

        providers = [hs.HolderProvider("alchemy", "https://a.example", "alchemy"),
                     hs.HolderProvider("orbitflare", "https://o.example", "orbitflare")]
        with patch.object(hs, "_charge_holder_budget_pair",
                          AsyncMock(return_value=None)), \
             patch.object(hs, "_census_fresh_existing",
                          AsyncMock(return_value=False)), \
             patch.object(hs, "_load_related_set",
                          AsyncMock(return_value=("creator", set(), "d" * 64))), \
             patch.object(hs, "fetch_holder_census", side_effect=fake_fetch), \
             patch.object(hs, "_persist_holder_census_pair", side_effect=fake_persist):
            result = await hs._observe_holder_census(
                object(), object(), providers, "mint", TOKEN_PROGRAM,
                "1000000", [{"amount_raw": "100000"}])
        self.assertEqual(result["status"], "available")
        self.assertEqual(persisted, [("alchemy", "solana-public", "available"),
                                     ("orbitflare", "orbitflare", "available")])
        # Sequential: substitution (solana-public) attempted first.


class _PairChargeConn:
    def __init__(self, used_by_provider):
        self.used_by_provider = used_by_provider
        self.executed = []

    def transaction(self):
        conn = self

        class _Tx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *args):
                return False
        return _Tx()

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        return "OK"

    async def fetchval(self, sql, *args):
        return self.used_by_provider.get(args[0], 0)


class _PairChargePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class _Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *args):
                return False
        return _Acquire()


class AtomicPairChargeTests(unittest.IsolatedAsyncioTestCase):
    async def test_refused_second_witness_charges_neither(self):
        import collector.holder_samples as hs
        # OrbitFlare cap 400_000; sample cost 2. Used 399_999 refuses.
        conn = _PairChargeConn({"orbitflare": 399_999, "helius": 0})
        providers = [
            hs.HolderProvider("helius", "https://h.example", "helius"),
            hs.HolderProvider("orbitflare", "https://o.example", "orbitflare"),
        ]
        refused = await hs._charge_holder_budget_pair(
            _PairChargePool(conn), [(p, None) for p in providers])
        self.assertEqual(refused.provider_id, "orbitflare")
        inserts = [sql for sql, _ in conn.executed
                   if "INSERT INTO collector_holder_provider_usage" in sql]
        self.assertEqual(inserts, [])
        locks = [args[0] for sql, args in conn.executed
                 if "pg_advisory_xact_lock" in sql]
        # Deterministic lock order by provider_id (deadlock-free).
        self.assertEqual(
            locks,
            sorted(locks))

    async def test_pair_charges_both_when_caps_allow(self):
        import collector.holder_samples as hs
        conn = _PairChargeConn({})
        providers = [
            hs.HolderProvider("helius", "https://h.example", "helius"),
            hs.HolderProvider("orbitflare", "https://o.example", "orbitflare"),
        ]
        refused = await hs._charge_holder_budget_pair(
            _PairChargePool(conn), [(p, None) for p in providers])
        self.assertIsNone(refused)
        inserts = [args for sql, args in conn.executed
                   if "INSERT INTO collector_holder_provider_usage" in sql]
        # Two methods per provider.
        self.assertEqual(len(inserts), 4)

    async def test_unknown_kind_in_pair_charges_neither(self):
        import collector.holder_samples as hs
        conn = _PairChargeConn({})
        providers = [
            hs.HolderProvider("helius", "https://h.example", "helius"),
            hs.HolderProvider("x", "https://x.example", "mystery"),
        ]
        refused = await hs._charge_holder_budget_pair(
            _PairChargePool(conn), [(p, None) for p in providers])
        self.assertEqual(refused.provider_id, "x")
        self.assertEqual(conn.executed, [])


class CensusQueueBatch5Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        import collector.holder_samples as hs
        self.hs = hs
        hs._reset_census_queue_for_tests()

    def tearDown(self):
        self.hs._reset_census_queue_for_tests()

    def _providers(self):
        return [
            self.hs.HolderProvider("alchemy", "https://a", "alchemy"),
            self.hs.HolderProvider("orbitflare", "https://o", "orbitflare"),
        ]

    async def test_duplicate_enqueue_replaces_payload_with_fresh(self):
        hs = self.hs
        observed = []

        async def fake_observe(pool, session, providers, mint, owner,
                               supply, accounts):
            observed.append((supply, accounts))
            return {"status": "available"}

        with patch.object(hs, "_observe_holder_census",
                          side_effect=fake_observe), \
             patch.object(hs, "_census_mint_still_hot",
                          AsyncMock(return_value=True)):
            # Block the worker on a first mint so the second mint's
            # duplicate lands while still queued.
            gate = __import__("asyncio").Event()
            real_fake = fake_observe

            async def gated(pool, session, providers, mint, owner,
                            supply, accounts):
                if mint == "mint-blocker":
                    await gate.wait()
                return await real_fake(
                    pool, session, providers, mint, owner, supply, accounts)

            with patch.object(hs, "_observe_holder_census",
                              side_effect=gated):
                first = hs._enqueue_holder_census(
                    object(), object(), self._providers(), "mint-blocker",
                    "prog", "1000000", [{"amount_raw": "100000"}])
                self.assertEqual(first["status"], "queued")
                queued = hs._enqueue_holder_census(
                    object(), object(), self._providers(), "mint-target",
                    "prog", "1000000", [{"amount_raw": "100000"}])
                replaced = hs._enqueue_holder_census(
                    object(), object(), self._providers(), "mint-target",
                    "prog", "2000000", [{"amount_raw": "200000"}])
                self.assertEqual(queued["status"], "queued")
                self.assertEqual(
                    replaced["status"], "queued_duplicate_replaced")
                gate.set()
                await hs._CENSUS_QUEUE.join()
        # Blocker ran first; the target census ran once, with the
        # fresh payload, not the stale queued one.
        self.assertEqual(observed, [
            ("1000000", [{"amount_raw": "100000"}]),
            ("2000000", [{"amount_raw": "200000"}]),
        ])

    async def test_dequeue_revalidates_hot_and_spends_nothing(self):
        hs = self.hs
        with patch.object(hs, "_observe_holder_census",
                          new=AsyncMock()) as observe, \
             patch.object(hs, "_census_mint_still_hot",
                          AsyncMock(return_value=False)):
            result = hs._enqueue_holder_census(
                object(), object(), self._providers(), "mint-cold",
                "prog", "1000000", [{"amount_raw": "100000"}])
            self.assertEqual(result["status"], "queued")
            await hs._CENSUS_QUEUE.join()
        observe.assert_not_awaited()

    async def test_expired_total_deadline_drops_without_spending(self):
        hs = self.hs
        with patch.object(hs, "_observe_holder_census",
                          new=AsyncMock()) as observe, \
             patch.object(hs, "_census_mint_still_hot",
                          AsyncMock(return_value=True)), \
             patch.object(hs, "CENSUS_TOTAL_DEADLINE_SECONDS", 0.0):
            hs._enqueue_holder_census(
                object(), object(), self._providers(), "mint-late",
                "prog", "1000000", [{"amount_raw": "100000"}])
            await hs._CENSUS_QUEUE.join()
        observe.assert_not_awaited()


class HolderRpcEvidencePriorityTests(unittest.IsolatedAsyncioTestCase):
    async def test_rpc_uses_evidence_priority_with_deadline(self):
        import collector.holder_samples as hs
        provider = hs.HolderProvider("orbitflare", "https://o", "orbitflare")
        waits = []

        async def fake_wait(provider_id, **kwargs):
            waits.append((provider_id, kwargs))

        class _Response:
            status = 200
            headers = {}

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def json(self, content_type=None):
                return {"result": {"context": {"slot": 100}, "value": []}}

        class _Session:
            def post(self, url, json=None, headers=None):
                return _Response()

        with patch.object(hs, "wait_for_provider_slot",
                          side_effect=fake_wait):
            result = await hs._rpc(
                _Session(), provider, "getProgramAccounts", [])
        self.assertEqual(result["context"]["slot"], 100)
        self.assertEqual(len(waits), 1)
        self.assertEqual(waits[0][1]["priority"], "evidence")
        self.assertEqual(
            waits[0][1]["deadline_seconds"],
            hs.HOLDER_EVIDENCE_DEADLINE_SECONDS)

    async def test_rpc_slot_deadline_is_named_fail_closed(self):
        import collector.holder_samples as hs
        provider = hs.HolderProvider("orbitflare", "https://o", "orbitflare")
        with patch.object(
                hs, "wait_for_provider_slot",
                AsyncMock(side_effect=TimeoutError("rpc_slot_deadline_expired"))):
            with self.assertRaises(HolderSampleError) as ctx:
                await hs._rpc(object(), provider, "getProgramAccounts", [])
        self.assertEqual(
            str(ctx.exception),
            "holder_rpc_slot_deadline_expired:getProgramAccounts")
