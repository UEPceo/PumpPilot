import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from collector.rpc_rate_limit import (
    _GLOBAL_COOLDOWN_TASKS,
    _PROVIDER_RATE_STATES,
    configure_global_rpc_pacing_pool,
    reset_provider_rate_limits_for_tests,
    _SlotWaiter,
    _choose_waiter,
    ProviderRateState,
    provider_id_for_url,
    record_provider_rate_limit,
    provider_rate_metrics_snapshot,
    validate_provider_rate_limit_config,
    _429_cooldown_seconds,
    _background_max_defer_seconds,
    _decode_background_ratio,
    _minimum_interval_seconds,
    wait_for_provider_slot,
)
from collector.worker import _record_provider_rate_limit


class _FakeGlobalPacingPool:
    """In-memory rpc_provider_pacing: same claim/cooldown semantics as SQL."""

    def __init__(self, fail=False):
        self.rows = {}
        self.claim_sql = []
        self.cooldown_calls = []
        self.fail = fail

    def acquire(self, timeout=None):
        pool = self

        class _Acquire:
            async def __aenter__(self):
                if pool.fail:
                    raise ConnectionError("db down")
                return pool

            async def __aexit__(self, *exc):
                return False

        return _Acquire()

    async def fetchrow(self, sql, provider_id, interval, *args, timeout=None):
        self.claim_sql.append(sql)
        now = asyncio.get_running_loop().time()
        row = self.rows.setdefault(
            provider_id, {"next": 0.0, "cooldown": 0.0})
        due = max(row["next"], row["cooldown"])
        if due <= now:
            row["next"] = now + interval
            return {"claimed": True, "is_head": True, "wait_seconds": interval}
        return {"claimed": False, "is_head": True, "wait_seconds": due - now}

    async def execute(self, sql, provider_id, delay=None, base=None, timeout=None):
        if "rpc_slot_tickets" in sql:
            return "DELETE 1"
        self.cooldown_calls.append((sql, provider_id, delay, base))
        now = asyncio.get_running_loop().time()
        row = self.rows.setdefault(
            provider_id, {"next": 0.0, "cooldown": 0.0})
        # Simulate the DB cooldown expiring soon so the test stays fast;
        # the asserted delay argument is the real shared cooldown.
        row["cooldown"] = max(row["cooldown"], now + 0.2)
        return "INSERT 0 1"


class SharedProviderRateLimitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        reset_provider_rate_limits_for_tests()

    async def asyncTearDown(self):
        reset_provider_rate_limits_for_tests()

    async def test_url_and_worker_paths_share_the_same_provider_state(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "helius",
            "SOLANA_PROVIDER_A_HTTP": "https://rpc-a.example",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.5",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(provider_id_for_url("https://rpc-a.example"), "helius")
            with patch("collector.rpc_rate_limit.asyncio.sleep", new=AsyncMock()):
                await wait_for_provider_slot(provider_id_for_url("https://rpc-a.example"))
                first = _PROVIDER_RATE_STATES["helius"].next_request_at
            _record_provider_rate_limit("helius", "45")
            self.assertGreater(_PROVIDER_RATE_STATES["helius"].cooldown_until, first)

    async def test_429_cooldown_is_shared_and_honours_retry_after(self):
        with patch.dict("os.environ", {"COLLECTOR_RPC_429_COOLDOWN_SECONDS": "30"}):
            delay = record_provider_rate_limit("helius", "45")
            state = _PROVIDER_RATE_STATES["helius"]
            self.assertEqual(delay, 45.0)
            self.assertGreater(state.cooldown_until, asyncio.get_running_loop().time())
            # Second consecutive 429 doubles the shared cooldown.
            self.assertEqual(_record_provider_rate_limit("helius", "5"), 60.0)

    async def test_unknown_url_uses_its_host_as_isolated_provider_key(self):
        self.assertEqual(
            provider_id_for_url("https://other-rpc.example/path"),
            "other-rpc.example",
        )

    async def test_tiebreaker_url_resolves_to_the_configured_id(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_A_HTTP": "https://solana-rpc.publicnode.com",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_B_HTTP": "https://api.mainnet-beta.solana.com",
            "SOLANA_PROVIDER_C_ID": "alchemy",
            "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/key",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(
                provider_id_for_url("https://solana-mainnet.g.alchemy.com/v2/key"),
                "alchemy",
            )
            # The pair still resolves to its own ids.
            self.assertEqual(
                provider_id_for_url("https://solana-rpc.publicnode.com"), "publicnode")
            self.assertEqual(
                provider_id_for_url("https://api.mainnet-beta.solana.com"), "solana-public")

    async def test_tiebreaker_url_without_id_falls_back_to_the_suffix(self):
        # Alchemy hosts canonicalize to the one global gate state even
        # without a configured id or with a different URL spelling, so
        # holders/census/tiebreak/witness can never split the rate.
        env = {
            "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/key",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(
                provider_id_for_url("https://solana-mainnet.g.alchemy.com/v2/key"),
                "alchemy")
            self.assertEqual(
                provider_id_for_url(
                    "https://solana-mainnet.g.alchemy.com/v2/other-key/"),
                "alchemy")

    def test_alchemy_interval_floor_cannot_be_lowered_by_env(self):
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
               "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C": "0.05",
               "SOLANA_PROVIDER_C_ID": "alchemy"}
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(_minimum_interval_seconds("alchemy"), 5.0)
            self.assertEqual(
                _minimum_interval_seconds("solana-mainnet.g.alchemy.com"), 5.0)
            self.assertEqual(_minimum_interval_seconds("publicnode"), 0.05)

    def test_provider_d_orbitflare_interval_floor_cannot_be_lowered_by_env(self):
        # D/OrbitFlare keeps >=5 s spacing in code, like Alchemy:
        # neither the shared interval nor a _D override may pace the
        # free-tier holder provider faster; env may only slow it.
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
               "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_D": "0.05",
               "SOLANA_PROVIDER_D_ID": "orbitflare",
               "SOLANA_PROVIDER_D_KIND": "orbitflare"}
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(_minimum_interval_seconds("orbitflare"), 5.0)
            self.assertEqual(_minimum_interval_seconds("d"), 5.0)
            self.assertEqual(_minimum_interval_seconds("publicnode"), 0.05)
        # A D with a non-OrbitFlare id/kind spelling still floors:
        # suffix D is the holder provider whatever it is called.
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS_D": "0.05",
               "SOLANA_PROVIDER_D_ID": "helius",
               "SOLANA_PROVIDER_D_KIND": "helius"}
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(_minimum_interval_seconds("helius"), 5.0)
        # Slowing D further via env still works.
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS_D": "9",
               "SOLANA_PROVIDER_D_ID": "orbitflare",
               "SOLANA_PROVIDER_D_KIND": "orbitflare"}
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(_minimum_interval_seconds("orbitflare"), 9.0)

    def test_provider_url_identity_ignores_trailing_slash(self):
        # Same endpoint spelled with/without trailing slash is one
        # provider: an exact-string miss used to fall back to a
        # hostname-keyed second limiter state, doubling the budget.
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_A_HTTP": "https://solana-rpc.publicnode.com/",
            "SOLANA_PROVIDER_D_ID": "orbitflare",
            "SOLANA_PROVIDER_D_KIND": "orbitflare",
            "SOLANA_PROVIDER_D_HTTP": "https://rpc.orbitflare.example/v2/key",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(
                provider_id_for_url("https://solana-rpc.publicnode.com"),
                "publicnode")
            self.assertEqual(
                provider_id_for_url("https://solana-rpc.publicnode.com/"),
                "publicnode")
            self.assertEqual(
                provider_id_for_url("https://rpc.orbitflare.example/v2/key/"),
                "orbitflare")
            self.assertEqual(
                provider_id_for_url(" https://rpc.orbitflare.example/v2/key "),
                "orbitflare")
            # A genuinely different path is still a different endpoint.
            self.assertEqual(
                provider_id_for_url("https://rpc.orbitflare.example/v2/other"),
                "rpc.orbitflare.example")

    async def test_alchemy_429_backoff_doubles_and_opens_method_circuit(self):
        from collector.rpc_rate_limit import provider_method_cooldown_remaining
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_429_COOLDOWN_SECONDS": "60"}, clear=True):
            self.assertEqual(
                record_provider_rate_limit("alchemy", method="getProgramAccounts"),
                60.0)
            self.assertEqual(
                record_provider_rate_limit(
                    "solana-mainnet.g.alchemy.com", method="getProgramAccounts"),
                120.0)
            self.assertEqual(list(_PROVIDER_RATE_STATES), ["alchemy"])
            remaining = provider_method_cooldown_remaining(
                "alchemy", "getProgramAccounts")
            self.assertGreater(remaining, 590.0)
            self.assertLessEqual(remaining, 600.0)
            self.assertEqual(
                provider_method_cooldown_remaining("alchemy", "getSlot"), 0.0)

    async def test_unknown_priority_is_rejected(self):
        with self.assertRaises(ValueError):
            await wait_for_provider_slot("helius", priority="urgent")

    async def test_decode_waiters_counter_is_released_after_slot(self):
        with patch.dict(
            "os.environ", {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"}, clear=True
        ):
            await wait_for_provider_slot("helius", priority="decode")
        self.assertEqual(_PROVIDER_RATE_STATES["helius"].decode_waiters, 0)

    async def test_background_defers_to_waiting_decode_under_contention(self):
        env = {
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "5",
        }
        with patch.dict("os.environ", env, clear=True):
            loop = asyncio.get_running_loop()
            background_slots = 0
            decode_slots = 0
            stop = asyncio.Event()

            async def background_loop():
                nonlocal background_slots
                while not stop.is_set():
                    await wait_for_provider_slot("helius", priority="background")
                    background_slots += 1
                    await asyncio.sleep(0)

            async def decode_burst():
                nonlocal decode_slots
                for _ in range(4):
                    await wait_for_provider_slot("helius", priority="decode")
                    decode_slots += 1

            background = asyncio.create_task(background_loop())
            await asyncio.sleep(0.1)
            background_before = background_slots
            start = loop.time()
            await asyncio.wait_for(decode_burst(), timeout=5)
            decode_elapsed = loop.time() - start
            background_during = background_slots - background_before
            stop.set()
            await asyncio.wait_for(background, timeout=5)
            self.assertEqual(decode_slots, 4)
            # At most one background slot can slip through while the decode
            # burst is being registered; the rest of the burst must own the
            # shared budget.
            self.assertLessEqual(background_during, 1)
            self.assertLess(decode_elapsed, 2.0)
            # Background work is deferred, not starved: it progresses once
            # the decode burst drains.
            self.assertGreater(background_slots, background_before)

    async def test_background_age_does_not_annul_ratio_under_decode_backlog(self):
        # 2026-12-18: the 5 s defer cap fired after ~3 grants at
        # 1.5 s pacing and annulled the 4:1 ratio (background >50%
        # under backlog). The ratio itself guarantees background one
        # grant in every ratio+1; age no longer overrides it while
        # decode is waiting.
        env = {
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "0.01",
            "COLLECTOR_RPC_DECODE_BACKGROUND_RATIO": "4",
        }
        with patch.dict("os.environ", env, clear=True):
            await wait_for_provider_slot("helius", priority="background")
            order = []
            async def call(name, priority):
                await wait_for_provider_slot("helius", priority=priority, caller=name)
                order.append(name)
            background = asyncio.create_task(call("background_old", "background"))
            await asyncio.sleep(0.03)  # aged past the old defer cap
            decodes = [asyncio.create_task(call(f"decode_{i}", "decode")) for i in range(5)]
            await asyncio.wait_for(asyncio.gather(background, *decodes), timeout=5)
            self.assertEqual(
                order,
                ["decode_0", "decode_1", "decode_2", "decode_3",
                 "background_old", "decode_4"])

    async def test_choose_waiter_age_and_caller_fairness_units(self):
        loop = asyncio.get_running_loop()
        now = loop.time()
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_DECODE_BACKGROUND_RATIO": "4"},
                        clear=True):
            state = ProviderRateState(asyncio.Lock())
            aged = _SlotWaiter("background", "slot_coverage",
                               now - 3600, loop.create_future())
            decode = _SlotWaiter("decode", "decode_get_transaction",
                                 now, loop.create_future())
            state.waiters.extend([aged, decode])
            # Aged background does not jump a waiting decode before
            # the ratio is spent...
            self.assertIs(_choose_waiter(state, now), decode)
            # ...but the ratio turn is background's.
            state.decode_grants_since_background = 4
            self.assertIs(_choose_waiter(state, now), aged)
            aged.future.cancel()
            decode.future.cancel()

            # Caller fairness: pump_fee_evidence already took recent
            # background grants, so slot_coverage goes before its
            # queued waiters despite arriving later.
            state = ProviderRateState(asyncio.Lock())
            state.background_grant_history.extend(
                [(now - 1, "pump_fee_evidence")] * 3)
            pump = _SlotWaiter("background", "pump_fee_evidence",
                               now - 10, loop.create_future())
            coverage = _SlotWaiter("background", "slot_coverage",
                                   now, loop.create_future())
            state.waiters.extend([pump, coverage])
            self.assertIs(_choose_waiter(state, now), coverage)
            pump.future.cancel()
            coverage.future.cancel()

            # Hot activity decode jumps generic FIFO, bounded to
            # 30 grants/min/provider (2026-12-20 aggressive
            # coincidence, same 40/min ceiling).
            state = ProviderRateState(asyncio.Lock())
            generic = _SlotWaiter("decode", "decode_get_transaction",
                                  now - 10, loop.create_future())
            hot = _SlotWaiter("decode", "hot_activity_decode",
                              now, loop.create_future())
            state.waiters.extend([generic, hot])
            self.assertIs(_choose_waiter(state, now), hot)
            state.hot_decode_grant_history.extend([now - 1] * 30)
            self.assertIs(_choose_waiter(state, now), generic)
            generic.future.cancel()
            hot.future.cancel()

    async def test_background_caller_fairness_integration(self):
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"}
        with patch.dict("os.environ", env, clear=True):
            await wait_for_provider_slot(
                "helius", priority="background", caller="pump_fee_evidence")
            order = []
            async def call(name):
                await wait_for_provider_slot(
                    "helius", priority="background", caller=name)
                order.append(name)
            tasks = [asyncio.create_task(call("pump_fee_evidence"))
                     for _ in range(3)]
            await asyncio.sleep(0)
            tasks.append(asyncio.create_task(call("slot_coverage")))
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=5)
            # slot_coverage does not wait behind pump_fee's queue.
            self.assertEqual(order[0], "slot_coverage")

    async def test_weighted_share_bounds_background_under_sustained_contention(self):
        env = {
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "60",
            "COLLECTOR_RPC_DECODE_BACKGROUND_RATIO": "2",
        }
        with patch.dict("os.environ", env, clear=True):
            await wait_for_provider_slot("helius", priority="background")
            order = []
            async def call(name, priority):
                await wait_for_provider_slot("helius", priority=priority, caller=name)
                order.append(name)
            tasks = [asyncio.create_task(call("background_1", "background"))]
            await asyncio.sleep(0)
            tasks += [asyncio.create_task(call(f"decode_{i}", "decode")) for i in range(5)]
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=5)
            self.assertEqual(order[:3], ["decode_0", "decode_1", "background_1"])

    async def test_provider_specific_intervals_override_shared_default(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "1.5",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A": "0.8",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B": "2.0",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(_minimum_interval_seconds("publicnode"), 0.8)
            self.assertEqual(_minimum_interval_seconds("solana-public"), 2.0)

    async def test_slot_metrics_separate_decode_and_background_traffic(self):
        with patch.dict("os.environ", {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"}, clear=True):
            await wait_for_provider_slot("helius", priority="decode", caller="decode_get_transaction")
            await wait_for_provider_slot("helius", priority="background", caller="slot_coverage")
            snapshot = provider_rate_metrics_snapshot(reset=True)[0]
            self.assertEqual(snapshot["slot_grants"], 2)
            self.assertEqual(snapshot["decode_slot_grants"], 1)
            self.assertEqual(snapshot["background_slot_grants"], 1)
            self.assertGreaterEqual(snapshot["slot_wait_seconds_total"], 0)
            self.assertEqual(snapshot["caller_slot_grants"], {
                "decode_get_transaction": 1, "slot_coverage": 1,
            })
            self.assertEqual(snapshot["decode_background_ratio"], 4)
            self.assertEqual(provider_rate_metrics_snapshot()[0]["slot_grants"], 0)

    async def test_invalid_provider_interval_fails_closed(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "helius",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "1.0",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A": "0.001",
        }
        with patch.dict("os.environ", env, clear=True):
            with self.assertRaises(ValueError):
                await wait_for_provider_slot("helius")

    async def test_code_defaults_match_deployed_compose_values(self):
        # Outside Compose the defaults must not multiply the request rate
        # against free providers: 1.5 s pacing, 60 s 429 cooldown, 5 s
        # background defer, exactly as deployment/.env.example ships.
        with patch.dict("os.environ", {}, clear=True):
            self.assertEqual(_minimum_interval_seconds("helius"), 1.5)
            self.assertEqual(_429_cooldown_seconds(), 60.0)
            self.assertEqual(_background_max_defer_seconds(), 5.0)
            self.assertEqual(_decode_background_ratio(), 4)
            validate_provider_rate_limit_config()

    async def test_429_events_are_counted_and_reset_with_snapshot(self):
        with patch.dict("os.environ", {}, clear=True):
            record_provider_rate_limit("helius")
            record_provider_rate_limit("helius", "120")
            snapshot = provider_rate_metrics_snapshot(reset=True)[0]
            self.assertEqual(snapshot["rate_limit_429_events"], 2)
            self.assertEqual(
                provider_rate_metrics_snapshot()[0]["rate_limit_429_events"], 0
            )

    async def test_invalid_cooldown_and_defer_fail_closed(self):
        for env in (
            {"COLLECTOR_RPC_429_COOLDOWN_SECONDS": "soon"},
            {"COLLECTOR_RPC_429_COOLDOWN_SECONDS": "0"},
            {"COLLECTOR_RPC_429_COOLDOWN_SECONDS": "7200"},
            {"COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "soon"},
            {"COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "-1"},
            {"COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "600"},
            {"COLLECTOR_RPC_DECODE_BACKGROUND_RATIO": "soon"},
            {"COLLECTOR_RPC_DECODE_BACKGROUND_RATIO": "0"},
            {"COLLECTOR_RPC_DECODE_BACKGROUND_RATIO": "17"},
        ):
            with self.subTest(env=env):
                with patch.dict("os.environ", env, clear=True):
                    with self.assertRaises(ValueError):
                        validate_provider_rate_limit_config()

    async def test_evidence_oldest_first_and_aged_jumps_share_bound(self):
        loop = asyncio.get_running_loop()
        state = ProviderRateState(asyncio.Lock())
        state.other_grants_since_evidence = 0
        state.decode_grants_since_background = 99
        now = 1000.0
        decode = _SlotWaiter("decode", "decode", now - 1, loop.create_future())
        young = _SlotWaiter("evidence", "quote", now - 1, loop.create_future())
        older = _SlotWaiter("evidence", "authority", now - 7, loop.create_future())
        bg = _SlotWaiter("background", "fees", now - 1, loop.create_future())
        state.waiters.extend([decode, young, older, bg])
        # Aged evidence jumps share bound and background ratio turn;
        # oldest evidence first aligns both providers of a dual pair.
        self.assertIs(_choose_waiter(state, now), older)
        older.future.cancel()
        # Young evidence still share-bounded behind decode/background.
        self.assertIsNot(_choose_waiter(state, now), young)

    async def test_deadline_expires_without_grant_and_invalid_rejected(self):
        with patch.dict("os.environ", {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.2"}, clear=True):
            await wait_for_provider_slot("helius", caller="first")
            with self.assertRaises(TimeoutError):
                await wait_for_provider_slot("helius", caller="stale", deadline_seconds=0.05)
            snap = provider_rate_metrics_snapshot()[0]
            self.assertEqual(snap["slot_grants"], 1)
            self.assertEqual(snap["deadline_expired"], 1)
            self.assertEqual(snap["caller_deadline_expired"], {"stale": 1})
            for bad in (0, -1, float("inf"), float("nan"), True):
                with self.assertRaises(ValueError):
                    await wait_for_provider_slot("helius", deadline_seconds=bad)

    async def test_global_claim_paces_across_processes(self):
        # Simulate api + collector: local state is wiped between
        # calls (a second process has its own), so only the shared
        # PostgreSQL row can pace the second slot.
        pool = _FakeGlobalPacingPool()
        configure_global_rpc_pacing_pool(pool)
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.2"}
        with patch.dict("os.environ", env, clear=True):
            await wait_for_provider_slot("helius", caller="collector")
            _PROVIDER_RATE_STATES.clear()  # second process
            started = asyncio.get_running_loop().time()
            await wait_for_provider_slot("helius", caller="api")
            elapsed = asyncio.get_running_loop().time() - started
        self.assertGreaterEqual(elapsed, 0.15)
        self.assertIn("rpc_provider_pacing", pool.claim_sql[0])
        self.assertIn("ON CONFLICT", pool.claim_sql[0])
        snapshot = provider_rate_metrics_snapshot()[0]
        self.assertTrue(snapshot["global_pacing_configured"])
        self.assertEqual(snapshot["global_reservations"], 1)
        self.assertGreater(snapshot["global_wait_seconds_total"], 0)

    async def test_global_pacing_db_error_fails_closed(self):
        configure_global_rpc_pacing_pool(_FakeGlobalPacingPool(fail=True))
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"},
                        clear=True):
            with self.assertRaisesRegex(
                    RuntimeError, "rpc_global_pacing_unavailable"):
                await wait_for_provider_slot("helius", caller="api")
        snapshot = provider_rate_metrics_snapshot()[0]
        self.assertEqual(snapshot["global_pacing_failures"], 1)
        self.assertEqual(snapshot["global_reservations"], 0)

    async def test_no_pool_falls_back_to_local_limiter_only(self):
        configure_global_rpc_pacing_pool(None)
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"},
                        clear=True):
            await wait_for_provider_slot("helius", caller="cli")
        snapshot = provider_rate_metrics_snapshot()[0]
        self.assertFalse(snapshot["global_pacing_configured"])
        self.assertEqual(snapshot["global_reservations"], 0)
        with self.assertRaises(ValueError):
            configure_global_rpc_pacing_pool(object())

    async def test_429_cooldown_is_shared_via_database(self):
        pool = _FakeGlobalPacingPool()
        configure_global_rpc_pacing_pool(pool)
        env = {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
               "COLLECTOR_RPC_429_COOLDOWN_SECONDS": "60"}
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(record_provider_rate_limit("helius"), 60.0)
            await asyncio.gather(*list(_GLOBAL_COOLDOWN_TASKS))
            self.assertEqual(len(pool.cooldown_calls), 1)
            sql, provider_id, delay, base = pool.cooldown_calls[0]
            self.assertIn("rpc_provider_pacing", sql)
            self.assertEqual((provider_id, delay, base), ("helius", 60.0, 60.0))
            # Another process (fresh local state, no local cooldown)
            # still waits out the shared cooldown before its slot.
            _PROVIDER_RATE_STATES.clear()
            started = asyncio.get_running_loop().time()
            await wait_for_provider_slot("helius", caller="api")
            self.assertGreaterEqual(
                asyncio.get_running_loop().time() - started, 0.15)

    async def test_global_wait_respects_deadline_without_reserving(self):
        pool = _FakeGlobalPacingPool()
        now = asyncio.get_running_loop().time()
        pool.rows["helius"] = {"next": now + 5, "cooldown": 0.0}
        configure_global_rpc_pacing_pool(pool)
        with patch.dict("os.environ",
                        {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"},
                        clear=True):
            with self.assertRaises(TimeoutError):
                await wait_for_provider_slot(
                    "helius", caller="stale", deadline_seconds=0.05)
        snapshot = provider_rate_metrics_snapshot()[0]
        self.assertEqual(snapshot["global_reservations"], 0)
        self.assertEqual(snapshot["caller_deadline_expired"], {"stale": 1})

    def test_migration_144_creates_rpc_provider_pacing(self):
        from pathlib import Path
        migration = (Path(__file__).resolve().parents[1]
                     / "migrations" / "144_rpc_provider_pacing.sql")
        sql = migration.read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS rpc_provider_pacing", sql)
        for column in ("provider_id", "next_request_at", "cooldown_until",
                       "consecutive_429_events", "last_429_at"):
            self.assertIn(column, sql)
        from collector.migrate import REQUIRED_SCHEMA_COLUMNS
        self.assertIn(("rpc_provider_pacing", "next_request_at"),
                      REQUIRED_SCHEMA_COLUMNS)


if __name__ == "__main__":
    unittest.main()

# CI retrigger: collector job cancelled by timeout, no code change.
