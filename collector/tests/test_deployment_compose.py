import unittest
from pathlib import Path


COMPOSE = Path(__file__).resolve().parents[2] / "deployment" / "docker-compose.yml"


class CollectorComposeBackpressureTests(unittest.TestCase):
    def test_standalone_collector_compose_and_env_example_use_safe_limits(self):
        root = Path(__file__).resolve().parents[2]
        compose = (root / "docker-compose.collector.yml").read_text(encoding="utf-8")
        env = (root / ".env.collector.example").read_text(encoding="utf-8")
        for setting in (
            "COLLECTOR_MAX_HTTP_CONCURRENCY: ${COLLECTOR_MAX_HTTP_CONCURRENCY:-2}",
            "COLLECTOR_MAX_PENDING_DECODE: ${COLLECTOR_MAX_PENDING_DECODE:-200}",
            "COLLECTOR_PENDING_RETRY_BATCH_SIZE: ${COLLECTOR_PENDING_RETRY_BATCH_SIZE:-2}",
            "COLLECTOR_PENDING_MAX_AGE_SECONDS: ${COLLECTOR_PENDING_MAX_AGE_SECONDS:-900}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, compose)
        self.assertIn("COLLECTOR_MAX_HTTP_CONCURRENCY=2", env)
        self.assertIn("COLLECTOR_MAX_PENDING_DECODE=200", env)
        self.assertIn("COLLECTOR_PENDING_RETRY_BATCH_SIZE=2", env)
        # P2-10: the collector drain needs longer than Docker's 10 s default
        # stop timeout, or `docker stop` SIGKILLs the worker mid-drain.
        self.assertIn("stop_grace_period: 45s", compose)

    def test_vps_collector_uses_bounded_quota_conscious_defaults(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  collector:\n")
        end = compose.index("\n  paper-runtime:\n", start)
        block = compose[start:end]
        expected = (
            "COLLECTOR_MAX_HTTP_CONCURRENCY: ${COLLECTOR_MAX_HTTP_CONCURRENCY:-2}",
            "COLLECTOR_MAX_PENDING_DECODE: ${COLLECTOR_MAX_PENDING_DECODE:-200}",
            "COLLECTOR_PENDING_RETRY_BATCH_SIZE: ${COLLECTOR_PENDING_RETRY_BATCH_SIZE:-20}",
            "COLLECTOR_PENDING_RETRY_INTERVAL_SECONDS: ${COLLECTOR_PENDING_RETRY_INTERVAL_SECONDS:-15}",
            "COLLECTOR_PENDING_RETRY_QUEUE_HIGH_WATERMARK: ${COLLECTOR_PENDING_RETRY_QUEUE_HIGH_WATERMARK:-0.60}",
            "COLLECTOR_PENDING_RETRY_QUEUE_LOW_WATERMARK: ${COLLECTOR_PENDING_RETRY_QUEUE_LOW_WATERMARK:-0.25}",
            "COLLECTOR_PENDING_MAX_AGE_SECONDS: ${COLLECTOR_PENDING_MAX_AGE_SECONDS:-900}",
            # Retention knobs from deployment/.env.example must reach the
            # container, otherwise only the code defaults ever apply. Every
            # status is bounded, including failed_transaction (2026-12-16
            # disk incident); cycles repeat batches within a time budget.
            "COLLECTOR_RAW_RETENTION_HOURS: ${COLLECTOR_RAW_RETENTION_HOURS:-48}",
            "COLLECTOR_RAW_RETENTION_BATCH: ${COLLECTOR_RAW_RETENTION_BATCH:-1000}",
            "COLLECTOR_FAILED_RETENTION_HOURS: ${COLLECTOR_FAILED_RETENTION_HOURS:-48}",
            "COLLECTOR_EXPIRED_RETENTION_HOURS: ${COLLECTOR_EXPIRED_RETENTION_HOURS:-6}",
            "COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS: ${COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS:-30}",
            "COLLECTOR_PENDING_EXPIRY_HOURS: ${COLLECTOR_PENDING_EXPIRY_HOURS:-6}",
            "COLLECTOR_PENDING_EXPIRY_BATCH: ${COLLECTOR_PENDING_EXPIRY_BATCH:-1000}",
            # Census proposal P-1 (2026-12-29): fresh-create claim cap
            # doubled on its measured gate (create claim wait p90 430 s).
            "COLLECTOR_FRESH_CREATE_CLAIM_BATCH: ${COLLECTOR_FRESH_CREATE_CLAIM_BATCH:-12}",
            "COLLECTOR_SHUTDOWN_GRACE_SECONDS: ${COLLECTOR_SHUTDOWN_GRACE_SECONDS:-25}",
            # P2-10: must stay above the 180 s shutdown grace, or `docker
            # stop` SIGKILLs the worker before the decode queue drains.
            "stop_grace_period: 45s",
            "TOKEN_RISK_BATCH_SIZE: ${TOKEN_RISK_BATCH_SIZE:-2}",
            # Provider-B getBlock hydration stays opt-in and disabled by
            # default until staged VPS measurement.
            "COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED: ${COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED:-false}",
            "COLLECTOR_PROVIDER_B_BLOCK_MAX_RESPONSE_MB: ${COLLECTOR_PROVIDER_B_BLOCK_MAX_RESPONSE_MB:-16}",
            "COLLECTOR_PROVIDER_B_BLOCK_CACHE_MAX_BLOCKS: ${COLLECTOR_PROVIDER_B_BLOCK_CACHE_MAX_BLOCKS:-8}",
            "COLLECTOR_PROVIDER_B_BLOCK_CACHE_TTL_SECONDS: ${COLLECTOR_PROVIDER_B_BLOCK_CACHE_TTL_SECONDS:-120}",
            "COLLECTOR_PROVIDER_B_BLOCK_NEGATIVE_CACHE_SECONDS: ${COLLECTOR_PROVIDER_B_BLOCK_NEGATIVE_CACHE_SECONDS:-5}",
        )
        for setting in expected:
            with self.subTest(setting=setting):
                self.assertIn(setting, block)
        self.assertIn("COLLECTOR_RPC_MIN_INTERVAL_SECONDS: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}", block)


class RealCostProducerComposeTests(unittest.TestCase):
    """2026-12-30: the producer's secrets existed in deployment/.env
    but no compose service passed them, so the dry validation CLI
    inside the collector always failed closed with
    producer_simulator_secret_missing. Pin the collector wiring."""

    def test_collector_receives_producer_secrets_with_empty_default(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  collector:\n")
        block = compose[start:compose.index("\n  paper-runtime:\n", start)]
        for setting in (
            "PUMPPILOT_STATEFUL_SIMULATOR_SECRET_KEY_B58: ${PUMPPILOT_STATEFUL_SIMULATOR_SECRET_KEY_B58:-}",
            "PUMPPILOT_COST_PRODUCER_HMAC_SECRET: ${PUMPPILOT_COST_PRODUCER_HMAC_SECRET:-}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, block)

    def test_env_example_documents_producer_secrets(self):
        root = Path(__file__).resolve().parents[2]
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        self.assertIn("PUMPPILOT_STATEFUL_SIMULATOR_SECRET_KEY_B58=", env)
        self.assertIn("PUMPPILOT_COST_PRODUCER_HMAC_SECRET=", env)


class LiveSecurityHardeningComposeTests(unittest.TestCase):
    """Audit §6 F3/F6/F8: separate HMAC secrets, PAPER-only taker, loopback API."""

    def _blocks(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        api_start = compose.index("  api:\n")
        collector_start = compose.index("\n  collector:\n", api_start)
        runtime_start = compose.index("\n  paper-runtime:\n", collector_start)
        return (
            compose,
            compose[api_start:collector_start],
            compose[collector_start:runtime_start],
        )

    def test_api_and_collector_use_dedicated_paper_taker_not_turnkey_pubkey(self):
        _, api_block, collector_block = self._blocks()
        for block in (api_block, collector_block):
            with self.subTest(block=block[:20]):
                self.assertIn(
                    "PUMPPILOT_PAPER_TAKER_PUBKEY: ${PUMPPILOT_PAPER_TAKER_PUBKEY:-}",
                    block,
                )
                self.assertNotIn(
                    "PUMPPILOT_PAPER_TAKER_PUBKEY: ${TURNKEY_SOLANA_PUBLIC_KEY",
                    block,
                )

    def test_api_declares_separate_devnet_and_live_hmac_secrets(self):
        _, api_block, _ = self._blocks()
        self.assertIn(
            "PUMPPILOT_INTERNAL_DEVNET_SECRET: ${PUMPPILOT_INTERNAL_DEVNET_SECRET:-}",
            api_block,
        )
        self.assertIn(
            "PUMPPILOT_INTERNAL_LIVE_SECRET: ${PUMPPILOT_INTERNAL_LIVE_SECRET:-}",
            api_block,
        )

    def test_api_host_port_mapping_is_loopback_only(self):
        _, api_block, _ = self._blocks()
        self.assertIn('"127.0.0.1:${PUMPPILOT_API_PORT:-8080}:8080"', api_block)

    def test_env_example_documents_new_secrets_and_paper_taker(self):
        root = Path(__file__).resolve().parents[2]
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        for var in (
            "PUMPPILOT_INTERNAL_DEVNET_SECRET=",
            "PUMPPILOT_INTERNAL_LIVE_SECRET=",
            "PUMPPILOT_PAPER_TAKER_PUBKEY=",
            "PUMPPILOT_DEVNET_SMOKE_BROADCAST_APPROVED=false",
        ):
            with self.subTest(var=var):
                self.assertIn(var, env)
        self.assertNotIn("Optional external Neon connection string", env)

    def test_jito_bundle_sender_disabled_by_default(self):
        root = Path(__file__).resolve().parents[2]
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        self.assertIn("JITO_BUNDLE_SENDER_ENABLED=false", env)
        compose = COMPOSE.read_text(encoding="utf-8")
        self.assertIn(
            "JITO_BUNDLE_SENDER_ENABLED: ${JITO_BUNDLE_SENDER_ENABLED:-false}",
            compose,
        )


if __name__ == "__main__":
    unittest.main()


class CollectorDaemonLatencyComposeTests(unittest.TestCase):
    """ULL PR 6: sync-latency knobs keep previous hardcoded defaults."""

    def test_paper_runtime_latency_knobs_use_safe_defaults(self):
        root = Path(__file__).resolve().parents[2]
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("\n  paper-runtime:\n")
        block = compose[start:compose.index("\n  localnet-paper-worker:", start)]
        for setting in (
            "PAPER_RECONCILE_INTERVAL_SECONDS: ${PAPER_RECONCILE_INTERVAL_SECONDS:-15}",
            "PAPER_RUNTIME_WAKEUP_THROTTLE_MS: ${PAPER_RUNTIME_WAKEUP_THROTTLE_MS:-1000}",
            "PAPER_CALIBRATION_REFRESH_SECONDS: ${PAPER_CALIBRATION_REFRESH_SECONDS:-60}",
            # Feed/persistence defaults stay off; enabling on the VPS is an
            # explicit operator decision.
            "PAPER_TRADE_EVENT_FEED_ENABLED: ${PAPER_TRADE_EVENT_FEED_ENABLED:-false}",
            "PAPER_RUNTIME_WAKEUP_ENABLED: ${PAPER_RUNTIME_WAKEUP_ENABLED:-false}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, block)
        collector_start = compose.index("  collector:\n")
        collector_block = compose[collector_start:start]
        self.assertIn(
            "COLLECTOR_PERSIST_TRADE_EVENTS: ${COLLECTOR_PERSIST_TRADE_EVENTS:-false}",
            collector_block,
        )
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        for setting in (
            "PAPER_RECONCILE_INTERVAL_SECONDS=15",
            "PAPER_CALIBRATION_REFRESH_SECONDS=60",
            "PAPER_RUNTIME_WAKEUP_THROTTLE_MS=1000",
            "PAPER_RUNTIME_WAKEUP_ENABLED=false",
            "COLLECTOR_PERSIST_TRADE_EVENTS=false",
            "PAPER_TRADE_EVENT_FEED_ENABLED=false",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, env)


class DecodeThroughputComposeTests(unittest.TestCase):
    """ULL PR 7: complete decode/pacing surface, quota-safe defaults."""

    def test_vps_compose_passes_full_pacing_surface_with_safe_defaults(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  collector:\n")
        block = compose[start:compose.index("\n  paper-runtime:\n", start)]
        for setting in (
            "COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS: ${COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS:-120}",
            "COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST: ${COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST:-4}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS: ${COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS:-5}",
            "COLLECTOR_RPC_DECODE_BACKGROUND_RATIO: ${COLLECTOR_RPC_DECODE_BACKGROUND_RATIO:-4}",
            "COLLECTOR_RPC_429_COOLDOWN_SECONDS: ${COLLECTOR_RPC_429_COOLDOWN_SECONDS:-60}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, block)

    def test_standalone_compose_passes_full_pacing_surface(self):
        root = Path(__file__).resolve().parents[2]
        compose = (root / "docker-compose.collector.yml").read_text(encoding="utf-8")
        env = (root / ".env.collector.example").read_text(encoding="utf-8")
        for setting in (
            "COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS: ${COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS:-120}",
            "COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST: ${COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST:-4}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS: ${COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS:-5}",
            "COLLECTOR_RPC_DECODE_BACKGROUND_RATIO: ${COLLECTOR_RPC_DECODE_BACKGROUND_RATIO:-4}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, compose)
        self.assertIn("COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS=120", env)
        self.assertIn("COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST=4", env)
        self.assertIn("COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS=5", env)
        self.assertIn("COLLECTOR_RPC_DECODE_BACKGROUND_RATIO=4", env)
        self.assertIn("COLLECTOR_RPC_DECODE_BACKGROUND_RATIO=4", env)

    def test_env_example_documents_ranges_and_quota_warning(self):
        root = Path(__file__).resolve().parents[2]
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        for setting in (
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS=5",
            "COLLECTOR_RPC_DECODE_BACKGROUND_RATIO=4",
            "#COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C=1.5",
            "docs/COLLECTOR_RPC_CAPACITY.md",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, env)


class PostgresTuningComposeTests(unittest.TestCase):
    """2026-12-16: image-default PostgreSQL starved PAPER on the 8 GB VPS.

    Pin the tuned parameters so a compose edit cannot silently drop back
    to shared_buffers=128MB/work_mem=4MB. Rationale per value lives in
    deployment/POSTGRES_TUNING.md.
    """

    def _postgres_block(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  postgres:\n")
        end = compose.index("\n  migrate:\n", start)
        return compose[start:end]

    def test_postgres_tuning_parameters_are_pinned(self):
        block = self._postgres_block()
        for setting in (
            "shared_buffers=2GB",
            "effective_cache_size=5GB",
            "work_mem=16MB",
            "maintenance_work_mem=512MB",
            "max_connections=80",
            "random_page_cost=1.1",
            "effective_io_concurrency=200",
            "checkpoint_timeout=15min",
            "checkpoint_completion_target=0.9",
            "max_wal_size=4GB",
            "min_wal_size=1GB",
            "wal_compression=on",
            "max_parallel_workers=4",
            "max_parallel_workers_per_gather=2",
            "max_parallel_maintenance_workers=2",
            "autovacuum_naptime=30s",
            "autovacuum_vacuum_scale_factor=0.05",
            "autovacuum_analyze_scale_factor=0.02",
            "autovacuum_vacuum_cost_limit=2000",
            "jit=off",
            'shm_size: "1gb"',
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, block)

    def test_postgres_durability_and_topology_unchanged(self):
        block = self._postgres_block()
        # Tuning must never trade ledger durability for speed, and must not
        # move credentials, ports or the data volume.
        self.assertNotIn("fsync=off", block)
        self.assertNotIn("synchronous_commit=off", block)
        self.assertNotIn("full_page_writes=off", block)
        self.assertIn("pumppilot-postgres:/var/lib/postgresql/data", block)
        self.assertNotIn("ports:", block)


class GlobalRpcPacingAndWakeupComposeTests(unittest.TestCase):
    """Frente A: api/collector RPC parity + wakeup reaches the spender."""

    def _block(self, compose, start_marker, end_marker):
        start = compose.index(start_marker)
        return compose[start:compose.index(end_marker, start)]

    def test_api_rpc_pacing_envs_match_collector(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        api = self._block(compose, "  api:\n", "\n  collector:\n")
        collector = self._block(
            compose, "\n  collector:\n", "\n  paper-runtime:\n")
        for setting in (
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C:-${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}}",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_D: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS_D:-5}",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS: ${COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS:-5}",
            "COLLECTOR_RPC_DECODE_BACKGROUND_RATIO: ${COLLECTOR_RPC_DECODE_BACKGROUND_RATIO:-4}",
            "COLLECTOR_RPC_DIAGNOSTICS_INTERVAL_SECONDS: ${COLLECTOR_RPC_DIAGNOSTICS_INTERVAL_SECONDS:-60}",
            "COLLECTOR_RPC_429_COOLDOWN_SECONDS: ${COLLECTOR_RPC_429_COOLDOWN_SECONDS:-60}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, api)
                self.assertIn(setting, collector)

    def test_collector_wakeup_hosts_fallback_and_default_off(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        collector = self._block(
            compose, "\n  collector:\n", "\n  paper-runtime:\n")
        self.assertIn(
            "PAPER_RUNTIME_WAKEUP_ENABLED: ${PAPER_RUNTIME_WAKEUP_ENABLED:-false}",
            collector)
        self.assertIn(
            "PAPER_RUNTIME_WAKEUP_HOSTS: ${PAPER_RUNTIME_WAKEUP_HOSTS:-}",
            collector)
        self.assertIn(
            "PAPER_RUNTIME_WAKEUP_HOST: ${PAPER_RUNTIME_WAKEUP_HOST:-paper-runtime}",
            collector)

    def test_research_wakeup_envs_and_collector_override(self):
        root = Path(__file__).resolve().parents[2]
        research = (root / "deployment" / "docker-compose.research.yml").read_text(
            encoding="utf-8")
        runtime = self._block(
            research, "  paper-runtime-research:\n",
            "\n  localnet-paper-worker-research:")
        for setting in (
            "PAPER_TRADE_EVENT_FEED_ENABLED: ${PAPER_TRADE_EVENT_FEED_ENABLED:-false}",
            "PAPER_RUNTIME_WAKEUP_ENABLED: ${PAPER_RUNTIME_WAKEUP_ENABLED:-false}",
            "PAPER_RUNTIME_WAKEUP_BIND: 0.0.0.0:8091",
            "PAPER_RUNTIME_WAKEUP_THROTTLE_MS: ${PAPER_RUNTIME_WAKEUP_THROTTLE_MS:-1000}",
            'PAPER_DECISION_QUOTE_SPENDER: "true"',
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, runtime)
        # The override wakes the spender as well as paper-runtime,
        # while an operator-set HOSTS list still wins.
        self.assertIn("\n  collector:\n", research)
        self.assertIn(
            "PAPER_RUNTIME_WAKEUP_HOSTS: ${PAPER_RUNTIME_WAKEUP_HOSTS:-paper-runtime,paper-runtime-research}",
            research)
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        self.assertIn("PAPER_RUNTIME_WAKEUP_HOSTS=", env)
        self.assertIn("PAPER_RUNTIME_WAKEUP_ENABLED=false", env)


class Batch3GeckoAndDeployTests(unittest.TestCase):
    """Batch 3 (2026-12-23): Gecko/OHLCV plumbing, deploy hardening."""

    def test_collector_gecko_ohlcv_envs_plumbed_with_code_defaults(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  collector:\n")
        block = compose[start:compose.index("\n  paper-runtime:\n", start)]
        for setting in (
            "OHLCV_PAIR_REFRESH_SECONDS: ${OHLCV_PAIR_REFRESH_SECONDS:-120}",
            "OHLCV_COLD_PAIR_REFRESH_SECONDS: ${OHLCV_COLD_PAIR_REFRESH_SECONDS:-180}",
            "GECKO_MIN_REQUEST_INTERVAL_SECONDS: ${GECKO_MIN_REQUEST_INTERVAL_SECONDS:-13}",
            "OHLCV_COLD_ROTATION_MAX_PAIRS: ${OHLCV_COLD_ROTATION_MAX_PAIRS:-12}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, block)
        root = Path(__file__).resolve().parents[2]
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        for setting in (
            "OHLCV_PAIR_REFRESH_SECONDS=120",
            "OHLCV_COLD_PAIR_REFRESH_SECONDS=180",
            "GECKO_MIN_REQUEST_INTERVAL_SECONDS=13",
            "OHLCV_COLD_ROTATION_MAX_PAIRS=12",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, env)

    def test_full_retention_surface_plumbed_with_code_defaults(self):
        # PR #496 recovery (2026-12-28): every derived-retention window
        # the code reads must be plumbed through the VPS Compose and
        # documented in .env.example at exactly the code default, or
        # only the code default ever applies and the window is invisible
        # to the operator. The expected surface is derived from
        # DERIVED_TABLES so a future table fails this test until it is
        # plumbed too. Defaults only: plumbing must not change any
        # window (several are code floors the env cannot shorten).
        from collector.derived_retention import DERIVED_TABLES

        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  collector:\n")
        block = compose[start:compose.index("\n  paper-runtime:\n", start)]
        root = Path(__file__).resolve().parents[2]
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        expected: dict[str, int] = {}
        for table in DERIVED_TABLES:
            previous = expected.setdefault(table.env_var, table.default_hours)
            self.assertEqual(previous, table.default_hours, table.env_var)
        # Reception-attribution index (batch 61): default/range live in
        # collector/worker.py (RECEPTION_ATTRIBUTION_RETENTION_HOURS).
        expected["COLLECTOR_RECEPTION_ATTRIBUTION_RETENTION_HOURS"] = 48
        for name, default in sorted(expected.items()):
            with self.subTest(knob=name):
                self.assertIn(f"{name}: ${{{name}:-{default}}}", block)
                self.assertIn(f"\n{name}={default}\n", f"\n{env}\n")

    def test_wakeup_stays_default_false_everywhere(self):
        # Enabling wakeup is an operator stage decision; no compose
        # file or env example may turn it on as a side effect.
        root = Path(__file__).resolve().parents[2]
        for path in ("deployment/docker-compose.yml",
                     "deployment/docker-compose.research.yml"):
            text = (root / path).read_text(encoding="utf-8")
            self.assertNotIn("PAPER_RUNTIME_WAKEUP_ENABLED:-true", text)
            self.assertIn(
                "PAPER_RUNTIME_WAKEUP_ENABLED: ${PAPER_RUNTIME_WAKEUP_ENABLED:-false}",
                text)
        env = (root / "deployment" / ".env.example").read_text(encoding="utf-8")
        self.assertIn("\nPAPER_RUNTIME_WAKEUP_ENABLED=false\n", env)
        self.assertNotIn("\nPAPER_RUNTIME_WAKEUP_ENABLED=true", env)

    def test_deploy_script_flock_dead_cleanup_and_verification(self):
        root = Path(__file__).resolve().parents[2]
        script = (root / "deployment" / "apply_vps_update.sh").read_text(
            encoding="utf-8")
        # Single-flight: flock held for the whole run, fail fast.
        self.assertIn("flock -n 9", script)
        self.assertIn("PUMPPILOT_DEPLOY_LOCK_FILE", script)
        # Dead cleanup on every exit path via the EXIT trap, with
        # failures reported instead of swallowed by `|| true`.
        self.assertIn("trap on_deploy_exit EXIT", script)
        self.assertIn("cleanup_dead_containers", script)
        self.assertNotIn("docker rm $dead_ids || true", script)
        self.assertNotIn("status=dead || true", script)
        # Pacing + research verification, wakeup reported not enabled.
        self.assertIn("VPS_RPC_PACING_API_COLLECTOR_MISMATCH", script)
        self.assertIn("VPS_RPC_PACING_D_BELOW_5S_FLOOR", script)
        self.assertIn("VPS_GECKO_OHLCV_ENV_MISSING", script)
        self.assertIn("rpc_provider_pacing", script)
        self.assertIn("required research service is not running", script)
        self.assertIn("VPS_RESEARCH_SPENDER_NOT_TRUE", script)
        self.assertNotIn("PAPER_RUNTIME_WAKEUP_ENABLED=true", script)
        self.assertNotIn("docker volume prune", script)


class Batch4BuildOnceAndHealthcheckTests(unittest.TestCase):
    """Batch 4 (2026-12-23): deploy #706 image mismatch + heartbeats."""

    def _script(self):
        root = Path(__file__).resolve().parents[2]
        return (root / "deployment" / "apply_vps_update.sh").read_text(
            encoding="utf-8")

    def test_deploy_builds_once_and_recreates_no_build(self):
        script = self._script()
        # One build invocation, one representative per shared tag,
        # before any recreate; every later step is --no-build so no
        # tag can move under a running container (#706).
        self.assertEqual(script.count('build "${BUILD_SERVICES[@]}"'), 1)
        self.assertIn("BUILD_SERVICES=(collector paper-runtime)", script)
        self.assertIn('run --rm migrate', script)
        # compose 2.40: run has no --no-build, build has no --no-deps
        self.assertNotIn('run --no-build', script)
        self.assertNotIn('build --no-deps', script)
        self.assertIn('PUMPPILOT_DEPLOY_REEXEC=1 exec bash', script)
        self.assertIn(
            'up -d --no-build --force-recreate "${RECREATE_SERVICES[@]}"', script)
        self.assertNotIn("up -d --build", script)
        self.assertNotIn("run --build", script)
        # Captured IDs are verified against running containers and
        # the tags must not have moved during the deploy.
        self.assertIn("collector_image_expected=", script)
        self.assertIn("paper_image_expected=", script)
        self.assertIn("shared image tag moved during deploy", script)
        self.assertIn("running image differs from single-build ID", script)
        # Collector is recreated through the research override so
        # wakeup hosts reach the running container; wakeup itself
        # is still never enabled by the deploy.
        self.assertIn("docker-compose.research.yml", script)
        self.assertNotIn("PAPER_RUNTIME_WAKEUP_ENABLED=true", script)

    def test_migrate_has_no_pull_policy_build(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  migrate:\n")
        block = compose[start:compose.index("\n  api:\n", start)]
        self.assertNotIn("pull_policy: build", block)
        self.assertIn("image: pumppilot-collector:latest", block)

    def test_collector_and_runtime_heartbeat_healthchecks(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        collector_start = compose.index("\n  collector:\n")
        collector = compose[
            collector_start:compose.index("\n  paper-runtime:\n", collector_start)]
        # Collector: both quorum providers connected, heartbeat fresh.
        self.assertIn("healthcheck:", collector)
        self.assertIn("collector_feeds", collector)
        self.assertIn("last_heartbeat_at >= now() - interval '90 seconds'",
                      collector)
        self.assertIn("SOLANA_PROVIDER_A_ID", collector)
        self.assertIn("SOLANA_PROVIDER_B_ID", collector)
        runtime_start = compose.index("\n  paper-runtime:\n")
        runtime = compose[
            runtime_start:compose.index("\n  localnet-paper-worker:", runtime_start)]
        self.assertIn("healthcheck:", runtime)
        self.assertIn(
            "PAPER_RUNTIME_HEARTBEAT_FILE: /tmp/paper-runtime-heartbeat", runtime)
        self.assertIn("stat -c %Y /tmp/paper-runtime-heartbeat", runtime)
        root = Path(__file__).resolve().parents[2]
        research = (root / "deployment" / "docker-compose.research.yml").read_text(
            encoding="utf-8")
        self.assertIn("healthcheck:", research)
        self.assertIn(
            "PAPER_RUNTIME_HEARTBEAT_FILE: /tmp/paper-runtime-heartbeat", research)
        self.assertIn("stat -c %Y /tmp/paper-runtime-heartbeat", research)
        # Deploy waits for healthy, not merely running.
        script = self._script()
        self.assertIn("Heartbeat healthchecks verified healthy", script)
        self.assertIn("service healthcheck unhealthy", script)

    def test_research_start_script_builds_once_no_deps(self):
        root = Path(__file__).resolve().parents[2]
        script = (root / "deployment" / "start_paper_research.sh").read_text(
            encoding="utf-8")
        self.assertIn(
            "build paper-runtime-research localnet-paper-worker-research",
            script)
        self.assertIn(
            "up -d --no-build paper-runtime-research "
            "localnet-paper-worker-research",
            script)
        self.assertNotIn("up -d --build", script)
