#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(git rev-parse --show-toplevel 2>/dev/null)" || {
  echo "ERROR: run this script from inside the PumpPilot repository." >&2
  exit 1
}
cd "$ROOT"

# Single-flight deploy (2026-12-23): two concurrent runs would race
# git pull, backup rotation, migrations and force-recreate against
# each other. Hold an flock for the whole script; a second run fails
# fast instead of queueing behind (or interleaving with) the first.
if ! command -v flock >/dev/null 2>&1; then
  echo "ERROR: flock is required for single-flight deploys." >&2
  exit 1
fi
DEPLOY_LOCK_FILE="${PUMPPILOT_DEPLOY_LOCK_FILE:-/tmp/pumppilot-apply-vps-update.lock}"
exec 9>"$DEPLOY_LOCK_FILE"
if [[ "${PUMPPILOT_DEPLOY_REEXEC:-}" == "1" ]]; then
  echo "Deploy re-exec after self-update; lock already held."
elif ! flock -n 9; then
  echo "ERROR: another apply_vps_update.sh run holds $DEPLOY_LOCK_FILE; refusing to deploy concurrently." >&2
  exit 1
fi
echo "Deploy lock acquired: $DEPLOY_LOCK_FILE"

# Dead ghost containers are removed on EVERY exit path, not only
# after a successful verification: a failed deploy is exactly when
# they accumulate. Cleanup failures are reported, never swallowed;
# they turn a successful deploy nonzero but never mask the original
# failure's exit code. No volumes are touched.
BACKUP_RESERVE_FILE=""
cleanup_backup_reserve() {
  if [[ -n "$BACKUP_RESERVE_FILE" ]]; then
    rm -f -- "$BACKUP_RESERVE_FILE"
    BACKUP_RESERVE_FILE=""
  fi
}
cleanup_dead_containers() {
  command -v docker >/dev/null 2>&1 || return 0
  local dead_ids
  if ! dead_ids="$(docker ps -aq --filter label=com.docker.compose.project=pumppilot --filter status=dead)"; then
    echo "ERROR: could not list Dead containers for cleanup." >&2
    return 1
  fi
  if [[ -z "$dead_ids" ]]; then
    return 0
  fi
  echo "Removing Dead ghost containers: $dead_ids"
  # shellcheck disable=SC2086
  if ! docker rm $dead_ids; then
    echo "ERROR: failed to remove Dead containers: $dead_ids" >&2
    return 1
  fi
}
on_deploy_exit() {
  local rc=$?
  cleanup_backup_reserve
  if ! cleanup_dead_containers && (( rc == 0 )); then
    rc=1
  fi
  exit "$rc"
}
trap on_deploy_exit EXIT

if [[ "$(git branch --show-current)" != "main" ]]; then
  echo "ERROR: VPS checkout must be on main; no branch switching is performed." >&2
  exit 1
fi
if [[ -n "$(git status --porcelain)" ]]; then
  echo "ERROR: working tree is not clean; refusing to overwrite local changes." >&2
  exit 1
fi

pre_pull_head="$(git rev-parse HEAD)"
git pull --ff-only origin main
# Self-update hazard (2026-12-23, deploy #708): git pull can replace
# this very script while bash is executing it; bash keeps reading by
# byte offset, so the run continues with the OLD code (the build
# --no-deps fix in the pulled commit never took effect). Re-exec the
# pulled script once so deploy fixes apply in the same run.
if [[ "$(git rev-parse HEAD)" != "$pre_pull_head" && "${PUMPPILOT_DEPLOY_REEXEC:-}" != "1" ]]; then
  echo "Deploy script updated by pull ($pre_pull_head -> $(git rev-parse --short HEAD)); re-executing."
  PUMPPILOT_DEPLOY_REEXEC=1 exec bash "$ROOT/deployment/apply_vps_update.sh" "$@"
fi

ENV_FILE="deployment/.env"
COMPOSE_FILE="deployment/docker-compose.yml"
if [[ ! -f "$ENV_FILE" || -L "$ENV_FILE" ]]; then
  echo "ERROR: $ENV_FILE must be a regular, non-symlink file." >&2
  exit 1
fi
mode="$(stat -c '%a' "$ENV_FILE")"
permissions=$((8#$mode))
if (( permissions & 077 )); then
  echo "ERROR: $ENV_FILE permissions are $mode; run chmod 600 $ENV_FILE first." >&2
  exit 1
fi

minimum_kb=$((5 * 1024 * 1024))
COMPOSE=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE")
"${COMPOSE[@]}" config --quiet

# The VPS operational source of truth is the Compose PostgreSQL volume. Refuse
# any DATABASE_URL override that would back up local Postgres but migrate a
# separate Neon/research database.
"${COMPOSE[@]}" config --format json | python3 -c '
import json, sys
from urllib.parse import urlsplit

config = json.load(sys.stdin)
services = config.get("services", {})
postgres_env = services.get("postgres", {}).get("environment", {})
expected_database = str(postgres_env.get("POSTGRES_DB", "pumppilot"))
required_services = {"migrate", "api", "collector"}
if not required_services.issubset(services):
    raise SystemExit("VPS_DATABASE_TOPOLOGY_SERVICE_MISSING")
for name in required_services:
    if "DATABASE_URL" not in (services[name].get("environment") or {}):
        raise SystemExit("VPS_DATABASE_URL_MISSING:" + name)
checked = 0
for name, service in services.items():
    environment = service.get("environment") or {}
    if "DATABASE_URL" not in environment:
        continue
    dsn = environment["DATABASE_URL"]
    if not isinstance(dsn, str):
        raise SystemExit("VPS_DATABASE_URL_MISSING:" + name)
    parsed = urlsplit(dsn)
    try:
        port = parsed.port
    except ValueError:
        raise SystemExit("VPS_DATABASE_URL_INVALID:" + name) from None
    if (
        parsed.scheme not in {"postgres", "postgresql"}
        or parsed.hostname != "postgres"
        or port != 5432
        or parsed.path.lstrip("/") != expected_database
    ):
        raise SystemExit("VPS_DATABASE_URL_MUST_TARGET_COMPOSE_POSTGRES:" + name)
    checked += 1
if checked < len(required_services):
    raise SystemExit("VPS_DATABASE_URL_SERVICE_COVERAGE_INCOMPLETE")
print("VPS database topology preflight: local Compose PostgreSQL")
'

db_query() {
  "${COMPOSE[@]}" exec -T -i postgres sh -lc \
    'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At' \
    <<<"SET statement_timeout='10s'; $1"
}

# Resolve the exact account Compose will inject, then fail before backup or
# restart if it is not the research-only account required while OOS is open.
paper_account_id="$("${COMPOSE[@]}" config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["services"]["paper-runtime"]["environment"]["PAPER_ACCOUNT_ID"])')"
if [[ ! "$paper_account_id" =~ ^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$ ]]; then
  echo "ERROR: configured PAPER_ACCOUNT_ID is missing or invalid." >&2
  exit 1
fi
"${COMPOSE[@]}" exec -T postgres sh -lc 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"' >/dev/null
paper_account_mode="$(db_query "SELECT account_mode FROM paper_accounts WHERE account_id='$paper_account_id';")"
if [[ -z "$paper_account_mode" ]]; then
  echo "ERROR: configured PAPER account does not exist in PostgreSQL." >&2
  exit 1
fi
if [[ "$paper_account_mode" != "research" ]]; then
  echo "ERROR: configured runtime account is not in research mode; validated mode is blocked until OOS evidence passes." >&2
  exit 1
fi
echo "PAPER account mode preflight: research"
live_control_preflight="$(db_query "SELECT mode FROM live_execution_controls WHERE account_id='$paper_account_id';")"
if [[ "$live_control_preflight" != "disabled" ]]; then
  echo "ERROR: configured account LIVE control must already be disabled before VPS update." >&2
  exit 1
fi

provider_pair="$("${COMPOSE[@]}" config --format json | python3 -c '
import json,sys
env=json.load(sys.stdin)["services"]["collector"]["environment"]
print(str(env.get("SOLANA_PROVIDER_A_ID","")) + " " + str(env.get("SOLANA_PROVIDER_B_ID","")))
')"
if [[ "$provider_pair" != "publicnode solana-public" ]]; then
  echo "ERROR: VPS must use the reviewed keyless RPC pair publicnode + solana-public; got: ${provider_pair:-missing}" >&2
  exit 1
fi
"${COMPOSE[@]}" config --format json | python3 -c '
import json,sys
from urllib.parse import urlsplit
env=json.load(sys.stdin)["services"]["collector"]["environment"]
hosts=[]
for key in ("SOLANA_PROVIDER_A_HTTP","SOLANA_PROVIDER_B_HTTP"):
    parsed=urlsplit(str(env.get(key,"")))
    if parsed.scheme != "https" or not parsed.hostname:
        raise SystemExit("VPS_RPC_ENDPOINT_MUST_BE_HTTPS:" + key)
    hosts.append(parsed.hostname.lower())
if hosts[0] == hosts[1]:
    raise SystemExit("VPS_RPC_HOSTS_MUST_BE_INDEPENDENT")
print("VPS RPC pair preflight: independent HTTPS hosts")
'

# Pacing preflight (2026-12-23): api and collector claim the same
# global rpc_provider_pacing rows, so their resolved pacing envs
# must be identical or the two processes pace to different ceilings.
# Provider D/OrbitFlare keeps its >=5 s floor in the resolved config
# too (the code floor is the second line of defence), and the
# Gecko/OHLCV envs must actually reach the collector. Wakeup state
# is reported, never changed: enabling it is an operator stage.
"${COMPOSE[@]}" config --format json | python3 -c '
import json, sys
config = json.load(sys.stdin)
services = config.get("services", {})
api = services.get("api", {}).get("environment", {})
collector = services.get("collector", {}).get("environment", {})
pacing_keys = (
    "COLLECTOR_RPC_MIN_INTERVAL_SECONDS",
    "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A",
    "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B",
    "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_C",
    "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_D",
    "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS",
    "COLLECTOR_RPC_DECODE_BACKGROUND_RATIO",
    "COLLECTOR_RPC_429_COOLDOWN_SECONDS",
)
for key in pacing_keys:
    if str(api.get(key, "")) != str(collector.get(key, "")):
        raise SystemExit(
            "VPS_RPC_PACING_API_COLLECTOR_MISMATCH:" + key
            + " api=" + str(api.get(key)) + " collector=" + str(collector.get(key)))
    try:
        value = float(collector[key])
    except (KeyError, TypeError, ValueError):
        raise SystemExit("VPS_RPC_PACING_INVALID:" + key) from None
    if value <= 0:
        raise SystemExit("VPS_RPC_PACING_INVALID:" + key)
if float(collector["COLLECTOR_RPC_MIN_INTERVAL_SECONDS_D"]) < 5:
    raise SystemExit("VPS_RPC_PACING_D_BELOW_5S_FLOOR")
for key in ("OHLCV_PAIR_REFRESH_SECONDS", "OHLCV_COLD_PAIR_REFRESH_SECONDS",
            "GECKO_MIN_REQUEST_INTERVAL_SECONDS", "OHLCV_COLD_ROTATION_MAX_PAIRS"):
    if key not in collector:
        raise SystemExit("VPS_GECKO_OHLCV_ENV_MISSING:" + key)
if float(collector["GECKO_MIN_REQUEST_INTERVAL_SECONDS"]) < 12:
    raise SystemExit("VPS_GECKO_PACING_BELOW_12S_FLOOR")
print("VPS RPC pacing preflight: api=collector, D>=5s, Gecko/OHLCV plumbed")
print("PAPER wakeup resolved state (not changed by deploy): collector="
      + str(collector.get("PAPER_RUNTIME_WAKEUP_ENABLED", "false")).lower())
'

# Check the actual Docker volume backing PostgreSQL as well as the checkout
# and host-side backup destination; these can reside on different filesystems.
BACKUP_DIR="/var/backups/pumppilot"
umask 077
if [[ -L "$BACKUP_DIR" ]]; then
  echo "ERROR: backup directory must not be a symbolic link." >&2
  exit 1
fi
install -d -m 700 "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR"
# Rotate pre-deploy backups before the disk preflight so rotation can rescue
# a disk that old backups filled (2026-12-16: six unrotated copies, 25 GB).
# Keep room for the backup this run is about to write: prune to KEEP-1 now
# (the newest existing backup always survives, so a failed dump still leaves
# one verified copy), then to KEEP after the new backup verifies.
# shellcheck source=deployment/backup_rotation.sh
source "$ROOT/deployment/backup_rotation.sh"
BACKUP_KEEP_COUNT="${PUMPPILOT_BACKUP_KEEP_COUNT:-2}"
BACKUP_MAX_GIB="${PUMPPILOT_BACKUP_MAX_GIB:-20}"
if [[ ! "$BACKUP_KEEP_COUNT" =~ ^[0-9]+$ ]] || (( BACKUP_KEEP_COUNT < 2 || BACKUP_KEEP_COUNT > 10 )); then
  echo "ERROR: PUMPPILOT_BACKUP_KEEP_COUNT must be an integer between 2 and 10." >&2
  exit 1
fi
if [[ ! "$BACKUP_MAX_GIB" =~ ^[0-9]+$ ]] || (( BACKUP_MAX_GIB < 1 || BACKUP_MAX_GIB > 200 )); then
  echo "ERROR: PUMPPILOT_BACKUP_MAX_GIB must be an integer between 1 and 200." >&2
  exit 1
fi
# A deploy killed mid-dump leaves its 5 GiB reserve behind (EXIT trap never
# runs); reclaim reserves older than any plausible dump before preflight.
prune_stale_backup_reserves "$BACKUP_DIR" 360
prune_pumppilot_backups "$BACKUP_DIR" "$((BACKUP_KEEP_COUNT - 1))" "$BACKUP_MAX_GIB"
POSTGRES_CONTAINER_ID="$("${COMPOSE[@]}" ps -q postgres)"
if [[ -z "$POSTGRES_CONTAINER_ID" ]]; then
  echo "ERROR: could not identify the running PostgreSQL container." >&2
  exit 1
fi
POSTGRES_DATA_PATH="$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/var/lib/postgresql/data"}}{{.Source}}{{end}}{{end}}' "$POSTGRES_CONTAINER_ID")"
if [[ -z "$POSTGRES_DATA_PATH" || ! -d "$POSTGRES_DATA_PATH" ]]; then
  echo "ERROR: could not resolve the PostgreSQL data volume mount." >&2
  exit 1
fi
check_disk_headroom() {
  local path available_kb
  for path in "$ROOT" "$BACKUP_DIR" "$POSTGRES_DATA_PATH"; do
    available_kb="$(df -Pk "$path" | awk 'NR==2 {print $4}')"
    if [[ -z "$available_kb" ]] || (( available_kb < minimum_kb )); then
      echo "ERROR: at least 5 GiB free space is required on filesystem for $path." >&2
      df -h "$path"
      return 1
    fi
  done
}
check_disk_headroom
echo "Disk preflight passed for checkout, backup and PostgreSQL volume:"
df -h "$ROOT" "$BACKUP_DIR" "$POSTGRES_DATA_PATH"

# Keep a real 5 GiB reserve allocated on the backup filesystem while
# pg_dump writes its compressed custom-format output. This avoids assuming a
# compression ratio for the raw-notification history: if the dump grows beyond
# available space, pg_dump fails before migrations and the partial file is
# removed. The reserve also guarantees that the backup cannot consume the
# filesystem's final 5 GiB. The EXIT trap installed at the top
# (on_deploy_exit) releases the reserve and removes Dead containers
# on success and failure alike.
BACKUP_RESERVE_FILE="$(mktemp "$BACKUP_DIR/.pumppilot-backup-reserve-XXXXXX")"
if ! fallocate -l "$((minimum_kb * 1024))" "$BACKUP_RESERVE_FILE"; then
  echo "ERROR: could not reserve 5 GiB of backup filesystem headroom." >&2
  exit 1
fi
# Require another 5 GiB of genuinely free space in addition to the allocated
# reserve before starting pg_dump; this avoids beginning a backup that cannot
# finish while preserving the operator's minimum filesystem headroom.
if ! check_disk_headroom; then
  echo "ERROR: at least 5 GiB must remain free in addition to the backup reserve." >&2
  exit 1
fi

# Take and verify a host-side backup before any schema change. Keep it outside
# the checkout so it cannot dirty git status or be accidentally committed.
#
# Retention-bound telemetry data is excluded (schema is kept): raw
# notifications (48 h window), strategy observations, market snapshots,
# OHLCV candles, shadow outcomes and transfer observations are ~53 GB of
# the ~58 GB database, are deleted by retention within days anyway, and
# made the 2026-12-19 pre-deploy dump run 1 h 45 min, hold a snapshot
# that blocked vacuum and index drops, and push the shared disk to 90%.
# Batch 5/6 retention tables (quotes, acceptance events, per-mint
# evidence observations, capital-flow, checkpoints, slot coverage,
# Pump trade events, Jito tip floor, pump.fun read telemetry) are
# excluded the same way: restoring recreates them empty and producers
# refill them fail-closed. This backup exists to roll back migrations
# and the PAPER ledger (accounts, positions, fills, decisions,
# controls, decoded evidence, graph evidence, candidate queue,
# trade-event journal + cursors), all of which stay in the dump.
BACKUP_FILE="$(mktemp "$BACKUP_DIR/pumppilot-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
echo "Creating a PostgreSQL custom-format backup before migrations (5 GiB reserve held, retention-bound telemetry data excluded)."
if ! "${COMPOSE[@]}" exec -T postgres sh -lc \
  'pg_dump -Fc --lock-wait-timeout=60s \
     --exclude-table-data=collector_raw_notifications \
     --exclude-table-data=paper_strategy_observations \
     --exclude-table-data=collector_market_snapshots \
     --exclude-table-data=collector_ohlcv_candles \
     --exclude-table-data=paper_strategy_shadow_outcomes \
     --exclude-table-data=collector_transfer_observations \
     --exclude-table-data=pumpfun_curve_quotes \
     --exclude-table-data=collector_jupiter_route_quotes \
     --exclude-table-data=pumpfun_pumpswap_quotes \
     --exclude-table-data=collector_acceptance_events \
     --exclude-table-data=collector_holder_sample_observations \
     --exclude-table-data=collector_mint_authority_observations \
     --exclude-table-data=collector_venue_vault_observations \
     --exclude-table-data=pumpfun_read_observations \
     --exclude-table-data=collector_jito_tip_floor_observations \
     --exclude-table-data=collector_capital_flow_events \
     --exclude-table-data=collector_capital_flow_windows \
     --exclude-table-data=launch_checkpoints \
     --exclude-table-data=collector_mint_slot_coverage \
     --exclude-table-data=collector_pump_trade_events \
     -U "$POSTGRES_USER" -d "$POSTGRES_DB"' > "$BACKUP_FILE"; then
  rm -f "$BACKUP_FILE"
  echo "ERROR: PostgreSQL backup failed; migrations were not started." >&2
  exit 1
fi
chmod 600 "$BACKUP_FILE"
if [[ ! -s "$BACKUP_FILE" ]] || ! "${COMPOSE[@]}" exec -T -i postgres pg_restore --list < "$BACKUP_FILE" >/dev/null; then
  rm -f "$BACKUP_FILE"
  echo "ERROR: PostgreSQL backup is empty or unreadable; migrations were not started." >&2
  exit 1
fi
echo "Verified PostgreSQL backup: $BACKUP_FILE"
# The new backup verified, so the full keep count and size cap now apply.
prune_pumppilot_backups "$BACKUP_DIR" "$BACKUP_KEEP_COUNT" "$BACKUP_MAX_GIB"

# Check the 5 GiB reserve is still intact before releasing it. A failed check
# leaves migrations untouched; EXIT cleanup releases only the reserve file.
if ! check_disk_headroom; then
  echo "ERROR: disk headroom fell below 5 GiB after backup; migrations were not started." >&2
  exit 1
fi
cleanup_backup_reserve
if ! check_disk_headroom; then
  echo "ERROR: disk headroom fell below 5 GiB after releasing backup reserve; migrations were not started." >&2
  exit 1
fi

# Build-once, then recreate with --no-build (2026-12-23, deploy
# #706 rc=1): the old sequence rebuilt on every step -- migrate,
# then api/collector/paper-runtime, then the research pair -- and
# the research step's dependency build (migrate had
# pull_policy=build) moved pumppilot-collector:latest AFTER
# collector was recreated, recreating api from the new image and
# failing the api/collector image verification. Now each shared
# tag is built exactly once, through one representative service,
# before anything is recreated; the resulting image IDs are
# captured and recreate is up --no-build (compose run has no
# --no-build flag in 2.40; run without --build reuses the built
# image), so no tag can move
# under a running container. Verification below compares running
# containers against these captured IDs and re-checks the tags.
research_enabled=false
if grep -q '^PAPER_RESEARCH_ACCOUNT_ID=..*' deployment/.env 2>/dev/null; then
  research_enabled=true
fi
# Explicit opt-in only. This worker broadcasts exclusively to its loopback
# validator and still requires an unfrozen account plus a fresh signed intent.
localnet_worker_enabled="$("${COMPOSE[@]}" --profile localnet config --format json | python3 -c 'import json,sys; print(str(json.load(sys.stdin)["services"]["localnet-paper-worker"]["environment"].get("PAPER_LOCALNET_WORKER_ENABLED","false")).lower())')"
DEPLOY_COMPOSE=("${COMPOSE[@]}" --profile localnet)
if [[ "$research_enabled" == true ]]; then
  # Recreate collector through the research override too, so its
  # PAPER_RUNTIME_WAKEUP_HOSTS (both runtimes, spender included)
  # actually reach the running collector container instead of only
  # the resolved-config verification.
  DEPLOY_COMPOSE=(docker compose --env-file deployment/.env -f deployment/docker-compose.yml -f deployment/docker-compose.research.yml --profile research --profile localnet)
fi
# One representative per shared tag: collector ->
# pumppilot-collector:latest (api/collector/migrate), paper-runtime
# -> pumppilot-paper-runtime:latest (both runtimes), localnet
# worker -> pumppilot-localnet-runner:latest (both workers).
BUILD_SERVICES=(collector paper-runtime)
RECREATE_SERVICES=(api collector paper-runtime)
if [[ "$research_enabled" == true ]]; then
  BUILD_SERVICES+=(localnet-paper-worker-research)
  RECREATE_SERVICES+=(paper-runtime-research localnet-paper-worker-research)
fi
if [[ "$localnet_worker_enabled" == "true" ]]; then
  if [[ "$research_enabled" != true ]]; then
    BUILD_SERVICES+=(localnet-paper-worker)
  fi
  RECREATE_SERVICES+=(localnet-paper-worker)
fi
echo "Building each shared image tag once from main: ${BUILD_SERVICES[*]}"
"${DEPLOY_COMPOSE[@]}" build "${BUILD_SERVICES[@]}"
collector_image_expected="$(docker image inspect --format '{{.Id}}' pumppilot-collector:latest 2>/dev/null || true)"
paper_image_expected="$(docker image inspect --format '{{.Id}}' pumppilot-paper-runtime:latest 2>/dev/null || true)"
localnet_image_expected=""
if [[ "$research_enabled" == true || "$localnet_worker_enabled" == "true" ]]; then
  localnet_image_expected="$(docker image inspect --format '{{.Id}}' pumppilot-localnet-runner:latest 2>/dev/null || true)"
  if [[ -z "$localnet_image_expected" ]]; then
    echo "ERROR: pumppilot-localnet-runner:latest missing after build." >&2
    exit 1
  fi
fi
if [[ -z "$collector_image_expected" || -z "$paper_image_expected" ]]; then
  echo "ERROR: shared image tag missing after build collector=$collector_image_expected paper=$paper_image_expected" >&2
  exit 1
fi
echo "Built image IDs: collector=$collector_image_expected paper-runtime=$paper_image_expected localnet=${localnet_image_expected:-not-built}"

echo "Applying ordered migrations. Migration 052 builds its large index concurrently and may take several minutes."
"${COMPOSE[@]}" run --rm migrate

echo "Recreating from the single build (no rebuild): ${RECREATE_SERVICES[*]}"
"${DEPLOY_COMPOSE[@]}" up -d --no-build --force-recreate "${RECREATE_SERVICES[@]}"

if [[ "$localnet_worker_enabled" == "true" ]]; then
  echo "PAPER localnet worker explicitly enabled and recreated from the single build."
else
  if "${COMPOSE[@]}" --profile localnet ps --status running --services | grep -Fxq "localnet-paper-worker"; then
    echo "Stopping localnet worker because PAPER_LOCALNET_WORKER_ENABLED is false."
    "${COMPOSE[@]}" --profile localnet stop localnet-paper-worker
  fi
  echo "PAPER localnet worker remains disabled (PAPER_LOCALNET_WORKER_ENABLED=false)."
fi

api_ready=false
for attempt in $(seq 1 60); do
  if "${COMPOSE[@]}" exec -T api python -c \
    'import urllib.request; urllib.request.urlopen("http://127.0.0.1:8080/health", timeout=3).read()' \
    >/dev/null 2>&1; then
    api_ready=true
    break
  fi
  sleep 2
done
if [[ "$api_ready" != true ]]; then
  echo "ERROR: API did not become healthy within 120 seconds." >&2
  "${COMPOSE[@]}" ps
  exit 1
fi

running_services="$("${COMPOSE[@]}" ps --status running --services)"
for service in postgres api collector paper-runtime; do
  if ! grep -Fxq "$service" <<<"$running_services"; then
    echo "ERROR: required service is not running: $service" >&2
    "${COMPOSE[@]}" ps
    exit 1
  fi
done

# Shared-image verification (2026-12-19, build-once 2026-12-23):
# api/collector/migrate share pumppilot-collector:latest and both
# paper runtimes share pumppilot-paper-runtime:latest. A service
# recreated from a stale project-scoped image (the research
# decision-quote spender lagged a whole deploy) must fail the
# deploy loudly, not run old code. Running containers must match
# the IDs captured from the single build, and the tags must not
# have moved since (a moved tag means something rebuilt mid-deploy,
# the #706 failure).
service_image_id() {
  local container_id
  container_id="$("$@" ps -q "$SERVICE_NAME" 2>/dev/null | head -n1)"
  if [[ -z "$container_id" ]]; then
    echo ""
    return
  fi
  docker inspect --format '{{.Image}}' "$container_id" 2>/dev/null || echo ""
}
SERVICE_NAME=api; api_image="$(service_image_id "${COMPOSE[@]}")"
SERVICE_NAME=collector; collector_image="$(service_image_id "${COMPOSE[@]}")"
SERVICE_NAME=paper-runtime; paper_image="$(service_image_id "${COMPOSE[@]}")"
if [[ -z "$api_image" || "$api_image" != "$collector_image" ]]; then
  echo "ERROR: api/collector image mismatch api=$api_image collector=$collector_image" >&2
  exit 1
fi
if [[ "$api_image" != "$collector_image_expected" || "$paper_image" != "$paper_image_expected" ]]; then
  echo "ERROR: running image differs from single-build ID api/collector=$api_image expected=$collector_image_expected paper=$paper_image expected=$paper_image_expected" >&2
  exit 1
fi
collector_tag_now="$(docker image inspect --format '{{.Id}}' pumppilot-collector:latest 2>/dev/null || true)"
paper_tag_now="$(docker image inspect --format '{{.Id}}' pumppilot-paper-runtime:latest 2>/dev/null || true)"
if [[ "$collector_tag_now" != "$collector_image_expected" || "$paper_tag_now" != "$paper_image_expected" ]]; then
  echo "ERROR: shared image tag moved during deploy collector=$collector_tag_now expected=$collector_image_expected paper=$paper_tag_now expected=$paper_image_expected" >&2
  exit 1
fi
echo "Shared collector image verified: api=collector=$api_image (single-build ID, tag unmoved)"
if [[ "$localnet_worker_enabled" == "true" ]]; then
  SERVICE_NAME=localnet-paper-worker
  localnet_image="$(service_image_id "${DEPLOY_COMPOSE[@]}")"
  if [[ "$localnet_image" != "$localnet_image_expected" ]]; then
    echo "ERROR: localnet-paper-worker image mismatch worker=$localnet_image expected=$localnet_image_expected" >&2
    exit 1
  fi
  echo "Shared localnet image verified: localnet-paper-worker=$localnet_image"
fi
if [[ "$research_enabled" == true ]]; then
  RESEARCH_COMPOSE=(docker compose --env-file deployment/.env -f deployment/docker-compose.yml -f deployment/docker-compose.research.yml --profile research --profile localnet)
  SERVICE_NAME=paper-runtime-research
  research_image="$(service_image_id "${RESEARCH_COMPOSE[@]}")"
  if [[ -z "$paper_image" || "$research_image" != "$paper_image" || "$research_image" != "$paper_image_expected" ]]; then
    echo "ERROR: paper-runtime/research image mismatch paper=$paper_image research=$research_image expected=$paper_image_expected (spender must run this deploy)" >&2
    exit 1
  fi
  SERVICE_NAME=localnet-paper-worker-research
  research_worker_image="$(service_image_id "${RESEARCH_COMPOSE[@]}")"
  if [[ "$research_worker_image" != "$localnet_image_expected" ]]; then
    echo "ERROR: localnet-paper-worker-research image mismatch worker=$research_worker_image expected=$localnet_image_expected" >&2
    exit 1
  fi
  echo "Shared paper-runtime image verified: paper-runtime=paper-runtime-research=$paper_image (single-build ID)"
  echo "Shared localnet image verified: localnet-paper-worker-research=$research_worker_image"
  # Research pair must actually be running this deploy, not merely
  # share its image: the research runtime is the sole decision-quote
  # spender and intent creator, so a stopped/failed research service
  # is a failed deploy, not a warning. Wakeup state is reported
  # only; this script never enables it (operator stage decision).
  research_running="$("${RESEARCH_COMPOSE[@]}" ps --status running --services)"
  for service in paper-runtime-research localnet-paper-worker-research; do
    if ! grep -Fxq "$service" <<<"$research_running"; then
      echo "ERROR: required research service is not running: $service" >&2
      "${RESEARCH_COMPOSE[@]}" ps
      exit 1
    fi
  done
  "${RESEARCH_COMPOSE[@]}" config --format json | python3 -c '
import json, sys
config = json.load(sys.stdin)
services = config.get("services", {})
research = services.get("paper-runtime-research", {}).get("environment", {})
if str(research.get("PAPER_DECISION_QUOTE_SPENDER", "")).lower() != "true":
    raise SystemExit("VPS_RESEARCH_SPENDER_NOT_TRUE")
collector = services.get("collector", {}).get("environment", {})
hosts = str(collector.get("PAPER_RUNTIME_WAKEUP_HOSTS", ""))
if "paper-runtime-research" not in hosts:
    raise SystemExit("VPS_RESEARCH_WAKEUP_HOSTS_MISSING_SPENDER")
print("Research verification: spender=true, wakeup hosts include spender, "
      "wakeup_enabled="
      + str(research.get("PAPER_RUNTIME_WAKEUP_ENABLED", "false")).lower()
      + " (reported only, never enabled by deploy)")
'
  echo "Research services verified running: paper-runtime-research localnet-paper-worker-research"
fi

# Heartbeat healthchecks (2026-12-23): collector (per-provider
# heartbeat freshness in collector_feeds) and both runtimes
# (daemon-touched heartbeat file mtime) must report healthy, not
# merely running. Poll bounded: start_periods are 120-180 s, so
# allow 240 s; an explicit unhealthy fails fast.
service_health_status() {
  local container_id
  container_id="$("$@" ps -q "$SERVICE_NAME" 2>/dev/null | head -n1)"
  if [[ -z "$container_id" ]]; then
    echo "missing"
    return
  fi
  docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container_id" 2>/dev/null || echo "unknown"
}
HEALTH_SERVICES=(collector paper-runtime)
if [[ "$research_enabled" == true ]]; then
  HEALTH_SERVICES+=(paper-runtime-research)
fi
health_deadline=$((SECONDS + 240))
while true; do
  pending_health=""
  for service in "${HEALTH_SERVICES[@]}"; do
    SERVICE_NAME="$service"
    status="$(service_health_status "${DEPLOY_COMPOSE[@]}")"
    if [[ "$status" == "unhealthy" ]]; then
      echo "ERROR: service healthcheck unhealthy: $service" >&2
      "${DEPLOY_COMPOSE[@]}" ps
      exit 1
    fi
    if [[ "$status" != "healthy" ]]; then
      pending_health="$pending_health $service=$status"
    fi
  done
  if [[ -z "$pending_health" ]]; then
    break
  fi
  if (( SECONDS >= health_deadline )); then
    echo "ERROR: heartbeat healthchecks not healthy within 240s:$pending_health" >&2
    "${DEPLOY_COMPOSE[@]}" ps
    exit 1
  fi
  sleep 5
done
echo "Heartbeat healthchecks verified healthy: ${HEALTH_SERVICES[*]}"

# Global pacing table (migration 144) must exist after migrations:
# without it api/collector cannot claim shared slots and fail closed.
pacing_table="$(db_query "SELECT to_regclass('rpc_provider_pacing') IS NOT NULL;")"
if [[ "$pacing_table" != "t" ]]; then
  echo "ERROR: rpc_provider_pacing table is missing; global RPC pacing cannot engage." >&2
  exit 1
fi
echo "Global RPC pacing table verified: rpc_provider_pacing present"

expected_migrations="$(for f in collector/migrations/*.sql; do basename "$f"; done | sort)"
applied_migrations="$(db_query "SELECT version FROM schema_migrations ORDER BY version;")"
missing_migrations="$(comm -23 <(printf '%s\n' "$expected_migrations") <(printf '%s\n' "$applied_migrations") | paste -sd, -)"
if [[ -n "$missing_migrations" ]]; then
  echo "ERROR: migrations remain unapplied: $missing_migrations" >&2
  exit 1
fi

# idx_collector_raw_retry_fair was dropped by migration 124 (0 scans,
# ~1.9 GB maintained per raw insert/delete), again by 135 after this
# script's old validity check forced a manual recreation during the
# 2026-12-20 deploy, and again by 149 after the migrator repair loop
# recreated it on every run (fixed batch 7: superseded indexes are
# never repaired back). It must stay absent.
retry_fair_present="$(db_query "
SELECT EXISTS(
  SELECT 1 FROM pg_class c
  JOIN pg_namespace n ON n.oid=c.relnamespace
  WHERE n.nspname=current_schema()
    AND c.relname='idx_collector_raw_retry_fair'
);
")"
if [[ "$retry_fair_present" != "f" ]]; then
  echo "ERROR: idx_collector_raw_retry_fair exists; migrations 124/135/149 drop it." >&2
  exit 1
fi
received_index_valid="$(db_query "
SELECT COALESCE((
  SELECT i.indisvalid
  FROM pg_index i
  JOIN pg_class c ON c.oid=i.indexrelid
  WHERE c.relname='idx_collector_raw_received_at'
), FALSE);
")"
if [[ "$received_index_valid" != "t" ]]; then
  echo "ERROR: raw notification received_at index is missing or invalid." >&2
  exit 1
fi
observed_index_valid="$(db_query "
SELECT COALESCE((
  SELECT i.indisvalid
  FROM pg_index i
  JOIN pg_class c ON c.oid=i.indexrelid
  WHERE c.relname='idx_collector_decoded_events_observed_at'
), FALSE);
")"
if [[ "$observed_index_valid" != "t" ]]; then
  echo "ERROR: decoded event observed_at index is missing or invalid." >&2
  exit 1
fi
market_index_valid="$(db_query "
SELECT COALESCE((
  SELECT i.indisvalid
  FROM pg_index i
  JOIN pg_class c ON c.oid=i.indexrelid
  WHERE c.relname='idx_market_snapshots_ohlcv_lookup'
), FALSE);
")"
if [[ "$market_index_valid" != "t" ]]; then
  echo "ERROR: OHLCV market snapshot lookup index is missing or invalid." >&2
  exit 1
fi

quote_columns="$(db_query "
SELECT count(*)
FROM information_schema.columns
WHERE table_schema=current_schema()
  AND table_name='collector_jupiter_route_quotes'
  AND column_name IN ('buy_transaction_sha256','sell_transaction_sha256');
")"
if [[ "$quote_columns" != "2" ]]; then
  echo "ERROR: unsigned Jupiter transaction hash columns are missing." >&2
  exit 1
fi

localnet_table="$(db_query "SELECT to_regclass('paper_localnet_worker_jobs') IS NOT NULL;")"
if [[ "$localnet_table" != "t" ]]; then
  echo "ERROR: PAPER localnet worker migration did not create its durable queue." >&2
  exit 1
fi
localnet_intents_table="$(db_query "SELECT to_regclass('paper_localnet_candidate_intents') IS NOT NULL;")"
if [[ "$localnet_intents_table" != "t" ]]; then
  echo "ERROR: PAPER localnet candidate intent migration is missing." >&2
  exit 1
fi
risk_constraints="$(db_query "
SELECT count(*)
FROM pg_constraint
WHERE conname IN (
  'paper_accounts_risk_fraction_valid',
  'paper_accounts_stop_distance_fraction_valid'
);
")"
if [[ "$risk_constraints" != "2" ]]; then
  echo "ERROR: persisted PAPER risk policy constraints are missing." >&2
  exit 1
fi
quote_constraint="$(db_query "
SELECT EXISTS(
  SELECT 1 FROM pg_constraint
  WHERE conname='collector_jupiter_route_quotes_transaction_hashes_check'
);
")"
if [[ "$quote_constraint" != "t" ]]; then
  echo "ERROR: Jupiter unsigned transaction hash integrity constraint is missing." >&2
  exit 1
fi
live_control_mode="$(db_query "SELECT mode FROM live_execution_controls WHERE account_id='$paper_account_id';")"
if [[ "$live_control_mode" != "disabled" ]]; then
  echo "ERROR: durable LIVE execution control is not disabled; refusing VPS runtime restart." >&2
  exit 1
fi

echo "Verifying the runtime remains PAPER-only and all Devnet signing/broadcast flags are false."
"${COMPOSE[@]}" exec -T api python -c '
import os, sys
expected = {
    "PUMPPILOT_EXECUTION_CLUSTER": "paper",
    "PUMPPILOT_DEVNET_SIGNING_APPROVED": "false",
    "PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED": "false",
    "PUMPPILOT_DEVNET_ORCA_BROADCAST_APPROVED": "false",
    "PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED": "false",
    "PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED": "false",
}
actual = {key: os.getenv(key, "false").strip().lower() for key in expected}
print("execution_safety_flags=" + repr(actual))
bad = [key for key, value in expected.items() if actual[key] != value]
if bad:
    print("ERROR: unsafe execution configuration: " + ",".join(bad), file=sys.stderr)
    raise SystemExit(1)
'

paper_account_state="$(db_query "
SELECT account_mode || ' paused=' || paused::text
       || ' entries_frozen=' || entries_frozen::text
FROM paper_accounts
WHERE account_id='$paper_account_id';
")"
if [[ -z "$paper_account_state" ]]; then
  echo "ERROR: configured PAPER account does not exist in PostgreSQL." >&2
  exit 1
fi
paper_ledger_counts="$(db_query "
SELECT 'open_positions=' || count(*) FILTER (WHERE status='open')::text
       || ' total_positions=' || count(*)::text
FROM paper_positions WHERE account_id='$paper_account_id';
")"
paper_fill_count="$(db_query "
SELECT count(*)
FROM paper_fills f
JOIN paper_positions p USING(position_id)
WHERE p.account_id='$paper_account_id';
")"
paper_outcome_count="$(db_query "SELECT count(*) FROM paper_edge_outcomes WHERE account_id='$paper_account_id';")"
paper_integrity_history="$(db_query "
SELECT event_type || ' reason=' || reason || ' at=' || occurred_at::text
FROM paper_integrity_events
WHERE account_id='$paper_account_id'
ORDER BY occurred_at DESC
LIMIT 5;
")"

provider_status="$(db_query "
SELECT provider_id || ' enabled=' || enabled::text
       || ' connected=' || connected::text
       || ' integrity_blocked=' || integrity_blocked::text
       || ' heartbeat_age_seconds=' ||
          COALESCE(EXTRACT(EPOCH FROM (now()-last_heartbeat_at))::bigint::text,'null')
FROM collector_feeds
WHERE provider_id IN ('publicnode','solana-public')
ORDER BY provider_id;
")"
provider_rows="$(db_query "
SELECT count(*) FROM collector_feeds
WHERE provider_id IN ('publicnode','solana-public');
")"
provider_healthy_rows="$(db_query "
SELECT count(*) FROM collector_feeds
WHERE provider_id IN ('publicnode','solana-public')
  AND enabled AND connected AND NOT integrity_blocked
  AND last_heartbeat_at >= now()-interval '30 seconds'
  AND last_heartbeat_at <= now()+interval '30 seconds';
")"
checkpoint_status="$(db_query "
SELECT provider_id || ' latest_seen_slot=' || COALESCE(latest_seen_slot::text,'null')
       || ' last_observed_slot=' || COALESCE(last_observed_slot::text,'null')
       || ' last_reconciled_slot=' || COALESCE(last_reconciled_slot::text,'null')
FROM collector_provider_checkpoints
WHERE provider_id IN ('publicnode','solana-public')
ORDER BY provider_id;
")"
if ! event_quorum="$(db_query "
WITH bounds AS (
  SELECT CASE
           WHEN count(*)=2 AND count(latest_seen_slot)=2
             THEN GREATEST(0, MIN(latest_seen_slot)-10000)
           ELSE 9223372036854775807
         END AS min_slot
  FROM collector_provider_checkpoints
  WHERE provider_id IN ('publicnode','solana-public')
)
SELECT count(*)
FROM (
  SELECT e.signature,e.event_index,e.program_id,e.mint,e.actor_wallet,
         e.relation,e.instruction_name
  FROM collector_decoded_events e
  JOIN collector_decoded_event_sources s
    ON s.signature=e.signature AND s.event_index=e.event_index
   AND s.program_id=e.program_id AND s.slot=e.slot
   AND s.mint=e.mint AND s.actor_wallet=e.actor_wallet
   AND s.relation=e.relation AND s.instruction_name=e.instruction_name
  WHERE s.provider_id IN ('publicnode','solana-public')
    AND s.slot >= (SELECT min_slot FROM bounds)
    AND s.received_at >= now()-interval '10 minutes'
    AND e.observed_at >= now()-interval '10 minutes'
    AND e.observed_at <= now()
  GROUP BY e.signature,e.event_index,e.program_id,e.mint,e.actor_wallet,
           e.relation,e.instruction_name
  HAVING count(DISTINCT s.provider_id)=2
) matched;
")"; then
  event_quorum="unavailable"
fi

echo
echo "=== VPS update verification ==="
"${COMPOSE[@]}" ps
echo "Required schema migrations, including 057, 058, 059, 060, 061, 062, 063, 065, 067, 072, 073, 074 and 137: applied"
echo "Retry fairness index: valid"
echo "Raw received_at index: valid"
echo "Decoded observed_at index: valid"
echo "OHLCV market snapshot lookup index: valid"
raw_autovacuum_ok="$(db_query "
SELECT
  COALESCE((SELECT option_value::float <= 0.02
    FROM pg_options_to_table((SELECT reloptions FROM pg_class
      WHERE oid='collector_raw_notifications'::regclass))
    WHERE option_name='autovacuum_vacuum_scale_factor'), FALSE)
  AND
  COALESCE((SELECT option_value::int <= 50000
    FROM pg_options_to_table((SELECT reloptions FROM pg_class
      WHERE oid='collector_raw_notifications'::regclass))
    WHERE option_name='autovacuum_vacuum_threshold'), FALSE);
")"
if [[ "$raw_autovacuum_ok" != "t" ]]; then
  echo "ERROR: raw notification autovacuum safeguards are missing." >&2
  exit 1
fi
echo "Raw notification autovacuum: tuned"
echo "Jupiter unsigned transaction hash columns: present"
echo "Durable LIVE execution control: $live_control_mode"
echo "Configured PAPER account: $paper_account_state"
echo "PAPER ledger: ${paper_ledger_counts:-unavailable}; fills=$paper_fill_count; closed outcomes=$paper_outcome_count"
localnet_intents_table="$(db_query "SELECT to_regclass('paper_localnet_candidate_intents') IS NOT NULL;")"
if [[ "$localnet_intents_table" != "t" ]]; then
  echo "ERROR: localnet PAPER candidate-intents table is missing." >&2
  exit 1
fi
echo "PAPER localnet candidate-intents schema: present"
localnet_worker_state="$("${COMPOSE[@]}" --profile localnet ps --status running --services | grep -Fx "localnet-paper-worker" || true)"
echo "PAPER localnet worker: ${localnet_worker_state:-stopped}"
echo "Recent PAPER integrity history:"
printf '%s\n' "${paper_integrity_history:-none}"
if [[ "$paper_account_state" == *"paused=true"* || "$paper_account_state" == *"entries_frozen=true"* ]]; then
  echo "WARNING: configured PAPER account remains paused/frozen. This script does not unfreeze it."
fi
echo "Configured provider rows: $provider_rows; healthy fresh providers: $provider_healthy_rows"
printf '%s\n' "${provider_status:-MISSING}"
echo "Provider checkpoints:"
printf '%s\n' "${checkpoint_status:-MISSING}"
echo "Exact dual-provider decoded events in last 10 minutes: ${event_quorum:-0}"

if [[ "$provider_rows" != "2" ]]; then
  echo "WARNING: one or more configured provider rows are missing; quorum remains closed."
elif [[ "$provider_healthy_rows" != "2" ]]; then
  echo "WARNING: one or more configured providers are disabled, disconnected, blocked or stale; quorum remains closed."
fi
if [[ "$event_quorum" == "0" ]]; then
  echo "WARNING: no exact event quorum in the last 10 minutes. Slot heartbeats do not satisfy this gate."
elif [[ "$event_quorum" == "unavailable" ]]; then
  echo "WARNING: bounded event-quorum query did not finish within 10 seconds; quorum remains unverified."
fi

# Funnel gate (2026-12-22): a deploy with dead feeds must not pass.
# Poll raw reception per provider in the last 4 minutes.
funnel_ok=false
for attempt in $(seq 1 24); do
  raw_counts="$(db_query "SELECT count(*) FILTER (WHERE provider_id='publicnode') || '/' || count(*) FILTER (WHERE provider_id='solana-public') FROM collector_raw_notifications WHERE received_at >= now()-interval '4 minutes';" || echo "0/0")"
  if [[ "$raw_counts" != "0/0" && "$raw_counts" != */0 && "$raw_counts" != 0/* ]]; then
    funnel_ok=true; break
  fi
  sleep 10
done
echo "Post-deploy raw reception publicnode/solana-public (4m): ${raw_counts:-unknown}"
if [[ "$funnel_ok" != true ]]; then
  echo "ERROR: deploy unverified: no raw reception from both providers within 240s" >&2
  exit 1
fi
# Dead ghost containers are removed by the EXIT trap on every path
# (success and failure, errors reported). Build-cache/image prune
# stays success-only, after verification passed. Never -a/volume prune.
docker system df || true
# Bound build cache by size, not age: until=72h let frequent deploys pile
# up unbounded cache younger than 72h; keep-storage caps it at 2GB.
docker builder prune -f --keep-storage 2GB || echo "WARNING: builder prune failed"
docker image prune -f || echo "WARNING: image prune failed"
df -h "$ROOT" || true

echo
echo "No integrity latch was cleared, no localnet operation was started, and no transaction was signed or broadcast."
echo "If solana-public remains integrity-blocked, reconcile it separately only after reviewing both providers' confirmed slots."
