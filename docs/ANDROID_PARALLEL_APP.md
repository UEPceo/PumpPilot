# Android parallel app (side-by-side install)

The Android app has two product flavors on the `distribution` dimension:

| Flavor | applicationId | Label | Signing |
| --- | --- | --- | --- |
| `standard` | `com.uepceo.pumppilot` | PumpPilot | debug keystore in CI (unchanged) |
| `parallel` | `com.uepceo.pumppilot.parallel` | PumpPilot Parallel | permanent keystore from GitHub Actions secrets |

The parallel flavor installs **next to** the standard app: a distinct
`applicationId` means installing or updating it never replaces the
already-installed app or its data, and the standard app never needs to be
uninstalled. Both flavors are the same code and the same read-only
backend contract; each keeps its own endpoint/session storage because
Android sandboxes them separately, so the parallel app pairs as its own
device.

## Permanent signing

CI debug APKs are signed with an ephemeral runner keystore, so they can
never update an earlier install in place. The parallel release APK is
instead signed with one permanent keystore that exists **only** as
GitHub Actions secrets — never in the repository, never in chat, never
on a workstation checkout:

- `PUMPPILOT_PARALLEL_KEYSTORE_BASE64` — base64 of the keystore file
- `PUMPPILOT_PARALLEL_KEYSTORE_PASSWORD`
- `PUMPPILOT_PARALLEL_KEY_ALIAS`
- `PUMPPILOT_PARALLEL_KEY_PASSWORD`

The CI step *Build permanently-signed parallel APK* decodes the keystore
into the runner temp directory, runs `assembleParallelRelease`, verifies
the APK with `apksigner verify --print-certs`, checks the
`com.uepceo.pumppilot.parallel` package id with `aapt2 dump badging`,
prints the SHA-256 of the APK and the signer certificate fingerprint to
the job summary, deletes the decoded keystore, and publishes the
`pumppilot-parallel-apk` artifact. While any of the four secrets is
missing, the step warns and skips: CI stays green and no
ephemeral-signed APK is published as if it were permanent.

## One-time secret setup (repository owner)

Generate a strong keystore locally (RSA 4096, ~27-year validity), then
upload it and its passwords as Actions secrets. Run this on a trusted
machine; do not paste the passwords or the base64 into chat or issues.

```bash
keytool -genkeypair -v \
  -keystore pumppilot-parallel.keystore \
  -alias pumppilot-parallel \
  -keyalg RSA -keysize 4096 -validity 10000 \
  -dname "CN=PumpPilot Parallel, O=UEPceo"

base64 -w0 pumppilot-parallel.keystore > pumppilot-parallel.keystore.b64

gh secret set PUMPPILOT_PARALLEL_KEYSTORE_BASE64 < pumppilot-parallel.keystore.b64
gh secret set PUMPPILOT_PARALLEL_KEYSTORE_PASSWORD   # prompts, hidden input
gh secret set PUMPPILOT_PARALLEL_KEY_ALIAS --body "pumppilot-parallel"
gh secret set PUMPPILOT_PARALLEL_KEY_PASSWORD        # prompts, hidden input
```

## Pairing the parallel app

The parallel app is a separate Android sandbox, so it needs its **own**
one-time pairing code; the standard app's session is untouched. Codes
expire after 10 minutes, so generate the code only when the parallel
app is installed and ready to pair. For map-only use, `graph:read` is
enough; add the full scope set only if the parallel app will also use
the PAPER controls:

```bash
# Map only (read-only graph)
docker compose --env-file deployment/.env -f deployment/docker-compose.yml \
  exec api python -m collector.pairing_admin issue \
  --scopes graph:read --ttl-minutes 10

# Full controls (same scopes as the standard app)
docker compose --env-file deployment/.env -f deployment/docker-compose.yml \
  exec api python -m collector.pairing_admin issue \
  --scopes graph:read,lab:read,lab:write,assistant:chat,strategy:read,strategy:control \
  --ttl-minutes 10
```

Enter the printed code in the parallel app (Radar > Vinculación). The
code is single-use; never commit or log it. The API stays reachable
only over the tailnet (Tailscale Serve), where unauthenticated requests
correctly return 401/404.

Keep an offline backup of the keystore file and passwords: losing them
means the parallel app can never be updated in place again (a new
keystore would force uninstall/reinstall of the parallel app only; the
standard app is unaffected). After creating the secrets, re-run CI on
the branch (or push any commit) and download the
`pumppilot-parallel-apk` artifact.

## Local builds

```bash
# Standard app (unchanged behaviour, new flavor-qualified task names)
gradle :app:testStandardDebugUnitTest :app:assembleStandardDebug

# Parallel app, unsigned/debug-signed locally without the secrets
gradle :app:testParallelDebugUnitTest :app:assembleParallelDebug

# Parallel release, permanently signed when the env vars point at a
# keystore (CI supplies them from secrets)
PUMPPILOT_PARALLEL_KEYSTORE_FILE=/path/to.keystore \
PUMPPILOT_PARALLEL_KEYSTORE_PASSWORD=... \
PUMPPILOT_PARALLEL_KEY_ALIAS=pumppilot-parallel \
PUMPPILOT_PARALLEL_KEY_PASSWORD=... \
gradle :app:assembleParallelRelease
```
