# Oracle Cloud setup from Android (PumpPilot)

Status: preparation guide only. No cloud resources have been created and no credentials are stored in this repository.

## Decision

Use Oracle Cloud Infrastructure (OCI) Always Free Ampere A1 as the first hosting target. It is the best fit for a persistent Python/Docker backend at zero monthly compute cost when free capacity is available. The documented Always Free allowance is up to 2 OCPUs and 12 GB RAM equivalent for A1, plus 200 GB combined block-volume capacity. The instance must be created in the tenancy home region and the Console must label the selected shape/image as Always Free eligible.

Important limitations:
- OCI may show "out of host capacity"; retry later or use another availability domain in the home region. Do not select a paid shape to get around this.
- OCI may reclaim Always Free compute instances that meet its idle criteria for seven days. This is not a guaranteed production SLA.
- Registration requests a supported credit/debit card for verification. The free trial credits are separate from Always Free. Do not upgrade to Pay As You Go for this initial setup.
- Budgets/alerts are notifications, not a hard spending cap. Review the estimated cost before creating each resource.
- The private PumpPilot repository cannot be cloned anonymously. Use a read-only deploy key; never put a GitHub token in cloud-init, a command URL, this repository, or chat.

Official references:
- https://www.oracle.com/cloud/free/faq/
- https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm
- https://docs.oracle.com/iaas/Content/Compute/Tasks/launchinginstance.htm

## Mobile-only operating method

Do the setup from the Android browser using the OCI Console in desktop-site mode. Use a reputable SSH client on Android only if/when SSH access is required. Do not install a terminal server or expose an SSH port to the whole internet without key authentication.

### Phase 1 — Create the OCI tenancy

1. Open https://www.oracle.com/cloud/free/ and create the account.
2. Select a home region close to Spain if available (Madrid is a sensible first choice). The home region is fixed for Always Free eligibility; select carefully.
3. Complete Oracle's account verification. Do not share card details, passwords, MFA codes or identity documents in chat.
4. After entering the Console, open Compute > Instances and check that the tenancy shows Always Free resources.
5. Do not create anything yet if the shape/image/estimated price does not explicitly show Always Free eligibility.

### Phase 2 — Create one small ARM VM

Target configuration:
- Name: pumppilot-backend
- Image: Ubuntu Server LTS, ARM64/AArch64, marked Always Free eligible
- Shape: VM.Standard.A1.Flex
- Initial allocation: 1 OCPU and 6 GB RAM (leave remaining free quota unused initially)
- Boot volume: default 50 GB, Always Free eligible
- Networking: new VCN/public subnet; reserve one public IPv4 only if required for the selected secure-access method
- SSH: public key authentication only; never password SSH

Do not create a second VM, paid load balancer, paid NAT gateway, paid database, or paid storage. If A1 capacity is unavailable, stop and report the exact error; do not choose a paid substitute.

### Phase 3 — Prepare repository access

PumpPilot is a private GitHub repository. Before the VM can download code:
1. Generate a dedicated SSH deploy key for this VM.
2. Add only its public key to GitHub repository Settings > Deploy keys, with read-only access. Do not enable write access.
3. Keep the private key only on the VM. Never put it in GitHub, Android app assets, screenshots, chat or the repository.
4. Pin deployment to branch `strategy-edge-research-plan` until the user explicitly approves another branch.

Do not use a Personal Access Token with broad account permissions.

### Phase 4 — Deploy backend services

Do not start deployment until the runtime composition is reconciled. The current `docker-compose.collector.yml` expects an external PostgreSQL `DATABASE_URL`, two Solana RPC/WebSocket providers, and a public HTTPS route for the Android client. The file binds the API to 127.0.0.1, which is safe by default but requires a TLS reverse proxy or private tunnel for remote Android access.

Required pre-deployment checks:
- Confirm all migrations run cleanly against the selected PostgreSQL major version.
- Confirm collector and API startup order; migrations must complete before workers query the schema.
- Keep PostgreSQL private on the Docker network; never publish port 5432.
- Keep API bound to loopback until HTTPS access control is configured.
- Use Caddy/Let's Encrypt with a domain or a private tunnel with authenticated device access. Do not expose port 8080 directly over plain HTTP.
- Create separate random secrets for `PUMPPILOT_JWT_SECRET` and `PUMPPILOT_INTERNAL_PAPER_SECRET`; store them only in the VM's protected environment file or a cloud secret store with restrictive permissions.
- Add the two RPC providers only after their HTTPS/WSS endpoints and access terms are confirmed.
- Start with API + PostgreSQL + read-only collector. Enable market observer and paper runtime only after the first health checks and database migration verification.

The existing compose file has Turnkey variables on the API service only. Do not configure them until the API is reachable over authenticated HTTPS and the wallet/account identifiers have been verified.

### Phase 5 — Turnkey preflight (not signing)

Only after the backend health endpoint and authenticated Android pairing work:
1. Place the Turnkey API public key, API private key, organization ID and private-key resource ID into server-side secrets.
2. Confirm the Turnkey Solana public address matches the dedicated bot wallet.
3. Confirm `TURNKEY_PAPER_ACCOUNT_ID` equals the PumpPilot paper account UUID.
4. Verify the redacted status endpoint reports the expected wallet and remains `signing_enabled=false` and `live_execution_enabled=false`.
5. Only then securely delete the downloaded API-key JSON from the phone and its trash, once the secret values have been independently verified on the server.

Never upload the JSON to GitHub or the Android application, and never paste its private-key field into chat.

## Current blockers

- The user must create/verify the OCI account and select the home region.
- A1 capacity may be unavailable.
- The repository is private; a read-only deploy key is required.
- The production compose/startup path, PostgreSQL service, migration ordering, HTTPS ingress and Android base URL must be verified before deployment.
- No Turnkey signing, transaction broadcast or live order path is enabled.

## Safety boundary

This deployment is for backend preparation, market-data collection, paper trading and Turnkey connectivity preflight only. It must not enable real trades or expose a transaction-signing endpoint.