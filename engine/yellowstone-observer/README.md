# Rust Yellowstone Shadow Observer

This is an isolated, read-only gRPC observer for measuring the Rust/Tonic path
against the existing Python PublicNode Yellowstone consumer.

## Contract

- Subscribes at `confirmed` commitment; it does not downgrade execution evidence.
- Filters Pump.fun transactions by program ID and can include additional program
  IDs through `PUMPPILOT_YELLOWSTONE_EXTRA_PROGRAM_IDS`.
- Verifies that a watched program is an instruction program ID using static
  account keys plus loaded writable/readonly ALT addresses.
- Emits bounded 60-second counters and p50/p95/p99/max local post-receive
  identity-check latency (not provider network or strategy latency). It does not measure provider network latency
  or end-to-end strategy decision latency.
- Sends Yellowstone ping replies and reconnects with bounded exponential
  backoff. Samples are capped at 2,048 per window.
- Logs no transaction signatures, raw payloads, token, or account data.

## Run only as an explicit Shadow profile

Use the Compose overlay only after CI passes and an operator has verified
provider quota/concurrent-stream limits:

```sh
docker compose --env-file deployment/.env \
  -f deployment/docker-compose.yml \
  -f deployment/docker-compose.shadow.yml \
  --profile shadow up -d --build yellowstone-shadow-observer
```

Required environment:
- `COLLECTOR_PUBLICNODE_GRPC_TOKEN`: provider credential; never commit it.
- `COLLECTOR_PUBLICNODE_GRPC_ENDPOINT`: host:443, defaults to PublicNode.
- `COLLECTOR_PUBLICNODE_GRPC_STALE_SECONDS`: 15–300 seconds, default 45.
- `PUMPPILOT_YELLOWSTONE_EXTRA_PROGRAM_IDS`: optional comma-separated
  additional program IDs, e.g. a reviewed PumpSwap program ID.

## Explicit non-capabilities

This binary does not hydrate a second RPC provider, decode Pump/PumpSwap
instruction semantics, fetch executable quotes, write to PostgreSQL, create
strategy intents or PAPER fills, simulate transactions, sign, or broadcast.
It is a provisional single-provider observation source and cannot authorize
entries. The production collector's independent provider quorum and all
execution-readiness gates remain unchanged.

Do not run two PublicNode streams until the account's concurrent-stream and
throughput limits are confirmed. The Compose profile is opt-in and is not part
of normal service startup.
