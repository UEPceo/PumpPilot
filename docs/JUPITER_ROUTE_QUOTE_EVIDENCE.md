# Jupiter route quote evidence

PumpPilot polls the official Jupiter Swap API v2 `GET /order` endpoint with
`inputMint`, `outputMint` and raw `amount`, and deliberately omits `taker`.
Jupiter documents that this returns quote data only (`transaction: null`) and
does not require a wallet. The observer obtains a fixed-size SOL→mint quote,
then a reverse mint→SOL quote for exactly the token quantity returned by the
buy quote. The response includes router, route labels, amounts, price impact,
and fee fields when supplied.

The worker uses a configurable `JUPITER_QUOTE_SIZE_SOL` (default 0.1 SOL),
stores the two sides, and exposes the latest observation only while it is no
older than 120 seconds. It applies request pacing: 2.1 seconds between
keyless requests, or a configurable interval when `JUPITER_API_KEY` is set.
Jupiter documents keyless access at 0.5 requests per second; a key is
recommended for production rate limits.

The route quote is **not** a confirmed fill or a transaction simulation.
It does not prove a wallet can execute the route at the observed time. The
adapter keeps `execution_ready=false` and the StrategyInput component
`partial` because priority fee, base signature fee, ATA/rent, Token-2022
transfer-fee completeness, simulation and landing confirmation are not
validated here. The round-trip amount reflects the aggregator's returned
quote outputs and route fees; it is not an all-in realized return.

No taker is supplied, no transaction is built, no key is loaded, and no
signature or broadcast path is called. Unsupported or unavailable routes are
not replaced with Pump bonding-curve math or displayed liquidity.


## Unsigned Jupiter preflight: CPI pool binding

The Mainnet preflight can assemble and dual-simulate an unsigned BUY order.
When transaction account keys are supplied, simulation requests
`innerInstructions` from both independent RPC providers. The collector
resolves compiled CPI program/account indexes against the complete transaction
keyspace, including resolved address lookup table entries, and requires the
two providers' normalized CPI evidence to agree exactly.

For every Jupiter `routePlan.ammKey`, the pool must be present in the outer
transaction account evidence and in an observed inner instruction whose
invoked program ID equals the pool account's stable, allowlisted owner. Missing
CPI metadata, malformed indexes, provider disagreement, or an owner/pool
mismatch blocks the preflight.

This is a pool-to-invoked-program binding check, not a complete AMM instruction
decoder. It does not yet validate swap discriminators, instruction data,
ordered vault/token/authority roles, or exact stateful BUY→SELL deltas.
`execution_ready` remains false; no signing or broadcast is performed.
