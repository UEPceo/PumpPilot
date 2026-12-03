# Jupiter route quote evidence

PumpPilot polls the official Jupiter Swap API v2 `GET /order` endpoint with
`inputMint`, `outputMint` and raw `amount`, and deliberately omits `taker`.
Jupiter documents that this returns quote data only (`transaction: null`) and
does not require a wallet. The observer obtains a fixed-size SOL→mint quote,
then a reverse mint→SOL quote for exactly the token quantity returned by the
buy quote. The response includes router, route labels, amounts, price impact,
and fee fields when supplied. V2 `priceImpact` is stored in percentage points
(the deprecated `priceImpactPct` ratio is used only as a fallback). The observer
also stores Jupiter's optional signature-fee, prioritization-fee and rent-fee
estimates for both sides, including gasless and payer metadata where returned.

The worker uses a configurable `JUPITER_QUOTE_SIZE_SOL` (default 0.1 SOL),
stores the two sides, and exposes the latest observation only while it is no
older than 120 seconds. It applies request pacing: 2.1 seconds between
keyless requests, or a configurable interval when `JUPITER_API_KEY` is set.
Jupiter documents keyless access at 0.5 requests per second; a key is
recommended for production rate limits.

The route quote is **not** a confirmed fill or a transaction simulation.
It does not prove a wallet can execute the route at the observed time. The
adapter keeps `execution_ready=false` and the StrategyInput component
`partial` because Token-2022 transfer-fee completeness, simulation and landing confirmation
are not validated here. Jupiter's quoted network fee estimates are exposed
when both sides return them, but their presence does not make the route
execution-ready. The round-trip amount reflects the aggregator's returned
quote outputs and route fees; it is not an all-in realized return.

No taker is supplied, no transaction is built, no key is loaded, and no
signature or broadcast path is called. Unsupported or unavailable routes are
not replaced with Pump bonding-curve math or displayed liquidity.
