# Collector-to-Rust LIVE observation adapter

The Python adapter signs a one-use HMAC GET for the collector's versioned StrategyInput evidence endpoint, validates schema and mint, and pipes the unmodified JSON into the Rust live_strategy_input_adapter binary. Rust re-validates component provenance, freshness and required evidence, builds StrategyInput, and calls the same fail-closed StrategyInputBuild::evaluate() used by PAPER.

Run after building the engine binary:
```bash
PUMPPILOT_COLLECTOR_URL=https://collector.example \
PUMPPILOT_INTERNAL_PAPER_SECRET=<secret> \
PUMPPILOT_ADAPTER_MINT=<mint> \
PUMPPILOT_LIVE_ADAPTER_BIN=./engine/target/release/live_strategy_input_adapter \
python -m collector.live_runtime_adapter
```

This closes a single-observation authenticated evidence path. It is not a continuous supervisor, does not restore adaptive learner state, and does not place an order. Output explicitly marks transaction_built=false, signature_created=false and network_broadcast=false. The Devnet wallet-cycle test is separate and validates a basic native SOL transfer only.
