# PumpPilot
Autonomous Pump.fun / Solana token-monitoring and trading research app. Initial scaffold is **paper-trading only**.

## Objectives
- Stream newly created Pump.fun tokens and market events.
- Score candidate tokens with configurable risk filters and explainable signals.
- Simulate entries/exits, position sizing, fees, slippage and portfolio limits.
- Wallet UX: connect an external Solana wallet (Phantom/Solflare) and display balances; no seed phrase or private key stored by this app.
- Later, opt-in execution with transaction previews, strict limits, emergency stop, and user-confirmed wallet signing.

> No bot can promise profits or act in microseconds end-to-end. Internet, RPC, block propagation, confirmation, and execution latency vary; the initial system measures latency rather than claiming a target.

## Safety status
- Live execution is disabled and not implemented.
- Do not deposit funds into an untested app. Use a separate low-balance wallet when testing.
- Avoid storing private keys, seed phrases, or wallet export files in the app, repository, environment, logs, or cloud.
- Pump.fun tokens are highly volatile and may be scams, honeypots, illiquid, or impossible to sell.

## Proposed stack
- Next.js + TypeScript frontend (mobile-first PWA)
- Solana Wallet Adapter for external wallet connection
- Node/TypeScript event service using WebSocket/RPC feeds
- Strategy interface with paper execution by default
- Postgres (optional later) for event, trade, settings and analytics persistence

## Setup
1. Install Node.js 20+.
2. Copy `.env.example` to `.env.local` and add a Solana RPC endpoint (prefer a reputable provider; never put wallet secrets here).
3. `npm install`
4. `npm run dev`

This repo is a design scaffold, not a production-ready trading bot.

## Roadmap
See [ROADMAP](docs/ROADMAP.md), [ARCHITECTURE](docs/ARCHITECTURE.md), and [SECURITY](docs/SECURITY.md).
