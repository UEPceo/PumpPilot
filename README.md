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


## Install on Samsung Android
PumpPilot is configured as an installable Progressive Web App (PWA). Deploy it over HTTPS first; the service worker and install prompt require a secure origin.
1. Open the deployed PumpPilot URL in Chrome or Samsung Internet.
2. In Chrome, use the browser menu and choose **Install app** or **Add to Home screen**. In Samsung Internet, use its menu's **Add page to** / **Home screen** option (wording varies by version).
3. Launch PumpPilot from its new home-screen icon. It opens in standalone app mode.
4. Keep the app open and connected to the internet while using the live launch radar.

The PWA caches a minimal navigation shell and static assets. API routes and live feed events are deliberately not cached. The radar requires an active internet connection and a running server-side feed. Android may suspend web apps in the background or when battery optimization is active; this version does **not** guarantee 24/7 background monitoring or push alerts. For continuous monitoring, a persistent backend worker and push-notification service will be required.

Settings are stored locally in the browser on this device. Clearing site data or uninstalling the PWA may remove them. Do not store wallet seed phrases or private keys in PumpPilot.

## Roadmap
See [ROADMAP](docs/ROADMAP.md), [ARCHITECTURE](docs/ARCHITECTURE.md), and [SECURITY](docs/SECURITY.md).
