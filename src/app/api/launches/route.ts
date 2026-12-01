import { NextRequest } from 'next/server';
import WebSocket from 'ws';

export const runtime = 'nodejs';
export const dynamic = 'force-dynamic';

type PumpEvent = Record<string, unknown>;
function safeEvent(raw: unknown): PumpEvent {
  if (!raw || typeof raw !== 'object') return { raw };
  const x = raw as PumpEvent;
  return {
    mint: x.mint ?? x.tokenAddress ?? x.ca ?? x.address,
    name: x.name ?? x.tokenName,
    symbol: x.symbol ?? x.tokenSymbol,
    uri: x.uri ?? x.metadataUri,
    creator: x.traderPublicKey ?? x.creator ?? x.dev,
    initialBuy: x.initialBuy ?? x.initial_buy,
    marketCapSol: x.marketCapSol ?? x.market_cap_sol,
    vSolInBondingCurve: x.vSolInBondingCurve ?? x.virtualSolReserves,
    vTokensInBondingCurve: x.vTokensInBondingCurve ?? x.virtualTokenReserves,
    signature: x.signature ?? x.tx,
    slot: x.slot,
    receivedAt: new Date().toISOString(),
    raw: x
  };
}

export async function GET(req: NextRequest) {
  const apiKey = process.env.PUMPPORTAL_API_KEY;
  const encoder = new TextEncoder();
  let upstream: WebSocket | null = null;
  let heartbeat: ReturnType<typeof setInterval> | undefined;
  let closed = false;

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const send = (event: string, data: unknown) => {
        if (closed) return;
        try { controller.enqueue(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`)); } catch {}
      };
      send('status', { state: apiKey ? 'connecting' : 'missing_key', message: apiKey ? 'Connecting to launch feed…' : 'Set PUMPPORTAL_API_KEY on the server to enable live feed.' });
      if (!apiKey) {
        send('feed_error', { message: 'Live feed is not configured. Add PUMPPORTAL_API_KEY as a server environment variable.' });
        controller.close();
        return;
      }
      upstream = new WebSocket(`wss://pumpportal.fun/api/data?api-key=${encodeURIComponent(apiKey)}`);
      upstream.on('open', () => {
        upstream?.send(JSON.stringify({ method: 'subscribeNewToken' }));
        send('status', { state: 'connected', message: 'Connected. Waiting for new token creation events.' });
      });
      upstream.on('message', data => {
        try {
          const parsed = JSON.parse(data.toString());
          send('token', safeEvent(parsed));
        } catch { send('feed_error', { message: 'Received an unparseable feed message.' }); }
      });
      upstream.on('error', () => send('error', { message: 'Upstream feed connection error.' }));
      upstream.on('close', () => send('status', { state: 'disconnected', message: 'Feed connection closed. Refresh to reconnect.' }));
      heartbeat = setInterval(() => send('ping', { at: Date.now() }), 20000);
    },
    cancel() {
      closed = true;
      if (heartbeat) clearInterval(heartbeat);
      if (upstream && upstream.readyState < WebSocket.CLOSING) upstream.close();
    }
  });
  req.signal.addEventListener('abort', () => {
    closed = true;
    if (heartbeat) clearInterval(heartbeat);
    if (upstream && upstream.readyState < WebSocket.CLOSING) upstream.close();
  });
  return new Response(stream, { headers: { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive' } });
}
