'use client';
import { useMemo, useState } from 'react';

const initial = { balance: 1, dailyLossLimit: 0.05, maxPosition: 0.03, stop: true };
export default function Home() {
  const [settings, setSettings] = useState(initial);
  const [mode, setMode] = useState<'paper'|'live'>('paper');
  const [connected, setConnected] = useState(false);
  const liveDisabled = mode === 'live';
  const available = useMemo(() => Math.max(0, settings.balance), [settings.balance]);
  return <main className="shell">
    <header><div><span className="eyebrow">SOLANA · PUMPFUN</span><h1>PumpPilot</h1><p className="muted">Token radar · Portfolio guard · Execution lab</p></div><div className="pill">{mode === 'paper' ? 'PAPER MODE' : 'LIVE LOCKED'}</div></header>
    <section className="grid">
      <article className="panel"><h2>Wallet</h2><p className="muted">Connect an external wallet. Keys remain in your wallet provider.</p><button onClick={()=>setConnected(v=>!v)}>{connected ? 'Disconnect (demo)' : 'Connect wallet (demo)'}</button><div className="metric"><strong>{connected ? 'Connected (simulated)' : 'Not connected'}</strong><span>Wallet status</span></div></article>
      <article className="panel"><h2>Paper portfolio</h2><div className="metric"><strong>{available.toFixed(3)} SOL</strong><span>Simulated available capital</span></div><p className="muted">This balance is fictional. No blockchain transaction is sent.</p></article>
      <article className="panel"><h2>Discovery stream</h2><div className="empty">Feed is not connected yet.<br/>Phase 1: ingest and timestamp new token events.</div></article>
      <article className="panel"><h2>Risk controls</h2><label>Daily loss limit (SOL)<input type="number" step="0.001" value={settings.dailyLossLimit} onChange={e=>setSettings(s=>({...s,dailyLossLimit:Number(e.target.value)}))}/></label><label>Max position (SOL)<input type="number" step="0.001" value={settings.maxPosition} onChange={e=>setSettings(s=>({...s,maxPosition:Number(e.target.value)}))}/></label><button className="danger" onClick={()=>setSettings(s=>({...s,stop:true}))}>Emergency stop: ON</button><small>Execution disabled regardless of this control.</small></article>
    </section>
    <section className="panel"><h2>Trading mode</h2><div className="mode"><button className={mode==='paper'?'selected':''} onClick={()=>setMode('paper')}>Paper trading</button><button disabled={liveDisabled} title="Live trading not implemented in this scaffold">Live trading (locked)</button></div><p className="warning">Live execution is intentionally not available in this starter. Before enabling it, require audited code, transaction simulation, slippage and liquidity checks, daily loss limits, spending caps, a kill switch, and manual approval.</p></section>
    <footer>Prototype · No financial advice · No live transactions</footer>
  </main>;
}
