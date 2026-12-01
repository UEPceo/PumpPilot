'use client';
import { useState } from 'react';

type Opportunity = {symbol:string; name:string; score:number; reason:string; risk:'LOW'|'MEDIUM'|'HIGH'; age:string};
const opportunities:Opportunity[]=[
 {symbol:'$NOVA',name:'Nova Protocol',score:92,reason:'Liquidez inicial sólida · actividad creciente',risk:'MEDIUM',age:'12 s'},
 {symbol:'$WAVE',name:'Wave AI',score:84,reason:'Volumen acelerando · holders distribuidos',risk:'MEDIUM',age:'38 s'},
 {symbol:'$PEPE2',name:'Pepe Again',score:71,reason:'Momentum alto · creador sin historial',risk:'HIGH',age:'1 min'}
];
export default function Home(){
 const [botOn,setBotOn]=useState(false);
 const [settingsOpen,setSettingsOpen]=useState(false);
 const [maxBuy,setMaxBuy]=useState('0.02');
 const [dailyLimit,setDailyLimit]=useState('0.05');
 const [slippage,setSlippage]=useState('15');
 const [autoSell,setAutoSell]=useState(true);
 return <main className="app">
  <header className="topbar"><div className="brand"><div className="brand-mark">P</div><div><b>PumpPilot</b><small>Solana · Pump.fun</small></div></div><button className="settings-button" aria-label="Settings" onClick={()=>setSettingsOpen(v=>!v)}>⚙</button></header>
  <section className="balance-card"><div className="balance-top"><span>ACCOUNT BALANCE</span><span className="demo-tag">DEMO</span></div><h1>1.284 <span>SOL</span></h1><div className="balance-bottom"><span>≈ $184.32 USD</span><span className="muted">Paper account</span></div></section>
  <section className="bot-card"><div><span className="eyebrow">BOT STATUS</span><h2>{botOn?'Bot is running':'Bot is stopped'}</h2><p>{botOn?'Scanning new launches and evaluating signals.':'Start to monitor launches and evaluate opportunities.'}</p></div><button className={botOn?'bot-toggle active':'bot-toggle'} onClick={()=>setBotOn(v=>!v)}><span className="toggle-dot"/>{botOn?'STOP BOT':'START BOT'}</button></section>
  <div className="section-heading"><h2>Opportunities</h2><span className="live-label"><i/> {botOn?'Scanning':'Preview'}</span></div>
  <section className="opportunity-list">{opportunities.map(o=><article className="opportunity" key={o.symbol}><div className="token-icon">{o.symbol.slice(1,2)}</div><div className="token-main"><div className="token-name"><b>{o.symbol}</b><span>{o.age}</span></div><small>{o.name}</small><p>{o.reason}</p></div><div className="score"><strong>{o.score}</strong><small>score</small><span className={'risk '+o.risk.toLowerCase()}>{o.risk}</span></div></article>)}</section>
  <section className="positions"><div className="section-heading"><h2>Active trades</h2><span className="count">0</span></div><div className="empty-state"><div className="empty-symbol">↗</div><b>No active trades</b><span>Open positions will appear here when the bot enters a trade.</span></div></section>
  {settingsOpen&&<div className="settings-panel"><div className="section-heading"><h2>Quick settings</h2><button className="close" onClick={()=>setSettingsOpen(false)}>×</button></div><label>Max buy per trade <span>SOL</span><input value={maxBuy} inputMode="decimal" onChange={e=>setMaxBuy(e.target.value)}/></label><label>Daily loss limit <span>SOL</span><input value={dailyLimit} inputMode="decimal" onChange={e=>setDailyLimit(e.target.value)}/></label><label>Max slippage <span>%</span><input value={slippage} inputMode="decimal" onChange={e=>setSlippage(e.target.value)}/></label><div className="setting-row"><div><b>Auto-sell strategy</b><small>Use configured exit rules</small></div><button className={autoSell?'switch on':'switch'} onClick={()=>setAutoSell(v=>!v)}>{autoSell?'ON':'OFF'}</button></div><button className="save" onClick={()=>setSettingsOpen(false)}>Save settings</button><small className="note">Settings are local demo values. Trading is not connected.</small></div>}
  <nav className="bottom-nav"><button className="nav-active">⌂<span>Home</span></button><button onClick={()=>document.querySelector('.positions')?.scrollIntoView({behavior:'smooth'})}>⇄<span>Trades</span></button><button onClick={()=>setSettingsOpen(v=>!v)}>⚙<span>Settings</span></button></nav>
  <footer>Prototype · No live transactions · Data is illustrative</footer>
 </main>
}