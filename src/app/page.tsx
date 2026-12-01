'use client';
import { useEffect, useMemo, useState } from 'react';

type Token = {mint?:string;name?:string;symbol?:string;uri?:string;creator?:string;initialBuy?:number|string;marketCapSol?:number|string;vSolInBondingCurve?:number|string;vTokensInBondingCurve?:number|string;signature?:string;slot?:number;receivedAt?:string;raw?:Record<string,unknown>};
type FeedStatus={state:string;message:string};
type InstallPromptEvent=Event & {prompt:()=>Promise<void>;userChoice:Promise<{outcome:'accepted'|'dismissed'}>};
function num(v:unknown){const n=Number(v);return Number.isFinite(n)?n:undefined}
function screen(t:Token){
 const hasName=!!t.name?.trim(),hasSymbol=!!t.symbol?.trim(),hasMint=!!t.mint;
 const cap=num(t.marketCapSol),curve=num(t.vSolInBondingCurve),buy=num(t.initialBuy);
 let score=20+(hasMint?20:0)+(hasName?10:0)+(hasSymbol?10:0)+(t.uri?10:0)+(cap!==undefined?10:0)+(curve!==undefined?10:0)+(buy!==undefined?10:0);
 score=Math.min(100,score);
 const completeness=score>=80?'Datos completos':score>=55?'Datos parciales':'Datos insuficientes';
 const risk=score>=80?'MEDIO':score>=55?'ALTO':'MUY ALTO';
 return {score,completeness,risk};
}
function age(iso?:string){if(!iso)return 'Ahora';const sec=Math.max(0,Math.floor((Date.now()-new Date(iso).getTime())/1000));return sec<60?sec+' s':Math.floor(sec/60)+' min'}
export default function Home(){
 const [botOn,setBotOn]=useState(false),[settingsOpen,setSettingsOpen]=useState(false);
 const [installPrompt,setInstallPrompt]=useState<InstallPromptEvent|null>(null);
 const [installed,setInstalled]=useState(false);
 const [status,setStatus]=useState<FeedStatus>({state:'idle',message:'Feed sin conectar'});
 const [tokens,setTokens]=useState<Token[]>([]);
 const [maxBuy,setMaxBuy]=useState('0.02'),[dailyLimit,setDailyLimit]=useState('0.05'),[slippage,setSlippage]=useState('10'),[autoSell,setAutoSell]=useState(true);
 useEffect(()=>{
  if('serviceWorker' in navigator) navigator.serviceWorker.register('/sw.js').catch(()=>{});
  const onInstall=(event:Event)=>{event.preventDefault();setInstallPrompt(event as InstallPromptEvent);};
  const onInstalled=()=>{setInstalled(true);setInstallPrompt(null);};
  window.addEventListener('beforeinstallprompt',onInstall);
  window.addEventListener('appinstalled',onInstalled);
  setInstalled(window.matchMedia('(display-mode: standalone)').matches);
  return()=>{window.removeEventListener('beforeinstallprompt',onInstall);window.removeEventListener('appinstalled',onInstalled);};
 },[]);
 useEffect(()=>{
  try{const saved=localStorage.getItem('pumppilot-settings');if(saved){const v=JSON.parse(saved);setMaxBuy(String(v.maxBuy??'0.02'));setDailyLimit(String(v.dailyLimit??'0.05'));setSlippage(String(v.slippage??'10'));setAutoSell(Boolean(v.autoSell??true));}}catch{}
 },[]);
 useEffect(()=>{
  if(!botOn){setStatus({state:'idle',message:'Bot detenido. Pulsa Start Bot para iniciar el radar.'});return;}
  const es=new EventSource('/api/launches');
  es.addEventListener('status',e=>setStatus(JSON.parse((e as MessageEvent).data)));
  es.addEventListener('feed_error',e=>{try{setStatus({state:'error',message:JSON.parse((e as MessageEvent).data).message});es.close();}catch{}});
  es.addEventListener('token',e=>{const t=JSON.parse((e as MessageEvent).data) as Token;setTokens(old=>[t,...old.filter(x=>x.mint!==t.mint)].slice(0,60));});
  es.onerror=()=>setStatus(s=>s.state==='error'?s:{state:'connecting',message:'Reconectando con el feed…'});
  return()=>es.close();
 },[botOn]);
 const sorted=useMemo(()=>[...tokens].sort((a,b)=>screen(b).score-screen(a).score),[tokens]);
 const live=status.state==='connected';
 return <main className="app">
  <header className="topbar"><div className="brand"><div className="brand-mark">P</div><div><b>PumpPilot</b><small>Solana · Pump.fun</small></div></div><div className="top-actions">{installPrompt&&!installed&&<button className="install-button" onClick={async()=>{await installPrompt.prompt();const choice=await installPrompt.userChoice;if(choice.outcome==='accepted')setInstallPrompt(null);}}>Instalar</button>}{installed&&<span className="installed-label">INSTALADA</span>}<button className="settings-button" aria-label="Ajustes" onClick={()=>setSettingsOpen(v=>!v)}>⚙</button></div></header>
  <section className="balance-card"><div className="balance-top"><span>ACCOUNT BALANCE</span><span className="demo-tag">PAPER</span></div><h1>0.000 <span>SOL</span></h1><div className="balance-bottom"><span>Capital de simulación</span><span className="muted">Sin wallet conectada</span></div></section>
  <section className="bot-card"><div><span className="eyebrow">BOT STATUS</span><h2>{botOn?'Bot activado':'Bot detenido'}</h2><p>{botOn?'Radar conectado; puntuando la integridad de los datos recibidos.':'Activa el radar de lanzamientos y su evaluación preliminar.'}</p></div><button className={botOn?'bot-toggle active':'bot-toggle'} onClick={()=>setBotOn(v=>!v)}><span className="toggle-dot"/>{botOn?'STOP BOT':'START BOT'}</button></section>
  <div className="section-heading"><h2>Oportunidades</h2><span className={live?'live-label':'live-label offline'}><i/> {live?'LIVE':status.state==='connecting'?'CONNECTING':'OFFLINE'}</span></div>
  <div className="feed-notice">{status.message}</div>
  {sorted.length===0?<section className="empty-state"><div className="empty-symbol">⌁</div><b>Esperando nuevos tokens</b><span>Cuando el feed reciba lanzamientos, se evaluarán y aparecerán aquí. Esta pantalla no usa datos inventados.</span></section>:<section className="opportunity-list">{sorted.map((t,i)=>{const s=screen(t);return <article className="opportunity" key={t.mint||t.signature||i}><div className="token-icon">{(t.symbol||t.name||'?').slice(0,1).toUpperCase()}</div><div className="token-main"><div className="token-name"><b>{t.symbol?('$'+t.symbol):'Token nuevo'}</b><span>{age(t.receivedAt)}</span></div><small>{t.name||'Nombre pendiente'}{t.mint?' · '+t.mint.slice(0,5)+'…'+t.mint.slice(-4):''}</small><p>{s.completeness} · Puntuación de datos (no señal de compra)</p></div><div className="score"><strong>{s.score}</strong><small>datos</small><span className={'risk '+s.risk.toLowerCase().replace(' ','-')}>{s.risk}</span></div></article>})}</section>}
  <section className="positions"><div className="section-heading"><h2>Operaciones activas</h2><span className="count">0</span></div><div className="empty-state"><div className="empty-symbol">↗</div><b>Sin operaciones</b><span>La ejecución está desactivada. El radar solo monitoriza lanzamientos.</span></div></section>
  {settingsOpen&&<div className="settings-panel"><div className="section-heading"><h2>Ajustes rápidos</h2><button className="close" onClick={()=>setSettingsOpen(false)}>×</button></div><label>Compra máxima por operación <span>SOL</span><input value={maxBuy} inputMode="decimal" onChange={e=>setMaxBuy(e.target.value)}/></label><label>Pérdida máxima diaria <span>SOL</span><input value={dailyLimit} inputMode="decimal" onChange={e=>setDailyLimit(e.target.value)}/></label><label>Slippage máximo <span>%</span><input value={slippage} inputMode="decimal" onChange={e=>setSlippage(e.target.value)}/></label><div className="setting-row"><div><b>Salida automática</b><small>Reglas de salida (solo interfaz)</small></div><button className={autoSell?'switch on':'switch'} onClick={()=>setAutoSell(v=>!v)}>{autoSell?'ON':'OFF'}</button></div><button className="save" onClick={()=>{try{localStorage.setItem('pumppilot-settings',JSON.stringify({maxBuy,dailyLimit,slippage,autoSell}));}catch{}setSettingsOpen(false);}}>Guardar</button><small className="note">Ajustes aún no conectados a estrategia. No se envían operaciones.</small></div>}
  <nav className="bottom-nav"><button className="nav-active">⌂<span>Inicio</span></button><button onClick={()=>document.querySelector('.positions')?.scrollIntoView({behavior:'smooth'})}>⇄<span>Operaciones</span></button><button onClick={()=>setSettingsOpen(v=>!v)}>⚙<span>Ajustes</span></button></nav>
  <footer>Radar de lanzamientos · Puntuación heurística de datos · Solo lectura</footer>
 </main>
}