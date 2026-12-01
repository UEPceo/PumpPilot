import type { MetadataRoute } from 'next';
export default function manifest(): MetadataRoute.Manifest {
 return { id:'/', name:'PumpPilot', short_name:'PumpPilot', description:'Radar de lanzamientos Pump.fun y simulación de trading', start_url:'/', scope:'/', display:'standalone', orientation:'portrait', background_color:'#080b13', theme_color:'#080b13', lang:'es', categories:['finance','utilities'], icons:[{src:'/icons/pumppilot.svg',sizes:'any',type:'image/svg+xml',purpose:'any maskable'}] };
}
