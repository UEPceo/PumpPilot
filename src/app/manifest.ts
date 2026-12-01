import type { MetadataRoute } from 'next';
export default function manifest():MetadataRoute.Manifest{return{id:'/',name:'PumpPilot',short_name:'PumpPilot',start_url:'/',display:'standalone',background_color:'#080b13',theme_color:'#080b13',icons:[{src:'/icons/pumppilot.svg',sizes:'any',type:'image/svg+xml'}]};}
