import type { Metadata, Viewport } from 'next'; import './globals.css';
export const metadata:Metadata={title:'PumpPilot',description:'Pump.fun token monitoring and paper trading lab',applicationName:'PumpPilot',manifest:'/manifest.webmanifest',icons:{icon:'/icons/pumppilot.svg'}};
export const viewport:Viewport={width:'device-width',initialScale:1,themeColor:'#080b13'};
export default function RootLayout({children}:{children:React.ReactNode}){return <html lang="es"><body>{children}</body></html>;}
