import type { Metadata, Viewport } from 'next';
import './globals.css';
export const metadata: Metadata = {
 title: 'PumpPilot', description: 'Pump.fun token monitoring and paper trading lab',
 applicationName: 'PumpPilot',
 appleWebApp: { capable: true, statusBarStyle: 'black-translucent', title: 'PumpPilot' },
 formatDetection: { telephone: false }, manifest: '/manifest.webmanifest',
 icons: { icon: [{ url: '/icons/pumppilot.svg', type: 'image/svg+xml' }], apple: '/icons/pumppilot.svg' },
};
export const viewport: Viewport = { width: 'device-width', initialScale: 1, maximumScale: 1, viewportFit: 'cover', themeColor: '#080b13' };
export default function RootLayout({children}:{children:React.ReactNode}) { return <html lang="es"><body>{children}</body></html>; }
