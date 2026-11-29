import type { Metadata } from "next";
import "./globals.css";
export const metadata: Metadata = { title: "BinaryTrader | Market Intelligence", description: "Read-only market intelligence dashboard." };
export default function RootLayout({children}:{children:React.ReactNode}) { return <html lang="en"><body>{children}</body></html>; }
